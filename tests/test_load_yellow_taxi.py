"""End-to-end local fixtures + in-memory services; never touch live data."""
from contextlib import closing
import copy
import hashlib
import io
import json
import shutil
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch

from botocore.exceptions import ClientError
import pyarrow as pa
import pyarrow.parquet as pq

import test_publish_yellow_taxi as fixtures
from src import load_yellow_taxi as loader, publication_state
from src.ingest_yellow_taxi import IngestionError
from src.publish_yellow_taxi import RAW, STAGING, identity


def s3_error(code):
    return ClientError({'Error': {'Code': code}}, 'fixture')


class S3(fixtures.FakeS3):
    def __init__(self, objects):
        self.objects = objects
        self.puts = []
        self.fail = False
        self.corrupt_upload = False

    def head_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise s3_error('404')
        return {}

    def put_object(self, Bucket, Key, Body, IfNoneMatch, **kwargs):
        if self.fail:
            raise RuntimeError('fixture credential secret must not be printed')
        self.puts.append((Bucket, Key))
        if (Bucket, Key) in self.objects:
            raise s3_error('PreconditionFailed')
        assert IfNoneMatch == '*'
        value = Body.read() if hasattr(Body, 'read') else Body
        self.objects[(Bucket, Key)] = b'corrupt' if self.corrupt_upload else value


class ClickHouse(fixtures.FakeClickHouse):
    def __init__(self, state, schema):
        super().__init__(state)
        self.schema = schema
        self.queries = []
        self.bad_stage = False

    def execute(self, sql, **kwargs):
        self.queries.append(sql)
        if sql.startswith(f'SELECT count() FROM {RAW} WHERE toYYYYMM(source_month) = '):
            partition = sql.split(' = ')[1].split()[0]
            return str(sum(r['source_month'].strftime('%Y%m') == partition
                           for r in self.tables[RAW])).encode()
        return super().execute(sql, **kwargs)

    def insert(self, batch):
        super().insert(batch)
        if self.bad_stage:
            self.tables[STAGING][-1]['VendorID'] = 999


class LoadTests(unittest.TestCase):
    add_file = fixtures.PublicationTests.add_file

    def setUp(self):
        fixtures.PublicationTests.setUp(self)
        self.s3 = S3(self.s3.objects)
        self.ch = ClickHouse(self.state, self.ch.schema)
        self.source = self.root / 'yellow_tripdata_2024-02.parquet'
        shutil.copyfile(self.root / '0.parquet', self.source)

    def load(self, **kwargs):
        return loader.load(self.source, s3=self.s3, ch=self.ch, **kwargs)

    def approved(self, **kwargs):
        return self.load(prompt=lambda message: message.split('digest ')[-1].rstrip(': '), **kwargs)

    def status(self):
        with closing(publication_state.connect(readonly=True)) as db:
            return db.execute('SELECT month,version,status FROM publications ORDER BY month,version').fetchall()

    def test_february_full_flow_checksum_manifest_and_anomalies(self):
        result = self.approved()
        self.assertEqual(result['status'], 'published')
        dataset = result['dataset']
        self.assertEqual(dataset['files'][0]['sha256'], hashlib.sha256(self.source.read_bytes()).hexdigest())
        self.assertEqual(dataset['source_month'], '2024-02-01')
        self.assertIn('month=02/sha256=', dataset['files'][0]['object_key'])
        self.assertEqual(self.status(), [('2024-02-01', 1, 'complete')])
        self.assertEqual(self.ch.replacements, 1)
        rows = self.ch.tables[RAW]
        self.assertEqual([r['source_row_number'] for r in rows], [0, 1, 2])
        self.assertTrue(all(r['source_month'].isoformat() == '2024-02-01' for r in rows))
        original = pq.read_table(self.source)['tpep_pickup_datetime'].cast(pa.int64()).to_pylist()
        actual = pa.array([r['tpep_pickup_datetime'] for r in rows], type=pa.timestamp('us','UTC')).cast(pa.int64()).to_pylist()
        self.assertEqual(original, actual)
        saved = list((self.state / 'datasets' / '2024-02').glob('*.json'))
        self.assertEqual(json.loads(saved[0].read_text()), dataset)

    def test_missing_invalid_filename_corrupt_and_empty(self):
        for name, content in [('missing.parquet', None), ('yellow_tripdata_2024-13.parquet', b'x'),
                              ('yellow_tripdata_2024-02.parquet', b'broken')]:
            with self.subTest(name=name):
                path = self.root / name
                if content is not None:
                    path.write_bytes(content)
                with self.assertRaises(IngestionError):
                    loader.load(path, s3=self.s3, ch=self.ch)
        table = pq.read_table(self.root / '0.parquet').slice(0, 0)
        pq.write_table(table, self.source)
        with self.assertRaisesRegex(IngestionError, 'Empty'):
            self.load()
        self.assertFalse(self.s3.puts)
        self.assertFalse(self.ch.queries)

    def test_wrong_columns_and_timestamp_precision_rejected_before_upload(self):
        pq.write_table(pa.table({'wrong': [1]}), self.source)
        with self.assertRaises(IngestionError):
            self.approved()
        table = pq.read_table(self.root / '0.parquet')
        index = table.schema.get_field_index('tpep_pickup_datetime')
        table = table.set_column(index, 'tpep_pickup_datetime', table.column(index).cast(pa.timestamp('ms')))
        pq.write_table(table, self.source)
        with self.assertRaises(IngestionError):
            self.approved()
        self.assertEqual(self.s3.puts, [])

    def test_repeat_validates_raw_without_upload_reset_or_replacement(self):
        self.approved()
        before = copy.deepcopy(self.ch.tables)
        puts = len(self.s3.puts)
        self.ch.queries.clear()
        self.assertEqual(self.load()['status'], 'skipped')
        self.assertEqual(self.ch.tables, before)
        self.assertEqual(len(self.s3.puts), puts)
        self.assertEqual(self.ch.replacements, 1)
        self.assertFalse(any(q.startswith('TRUNCATE') for q in self.ch.queries))
        self.ch.tables[RAW].pop()
        with self.assertRaises(IngestionError):
            self.load()

    def test_changed_input_and_force_need_new_explicit_approval(self):
        first = self.approved()
        before = copy.deepcopy(self.ch.tables)
        for force in (False, True):
            if not force:
                table = pq.read_table(self.source)
                table = table.set_column(0, 'VendorID', pa.array([2, 2, 3], type=pa.int64()))
                pq.write_table(table, self.source)
            plan = self.load(dry_run=True, force=force)
            self.assertEqual(plan['dataset']['version'], 2)
            self.assertNotEqual(plan['digest'], first['digest'])
            with self.assertRaises(IngestionError):
                self.load(force=force, approve=first['digest'])
            self.assertEqual(self.ch.tables, before)
        second = self.approved()
        self.assertEqual(second['dataset']['version'], 2)
        self.assertEqual(len(self.ch.tables[RAW]), 3)
        self.assertEqual(self.ch.replacements, 2)
        forced = self.approved(force=True)
        self.assertEqual(forced['dataset']['version'], 3)
        self.assertEqual(len(self.ch.tables[RAW]), 3)

    def test_dry_run_creates_no_files_or_remote_writes(self):
        self.lock.unlink()  # Dry run must not even create the shared lock file.
        before = {str(p.relative_to(self.root)): p.read_bytes() for p in self.root.rglob('*') if p.is_file()}
        self.load(dry_run=True)
        after = {str(p.relative_to(self.root)): p.read_bytes() for p in self.root.rglob('*') if p.is_file()}
        self.assertEqual(before, after)
        self.assertEqual(self.s3.puts, [])
        self.assertEqual(self.ch.tables, {RAW: [], STAGING: []})
        self.assertEqual(self.status(), [])

    def test_approval_before_any_writes(self):
        for approve in (None, 'incorrect'):
            with self.assertRaisesRegex(IngestionError, 'approval'):
                self.load(approve=approve)
        self.assertFalse(self.s3.puts)
        self.assertEqual(self.status(), [])
        self.assertFalse(any(q.startswith('TRUNCATE') for q in self.ch.queries))

    def test_upload_failure_and_corruption_preserve_raw(self):
        self.s3.fail = True
        with self.assertRaises(RuntimeError):
            self.approved()
        self.s3.fail = False
        self.s3.corrupt_upload = True
        with self.assertRaisesRegex(IngestionError, 'Bronze bytes'):
            self.approved()
        self.assertEqual(self.ch.replacements, 0)
        self.assertEqual(self.status(), [])
        self.assertEqual(self.ch.tables[RAW], [])
        self.assertFalse(any(q.startswith('TRUNCATE') for q in self.ch.queries))

    def test_staging_failure_preserves_published_month_and_retry(self):
        self.approved()
        before = copy.deepcopy(self.ch.tables[RAW])
        self.ch.bad_stage = True
        with self.assertRaises(IngestionError):
            self.approved(force=True)
        self.assertEqual(self.ch.tables[RAW], before)
        self.assertEqual(self.status(), [('2024-02-01', 1, 'complete')])
        self.ch.bad_stage = False
        self.approved(force=True)
        self.assertEqual(len(self.ch.tables[RAW]), 3)

    def test_failed_replace_is_never_blindly_retried(self):
        self.ch.mode = 'before'
        with self.assertRaises(IngestionError):
            self.approved()
        self.ch.mode = None
        self.assertEqual(self.status(), [('2024-02-01', 1, 'intent')])
        with self.assertRaises(IngestionError):
            self.approved(force=True)
        self.assertEqual(self.ch.replacements, 0)
        self.assertEqual(self.ch.tables[RAW], [])

    def test_lost_ack_recovery_never_resets_staging_or_replaces_again(self):
        self.ch.mode = 'lost'
        with self.assertRaises(IngestionError):
            self.approved()
        self.assertEqual(self.status(), [('2024-02-01', 1, 'intent')])
        self.ch.mode = None
        self.ch.queries.clear()
        self.assertEqual(self.approved()['status'], 'recovered')
        self.assertEqual(self.ch.replacements, 1)
        self.assertFalse(any(q.startswith('TRUNCATE') for q in self.ch.queries))
        self.assertEqual(self.status(), [('2024-02-01', 1, 'complete')])

    def test_ledger_completion_failure_reconciles(self):
        original = publication_state.connect
        class Connection:
            def __init__(self, db):
                self.db = db
            def __enter__(self):
                self.db.__enter__()
                return self
            def __exit__(self, *args):
                return self.db.__exit__(*args)
            def execute(self, sql, *args):
                if sql.startswith("UPDATE publications SET status='complete'"):
                    raise sqlite3.OperationalError('simulated ledger write failure')
                return self.db.execute(sql, *args)
            def commit(self):
                self.db.commit()
        def connect(**kwargs):
            db = original(**kwargs)
            return db if kwargs.get('readonly') else Connection(db)
        with patch.object(publication_state, 'connect', side_effect=connect):
            with self.assertRaises(sqlite3.OperationalError):
                self.approved()
        self.assertEqual(self.status(), [('2024-02-01', 1, 'intent')])
        self.assertEqual(self.approved()['status'], 'recovered')
        self.assertEqual(self.ch.replacements, 1)

    def test_january_unchanged_when_february_is_published(self):
        january = self.root / 'yellow_tripdata_2024-01.parquet'
        january_table = pq.read_table(self.source)
        january_table = january_table.set_column(0, 'VendorID', pa.array([9, 8, 7], type=pa.int64()))
        pq.write_table(january_table, january)
        loader.load(january, s3=self.s3, ch=self.ch,
                    prompt=lambda msg: msg.split('digest ')[-1].rstrip(': '))
        before = copy.deepcopy(self.ch.tables[RAW])
        self.approved()
        january_rows = [r for r in self.ch.tables[RAW] if r['source_month'].month == 1]
        self.assertEqual(january_rows, before)
        self.assertEqual(len(self.ch.tables[RAW]), 6)
        self.assertTrue(any('REPLACE PARTITION 202402 ' in q for q in self.ch.queries))

    def test_existing_legacy_bronze_paths_are_reused(self):
        d = copy.deepcopy(self.d)
        d['source_month'] = '2024-02-01'
        from src.publish_yellow_taxi import run
        run(d, self.s3, self.ch, self.state, stage=True)
        run(d, self.s3, self.ch, self.state, approve=identity(d))
        self.assertEqual(self.load()['status'], 'skipped')
        self.assertFalse(self.s3.puts)
        self.assertEqual(self.ch.replacements, 1)

    def test_ledger_missing_or_unrelated_intent_blocks_all_uploads(self):
        self.ch.mode = 'before'
        with self.assertRaises(IngestionError):
            self.approved()
        january = self.root / 'yellow_tripdata_2024-01.parquet'
        shutil.copyfile(self.source, january)
        puts = len(self.s3.puts)
        with self.assertRaisesRegex(IngestionError, 'Unresolved'):
            loader.load(january, s3=self.s3, ch=self.ch)
        self.assertEqual(len(self.s3.puts), puts)
        (self.state / 'publication.sqlite').unlink()
        with self.assertRaisesRegex(IngestionError, 'ledger'):
            self.load()
        self.assertEqual(len(self.s3.puts), puts)

    def test_single_lock_spans_whole_load(self):
        def on_replace():
            with self.assertRaisesRegex(IngestionError, 'Another local'):
                self.approved(force=True)
        self.ch.on_replace = on_replace
        self.approved()

    def test_immutable_bronze_collision_is_not_overwritten(self):
        plan = self.load(dry_run=True)
        key = plan['dataset']['files'][0]['object_key']
        self.s3.objects[(loader.BUCKET, key)] = b'wrong bytes'
        with self.assertRaises(IngestionError):
            self.approved()
        self.assertEqual(self.s3.objects[(loader.BUCKET, key)], b'wrong bytes')
        self.assertEqual(self.status(), [])

    def test_cli_help_and_sanitized_failure(self):
        with patch('sys.stdout', new=io.StringIO()) as output:
            with self.assertRaises(SystemExit) as ctx:
                loader.main(['--help'])
        self.assertEqual(ctx.exception.code, 0)
        self.assertIn('--source-file', output.getvalue())
        with patch.object(loader, 'load', side_effect=RuntimeError('secret-password')):
            with self.assertLogs(loader.LOG, level='ERROR') as logs:
                self.assertEqual(loader.main(['--source-file', str(self.source)]), 1)
        self.assertNotIn('secret-password', '\n'.join(logs.output))

    def test_input_change_after_approval_cannot_change_snapshot(self):
        original = self.source.read_bytes()
        def prompt(message):
            self.source.write_bytes(b'changed after planning')
            return message.split('digest ')[-1].rstrip(': ')
        result = self.load(prompt=prompt)
        file = result['dataset']['files'][0]
        self.assertEqual(file['sha256'], hashlib.sha256(original).hexdigest())
        self.assertEqual(self.s3.objects[(file['bucket'], file['object_key'])], original)
        self.assertEqual(len(self.ch.tables[RAW]), 3)

    def test_conditional_upload_race_verifies_winning_object(self):
        def racing_put(**kwargs):
            body = kwargs['Body']
            value = body.read() if hasattr(body, 'read') else body
            self.s3.objects[(kwargs['Bucket'], kwargs['Key'])] = value
            raise s3_error('PreconditionFailed')
        self.s3.put_object = racing_put
        result = self.approved()
        self.assertEqual(result['status'], 'published')
        self.assertEqual(len(self.ch.tables[RAW]), 3)

    def test_manifest_failure_retry_reuses_verified_parquet(self):
        put = self.s3.put_object
        def fail_manifest(**kwargs):
            if kwargs['Key'].endswith('/manifest.json'):
                raise RuntimeError('manifest upload failed')
            return put(**kwargs)
        self.s3.put_object = fail_manifest
        with self.assertRaises(RuntimeError):
            self.approved()
        self.assertEqual(self.ch.replacements, 0)
        self.assertEqual(self.status(), [])
        self.s3.put_object = put
        self.approved()
        parquet_puts = [key for _, key in self.s3.puts if key.endswith('.parquet')]
        self.assertEqual(len(parquet_puts), 1)

    def test_readonly_ledger_connection_rejects_writes(self):
        with closing(publication_state.connect(readonly=True)) as db:
            with self.assertRaises(sqlite3.OperationalError):
                db.execute('CREATE TABLE forbidden (value INTEGER)')

    def test_cli_dry_run_and_approval_options_forwarded(self):
        with patch.object(loader, 'load') as load:
            self.assertEqual(loader.main(['--source-file', str(self.source), '--dry-run',
                                          '--force', '--approve-manifest-sha256', 'a' * 64]), 0)
        self.assertTrue(load.call_args.kwargs['dry_run'])
        self.assertTrue(load.call_args.kwargs['force'])
        self.assertEqual(load.call_args.kwargs['approve'], 'a' * 64)

    def test_real_boto3_request_shapes_are_supported_offline(self):
        from botocore.response import StreamingBody
        from botocore.stub import Stubber, ANY
        s3 = loader.boto3.client('s3', endpoint_url='http://127.0.0.1:9000',
                                aws_access_key_id='offline', aws_secret_access_key='offline',
                                region_name='us-east-1')
        manifest, manifest_key = loader.inspect_source(self.source, self.source.name)
        bucket, key = manifest['storage']['bucket'], manifest['storage']['object_key']
        contents = self.source.read_bytes()
        encoded = json.dumps(manifest, sort_keys=True).encode()
        with Stubber(s3) as stub:
            stub.add_client_error('head_object', service_error_code='404', http_status_code=404,
                                  expected_params={'Bucket': bucket, 'Key': key})
            stub.add_response('put_object', {}, {'Bucket': bucket, 'Key': key, 'Body': ANY,
                                                'ContentType': 'application/octet-stream', 'IfNoneMatch': '*'})
            stub.add_response('get_object', {'Body': StreamingBody(io.BytesIO(contents), len(contents))},
                              {'Bucket': bucket, 'Key': key})
            stub.add_client_error('head_object', service_error_code='404', http_status_code=404,
                                  expected_params={'Bucket': bucket, 'Key': manifest_key})
            stub.add_response('put_object', {}, {'Bucket': bucket, 'Key': manifest_key, 'Body': encoded,
                                                'ContentType': 'application/json', 'IfNoneMatch': '*'})
            stub.add_response('get_object', {'Body': StreamingBody(io.BytesIO(encoded), len(encoded))},
                              {'Bucket': bucket, 'Key': manifest_key})
            loader.ensure_bronze(s3, self.source, manifest, manifest_key)
            stub.assert_no_pending_responses()
        s3.close()

    def test_renamed_source_cannot_duplicate_ids_in_another_month(self):
        self.approved()
        before = copy.deepcopy(self.ch.tables[RAW])
        january = self.root / 'yellow_tripdata_2024-01.parquet'
        shutil.copyfile(self.source, january)
        with self.assertRaisesRegex(IngestionError, 'active in another reporting month'):
            loader.load(january, s3=self.s3, ch=self.ch,
                        prompt=lambda msg: msg.split('digest ')[-1].rstrip(': '))
        self.assertEqual(self.ch.tables[RAW], before)
        self.assertEqual(self.status(), [('2024-02-01', 1, 'complete')])


class DependencyDiagnosticsTests(unittest.TestCase):
    def test_missing_dependency_has_actionable_error_without_traceback(self):
        # -S disables third-party site packages; this subprocess cannot load data.
        result = subprocess.run(
            [sys.executable, '-S', '-m', 'src.load_yellow_taxi', '--help'],
            cwd=loader.ROOT, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn('Missing ingestion dependency', result.stderr)
        self.assertIn('requirements.txt', result.stderr)
        self.assertNotIn('Traceback', result.stderr)

    def test_missing_file_cli_fails_before_service_clients_or_ledger(self):
        with patch.object(loader, 'ClickHouse') as ch, \
             patch.object(loader.boto3, 'client') as s3, \
             patch.object(loader.publication_state, 'connect') as ledger, \
             patch('sys.stdin.isatty', return_value=False), \
             self.assertLogs(loader.LOG, level='ERROR') as logs:
            status = loader.main(['--source-file', '/nonexistent/m12-fixture/yellow_tripdata_2024-02.parquet'])
        self.assertEqual(status, 1)
        self.assertIn('Source file does not exist', '\n'.join(logs.output))
        ch.assert_not_called()
        s3.assert_not_called()
        ledger.assert_not_called()
