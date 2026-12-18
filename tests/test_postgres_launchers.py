"""Real disposable PostgreSQL + existing synthetic Arrow/in-memory service fixtures.

No real ClickHouse/MinIO clients, .env reads, subprocesses, or dbt processing.
"""
import copy
import hashlib
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

import pgserver
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg.conninfo import make_conninfo

# Existing fixture modules use flat unittest-discovery imports.
sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_publish_yellow_taxi as fixtures
from test_load_yellow_taxi import S3
# Keep test fixtures separate from the installed dbt package under pytest.
sys.path.insert(0, str(Path(__file__).resolve().parent / 'dbt'))
from test_silver_launcher import FakeClickHouse as SilverFixture
from src import load_yellow_taxi as loader, run_silver as silver
from src import postgres_launchers as launchers, publication_state
from src.postgres_coordinator import Coordinator, CoordinatorError, UncertainOutcome
from src.ingest_yellow_taxi import IngestionError, transport_batch
from src.publish_yellow_taxi import RAW, STAGING, COLUMNS, identity


class RawClickHouse(fixtures.FakeClickHouse):
    def __init__(self, test):
        super().__init__(test.root)
        self.test = test
        self.queries = []
        self.on_mutation = None

    def idle(self):
        if self.test.c.db is not None:
            self.test.assertEqual(self.test.c.db.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)

    def insert(self, batch, *, table):
        self.idle()
        self.test.assertEqual(table, self.test.database+'.yellow_taxi_raw_staging')
        self.tables[STAGING].extend(transport_batch(batch).to_pylist())
        if self.mode == 'bad_stage':
            self.tables[STAGING][-1]['VendorID'] = 999

    def execute(self, sql, *, query_id=None):
        self.idle()
        self.queries.append(sql)
        if 'FROM system.columns' in sql:
            return json.dumps({'data': [dict(name=c) for c in COLUMNS]}).encode()
        if 'sum(cityHash64' in sql:
            partition = re.search(r'toYYYYMM\(source_month\) != (\d+)', sql)[1]
            rows = [r for r in self.tables[RAW] if r['source_month'].strftime('%Y%m') != partition]
            return json.dumps({'data': [{'value': hashlib.sha256(repr(rows).encode()).hexdigest()}]}).encode()
        sql = sql.replace(self.test.database+'.yellow_taxi_raw_staging', STAGING).replace(self.test.database+'.yellow_taxi_raw', RAW)
        if sql.startswith('SELECT count() FROM '+RAW):
            partition = re.search(r'= (\d+)', sql)[1]
            return str(sum(r['source_month'].strftime('%Y%m') == partition for r in self.tables[RAW])).encode()
        if sql.startswith('ALTER'):
            state = self.test.c.inspect()
            pending = [r for r in state['publications'] if r[3] == 'intent']
            self.test.assertEqual(len(pending), 1)
            self.test.assertEqual(pending[0][5], query_id)
            self.test.assertEqual(state['operations'][-1][4], 'reserved')
            if self.on_mutation:
                self.on_mutation()
            if self.mode == 'before':
                raise IngestionError('synthetic ClickHouse failure')
            month = re.search(r'PARTITION (\d+)', sql)[1]
            keep = lambda r: r['source_month'].strftime('%Y%m') != month
            self.tables[RAW] = [r for r in self.tables[RAW] if keep(r)] + copy.deepcopy([r for r in self.tables[STAGING] if not keep(r)])
            self.replacements += 1
            if self.mode == 'lost':
                raise IngestionError('synthetic lost ClickHouse acknowledgment')
            if self.mode == 'bad_raw':
                self.tables[RAW][0]['VendorID'] = 999
            return b''
        return super().execute(sql, query_id=query_id)


class SilverClickHouse(SilverFixture):
    def __init__(self, test):
        super().__init__()
        self.test = test
        self.raw_rows = self.source_rows = self.silver_rows = self.unique = 3

    def execute(self, sql, **kwargs):
        if self.test.c.db is not None:
            self.test.assertEqual(self.test.c.db.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)
        if 'system.processes' in sql:
            return b'0\n'
        return super().execute(sql.replace(f'`{self.test.database}`.`yellow_taxi_raw`', '`mobility`.`yellow_taxi_raw`'))


class LauncherTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cluster = tempfile.TemporaryDirectory(prefix='pg-launchers-')
        cls.server = pgserver.get_server(Path(cls.cluster.name)/'pgdata')
        cls.admin = psycopg.connect(cls.server.get_uri(), autocommit=True)

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()
        cls.server.cleanup()
        cls.cluster.cleanup()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        token = uuid4().hex
        self.name = 'test_'+token
        self.database = 'mobility_pg_test_'+token
        self.admin.execute(psycopg.sql.SQL('CREATE DATABASE {}').format(psycopg.sql.Identifier(self.name)))
        self.dsn = make_conninfo(self.server.get_uri(), dbname=self.name)
        with psycopg.connect(self.dsn, autocommit=True) as db:
            db.execute(Path('sql/postgres/publication_coordinator.sql').read_text())
        self.c = Coordinator(self.dsn)
        self.month = '2025-03-01'
        self.s3 = S3({})
        self.ch = RawClickHouse(self)
        self.d = dict(schema_version=1, dataset_id='nyc_tlc.yellow', version=1,
                      source_month=self.month, expected_rows=3, files=[])
        fixtures.PublicationTests.add_file(self, 0)
        self.source = self.root/'yellow_tripdata_2025-03.parquet'
        self.source.write_bytes((self.root/'0.parquet').read_bytes())
        self.op = uuid4()
        # Any accidental use of SQLite is a failure, never a fallback.
        self.sqlite_guard = patch.object(publication_state, 'connect', side_effect=AssertionError('SQLite fallback'))
        self.sqlite_guard.start()

    def tearDown(self):
        self.sqlite_guard.stop()
        self.admin.execute(psycopg.sql.SQL('DROP DATABASE {} WITH (FORCE)').format(psycopg.sql.Identifier(self.name)))
        self.tmp.cleanup()

    def load(self, **kwargs):
        return loader.load_postgres(self.source, coordinator=self.c, database=self.database,
                                    s3=self.s3, ch=self.ch, operation_id=self.op, **kwargs)

    def approved(self, **kwargs):
        return self.load(prompt=lambda message: message.split('digest ')[-1].rstrip(': '), **kwargs)

    def terminate(self):
        with psycopg.connect(self.dsn, autocommit=True) as db:
            db.execute('SELECT pg_terminate_backend(%s)', (self.c.db.info.backend_pid,))

    def assert_blocked(self):
        self.assertEqual(self.c.inspect()['operations'][0][4], 'reserved')
        with Coordinator(self.dsn).locked() as other:
            with self.assertRaisesRegex(CoordinatorError, 'Unresolved'):
                other.reserve(uuid4(), 'raw', '2025-04-01', 'a'*64)
            with self.assertRaisesRegex(CoordinatorError, 'Unresolved'):
                other.reserve(uuid4(), 'silver', '2025-04-01', 'a'*64)

    def test_raw_sequence_idempotency_force_and_dry_run(self):
        self.assertEqual(self.load(dry_run=True)['status'], 'dry-run')
        self.assertEqual(self.c.inspect(), {'publications': [], 'operations': []})
        self.assertFalse(self.s3.puts)
        with self.assertRaisesRegex(IngestionError, 'approval'):
            self.load(approve='a'*64)
        result = self.approved()
        self.assertEqual(result['status'], 'published')
        self.assertEqual(self.c.inspect()['publications'][0][3], 'complete')
        puts = list(self.s3.puts)
        self.assertEqual(self.load()['status'], 'skipped')
        self.assertEqual(self.ch.replacements, 1)
        self.assertEqual(self.s3.puts, puts)
        self.op = uuid4()
        forced = self.approved(force=True)
        self.assertEqual(forced['dataset']['version'], 2)
        self.assertEqual(self.ch.replacements, 2)
        # Every sent mutation targets the isolated namespace.
        for sql in self.ch.queries:
            if sql.startswith(('TRUNCATE', 'ALTER')):
                self.assertIn(self.database, sql)
                self.assertNotIn('mobility.', sql)

    def test_loss_after_reservation_blocks_new_processing(self):
        reserve = self.c.reserve
        def lost(*args, **kwargs):
            result = reserve(*args, **kwargs)
            self.terminate()
            return result
        with patch.object(self.c, 'reserve', lost), self.assertRaises(UncertainOutcome):
            self.approved()
        self.assertFalse(self.s3.puts)
        self.assertEqual(self.ch.replacements, 0)
        self.assert_blocked()
        with self.assertRaisesRegex(IngestionError, 'Unresolved'):
            self.approved()

    def test_loss_after_intent_keeps_evidence(self):
        intent = self.c.intent
        def lost(*args):
            intent(*args)
            self.terminate()
        with patch.object(self.c, 'intent', lost), self.assertRaises(UncertainOutcome):
            self.approved()
        self.assertEqual(self.ch.replacements, 0)
        self.assertEqual(self.c.inspect()['publications'][0][3], 'intent')
        self.assertEqual(self.c.inspect()['publications'][0][5], f'mobility-yellow-staging-{self.op}')
        self.assert_blocked()

    def test_clickhouse_failure_and_reconciliation(self):
        self.ch.mode = 'lost'
        with self.assertRaises(IngestionError):
            self.approved()
        self.assert_blocked()
        replacements = self.ch.replacements
        result = launchers.reconcile_raw(self.op, coordinator=self.c, database=self.database,
                                         s3=self.s3, ch=self.ch)
        self.assertEqual(result['status'], 'recovered')
        self.assertEqual(self.ch.replacements, replacements)
        self.assertEqual(self.c.inspect()['operations'][0][4], 'complete')
        self.assertEqual(self.load()['status'], 'skipped')

    def test_publication_failure_before_replace_cannot_complete(self):
        self.ch.mode = 'before'
        with self.assertRaises(IngestionError):
            self.approved()
        with self.assertRaises(IngestionError):
            launchers.reconcile_raw(self.op, coordinator=self.c, database=self.database, s3=self.s3, ch=self.ch)
        self.assert_blocked()

    def assert_readback_blocks_completion(self, mode):
        self.ch.mode = mode
        with patch.object(self.c, 'finish', wraps=self.c.finish) as finish:
            with self.assertRaises(IngestionError):
                self.approved()
            finish.assert_not_called()
        self.assert_blocked()

    def test_staging_readback_failure_never_calls_completion(self):
        self.assert_readback_blocks_completion('bad_stage')
        self.assertEqual(self.ch.replacements, 0)

    def test_raw_readback_failure_never_calls_completion(self):
        self.assert_readback_blocks_completion('bad_raw')
        self.assertEqual(self.ch.replacements, 1)

    def test_lost_completion_acknowledgment_no_retry(self):
        finish = self.c.finish
        def lost(*args, **kwargs):
            finish(*args, **kwargs)
            raise psycopg.OperationalError('lost completion acknowledgment')
        with patch.object(self.c, 'finish', side_effect=lost) as calls:
            with self.assertRaises(UncertainOutcome):
                self.approved()
            self.assertEqual(calls.call_count, 1)
        self.assertEqual(self.c.inspect()['operations'][0][4], 'complete')
        self.assertEqual(self.load()['status'], 'skipped')
        self.assertEqual(self.ch.replacements, 1)

    def test_duplicate_version_rejected(self):
        self.approved()
        with psycopg.connect(self.dsn, autocommit=True) as db:
            with self.assertRaises(psycopg.errors.UniqueViolation):
                db.execute("INSERT INTO publications SELECT month,version,digest,'intent',manifest,'duplicate-query' FROM publications")

    def test_reader_permissions_prevent_external_mutations(self):
        role = 'reader_'+uuid4().hex
        with psycopg.connect(self.dsn, autocommit=True) as db:
            db.execute(psycopg.sql.SQL('CREATE ROLE {}').format(psycopg.sql.Identifier(role)))
            db.execute(psycopg.sql.SQL('GRANT SELECT ON publications,operations TO {}').format(psycopg.sql.Identifier(role)))
        self.c = Coordinator(make_conninfo(self.dsn, options=f'-c role={role}'))
        self.assertEqual(self.c.inspect(), {'publications': [], 'operations': []})
        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
            self.approved()
        self.assertFalse(self.s3.puts)
        self.assertEqual(self.ch.replacements, 0)

    def test_live_names_and_missing_clients_rejected(self):
        for database in ('mobility', 'mobility_dbt', 'mobility_dbt_m14_shadow', 'mobility_pg_test_bad'):
            with self.assertRaisesRegex(IngestionError, 'isolated'):
                loader.load_postgres(self.source, coordinator=self.c, database=database, s3=self.s3, ch=self.ch)
        other = Coordinator(make_conninfo(self.dsn, dbname='publication_live'))
        with self.assertRaisesRegex(IngestionError, 'disposable'):
            loader.load_postgres(self.source, coordinator=other, database=self.database, s3=self.s3, ch=self.ch)
        with self.assertRaises(TypeError):
            self.load(validated=True)

    def silver(self, executor=None, **kwargs):
        return silver.run_postgres(self.month, coordinator=self.c, database=self.database,
                                   client=self.silver_ch, executor=executor or self.executor,
                                   expected_raw_digest=kwargs.pop('expected_raw_digest', self.digest),
                                   operation_id=uuid4(), **kwargs)

    def setup_silver(self):
        self.digest = self.approved()['digest']
        self.silver_ch = SilverClickHouse(self)
        def execute(command, env):
            self.assertEqual(command[0], 'isolated-silver')
            self.assertEqual(json.loads(env[silver.MARKER])['raw_digest'], self.digest)
            self.assertEqual(self.c.inspect()['operations'][-1][4], 'reserved')
            with self.assertRaisesRegex(CoordinatorError, 'busy'):
                with Coordinator(self.dsn).locked():
                    pass
            self.silver_ch.ran = True
            return 0
        self.executor = Mock(side_effect=execute)

    def test_silver_full_validation_and_digest(self):
        self.setup_silver()
        before = self.c.inspect()
        self.assertEqual(self.silver(dry_run=True)['status'], 'preflight-only')
        self.assertEqual(self.c.inspect(), before)
        with self.assertRaisesRegex(IngestionError, 'digest mismatch'):
            self.silver(expected_raw_digest='b'*64)
        self.executor.assert_not_called()
        self.assertEqual(self.silver()['status'], 'verified')
        self.assertEqual(sum('EXCEPT ALL' in q for q in self.silver_ch.queries), 2)
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'complete')

    def test_silver_interrupt_leaves_global_barrier(self):
        self.setup_silver()
        with self.assertRaises(KeyboardInterrupt):
            self.silver(executor=Mock(side_effect=KeyboardInterrupt()))
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'reserved')
        with self.assertRaisesRegex(IngestionError, 'Unresolved'):
            self.silver()
        self.assertEqual(self.ch.replacements, 1)

    def test_silver_full_validation_failure_never_completes(self):
        self.setup_silver()
        self.silver_ch.differences = 1
        with patch.object(self.c, 'finish', wraps=self.c.finish) as finish:
            with self.assertRaisesRegex(IngestionError, 'full-row'):
                self.silver()
            finish.assert_not_called()
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'reserved')

    def test_other_raw_month_unchanged_and_renamed_source_rejected(self):
        self.approved()
        before = copy.deepcopy(self.ch.tables[RAW])
        self.source = self.root/'yellow_tripdata_2025-04.parquet'
        self.source.write_bytes((self.root/'0.parquet').read_bytes())
        self.op = uuid4()
        with self.assertRaisesRegex(IngestionError, 'another reporting month'):
            self.approved()
        self.assertEqual(self.ch.tables[RAW], before)
        self.assertEqual(self.ch.replacements, 1)

    def test_bronze_failure_preserves_reservation(self):
        self.s3.corrupt_upload = True
        with self.assertRaisesRegex(IngestionError, 'Bronze bytes'):
            self.approved()
        self.assert_blocked()
        self.assertEqual(self.ch.replacements, 0)

    def test_silver_loss_after_reservation_prevents_executor(self):
        self.setup_silver()
        reserve = self.c.reserve
        def lost(*args, **kwargs):
            result = reserve(*args, **kwargs)
            self.terminate()
            return result
        with patch.object(self.c, 'reserve', lost), self.assertRaises(UncertainOutcome):
            self.silver()
        self.executor.assert_not_called()
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'reserved')

    def test_silver_nonzero_execution_stays_unresolved(self):
        self.setup_silver()
        with self.assertRaisesRegex(IngestionError, 'dbt failed'):
            self.silver(executor=Mock(return_value=1))
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'reserved')

    def test_silver_raw_and_other_month_fingerprints_checked(self):
        self.setup_silver()
        self.silver_ch.raw_changed = True
        with self.assertRaisesRegex(IngestionError, 'Raw partition changed'):
            self.silver()
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'reserved')

    def test_silver_other_month_changes_block_completion(self):
        self.setup_silver()
        self.silver_ch.other_changed = True
        with self.assertRaisesRegex(IngestionError, 'unrelated Silver month'):
            self.silver()
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'reserved')

    def test_shared_lock_blocks_raw_while_silver_executor_runs(self):
        self.setup_silver()
        def blocked_raw(command, env):
            with self.assertRaisesRegex(CoordinatorError, 'busy'):
                loader.load_postgres(self.source, coordinator=Coordinator(self.dsn),
                                     database=self.database, s3=self.s3, ch=self.ch,
                                     operation_id=uuid4(), force=True)
            self.silver_ch.ran = True
            return 0
        self.assertEqual(self.silver(executor=blocked_raw)['status'], 'verified')


    def test_minimal_writer_permissions_and_forbidden_ddl(self):
        role = 'writer_'+uuid4().hex
        with psycopg.connect(self.dsn, autocommit=True) as db:
            db.execute(psycopg.sql.SQL('CREATE ROLE {}').format(psycopg.sql.Identifier(role)))
            db.execute(psycopg.sql.SQL('GRANT SELECT,INSERT,UPDATE ON publications,operations TO {}').format(psycopg.sql.Identifier(role)))
        writer_dsn = make_conninfo(self.dsn, options=f'-c role={role}')
        self.c = Coordinator(writer_dsn)
        self.assertEqual(self.approved()['status'], 'published')
        with psycopg.connect(writer_dsn, autocommit=True) as db:
            for sql in ('TRUNCATE publications', 'ALTER TABLE operations DISABLE TRIGGER ALL', 'DELETE FROM publications'):
                with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                    db.execute(sql)

    def test_uncommitted_completion_connection_loss_keeps_intent(self):
        def lost(*args, **kwargs):
            self.terminate()
            self.c.db.execute('SELECT 1')
        with patch.object(self.c, 'finish', lost), self.assertRaises(UncertainOutcome):
            self.approved()
        self.assertEqual(self.c.inspect()['publications'][0][3], 'intent')
        self.assert_blocked()
        self.assertEqual(self.ch.replacements, 1)

    def test_raw_skip_still_requires_full_readback(self):
        self.approved()
        self.ch.tables[RAW][0]['VendorID'] = 999
        with self.assertRaises(IngestionError):
            self.load()
        self.assertEqual(self.ch.replacements, 1)

    def test_silver_connection_loss_after_external_work_stays_unresolved(self):
        self.setup_silver()
        def lost(command, env):
            self.silver_ch.ran = True
            self.terminate()
            return 0
        with self.assertRaises(UncertainOutcome):
            self.silver(executor=lost)
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'reserved')


    def test_raw_new_month_preserves_original_full_rows(self):
        self.approved()
        before = copy.deepcopy(self.ch.tables[RAW])
        table = pq.read_table(self.source)
        table = table.set_column(0, 'VendorID', pa.array([7, 8, 9], type=pa.int64()))
        self.source = self.root/'yellow_tripdata_2025-04.parquet'
        pq.write_table(table, self.source)
        self.op = uuid4()
        self.assertEqual(self.approved()['status'], 'published')
        original = [r for r in self.ch.tables[RAW] if r['source_month'].isoformat() == '2025-03-01']
        self.assertEqual(original, before)
        self.assertEqual(len(self.ch.tables[RAW]), 6)


    def test_silver_lost_completion_ack_never_reports_success(self):
        self.setup_silver()
        finish = self.c.finish
        def lost(*args, **kwargs):
            finish(*args, **kwargs)
            raise psycopg.OperationalError('synthetic lost Silver completion acknowledgment')
        with patch.object(self.c, 'finish', lost):
            with self.assertLogs(level='INFO') as output:
                with self.assertRaises(UncertainOutcome):
                    self.silver()
        self.assertNotIn('Silver SUCCESS', '\n'.join(output.output))
        self.assertEqual(self.c.inspect()['operations'][-1][4], 'complete')

    def test_disposable_database_and_resource_binding_required(self):
        other = Coordinator(make_conninfo(self.dsn, dbname='test_'+uuid4().hex))
        with self.assertRaisesRegex(IngestionError, 'must match'):
            loader.load_postgres(self.source, coordinator=other, database=self.database,
                                 s3=self.s3, ch=self.ch)
        self.assertFalse(self.s3.puts)



if __name__ == '__main__':
    unittest.main()
