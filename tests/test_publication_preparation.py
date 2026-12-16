"""Focused M1.6.2b checks: temporary SQLite and PostgreSQL only, no live clients."""
import copy
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import pgserver
from pgserver.postgres_server import POSTGRES_BIN_PATH
import psycopg
from psycopg.conninfo import make_conninfo

from src import publication_state
from src.ingest_yellow_taxi import BUCKET, IngestionError
from src.postgres_coordinator import Coordinator
from src.publication_runtime import ProductionRuntime
from src.publish_yellow_taxi import identity
from tools import migrate_publication_history as migration


def records():
    rows = []
    for month, status in [('2024-01-01', 'intent'), ('2024-02-01', 'complete')]:
        dataset = dict(schema_version=1, dataset_id='nyc_tlc.yellow', source_month=month,
                       version=1, expected_rows=1, files=[dict(bucket='bronze', object_key=month,
                       manifest_key=month+'.json', sha256='a'*64, row_count=1, ranges=[[0,1]])])
        rows.append(dict(month=month, version=1, digest=identity(dataset), status=status,
                         manifest=json.dumps(dataset, indent=2), query_id='original-'+month))
    return rows


class PreparationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.state = Path(self.tmp.name)/'state'
        self.lock = Path(self.tmp.name)/'locks'/'lock'
        changes = patch.multiple(publication_state, STATE=self.state, LOCK=self.lock)
        changes.start()
        self.addCleanup(changes.stop)
        publication_state.initialize()
        self.environment = patch.dict(os.environ, {
            'PUBLICATION_DB_PASSWORD': 'a'*64, 'PUBLICATION_BACKEND': 'disabled',
            'PUBLICATION_PROCESSING_ENABLED': 'false', 'PUBLICATION_MIGRATION_SHA256': '',
            'MINIO_USER': 'offline', 'MINIO_PASSWORD': 'offline'})
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def seed(self):
        with sqlite3.connect(self.state/'publication.sqlite') as db:
            for row in records():
                db.execute('INSERT INTO publications VALUES (?,?,?,?,?,?)', tuple(row[k] for k in ('month','version','digest','status','manifest','query_id')))
        return migration.sha256(self.state/'publication.sqlite')

    def test_device_exception_is_explicit_readonly_and_preserves_exact_history(self):
        checksum = self.seed()
        binding_file = self.state/'ledger.binding'
        binding = json.loads(binding_file.read_text())
        binding['device'] += 1
        binding_file.write_text(json.dumps(binding))
        before = {p: p.read_bytes() for p in (self.state/'publication.sqlite', binding_file, publication_state.anchor())}
        with self.assertRaisesRegex(IngestionError, 'Device ID mismatch'):
            migration.export_history(state=self.state, lock=self.lock, source_sha256=checksum)
        export = migration.export_history(state=self.state, lock=self.lock,
                         source_sha256=checksum, approved_device_mismatch=True)
        self.assertEqual(export['records'], records())
        artifact = Path(self.tmp.name)/'history.json'
        artifact.write_text(json.dumps(export))
        self.assertEqual(migration.read_export(artifact, migration.sha256(artifact)), records())
        with self.assertRaisesRegex(IngestionError, 'export SHA-256'):
            migration.read_export(artifact, '0'*64)
        self.assertEqual(before, {p: p.read_bytes() for p in before})
        with self.assertRaisesRegex(IngestionError, 'SHA-256'):
            migration.export_history(state=self.state, lock=self.lock, source_sha256='0'*64, approved_device_mismatch=True)
        binding['inode'] += 1
        binding_file.write_text(json.dumps(binding))
        with self.assertRaisesRegex(IngestionError, 'inode mismatch'):
            migration.export_history(state=self.state, lock=self.lock, source_sha256=checksum, approved_device_mismatch=True)

    def test_runtime_disabled_before_client_creation_and_marker_binding(self):
        runtime = ProductionRuntime()
        with patch('src.publication_runtime.ClickHouse') as ch, patch('src.publication_runtime.run_silver.resolve_profile') as profile:
            with self.assertRaisesRegex(IngestionError, 'disabled'):
                runtime.load('unused.parquet')
            with self.assertRaisesRegex(IngestionError, 'disabled'):
                runtime.silver('2024-02-01', expected_raw_digest='a'*64)
            ch.assert_not_called()
            profile.assert_not_called()
        with patch.dict(os.environ, {'PUBLICATION_BACKEND':'postgresql', 'PUBLICATION_PROCESSING_ENABLED':'true', 'PUBLICATION_MIGRATION_SHA256':'b'*64}):
            with self.assertRaisesRegex(IngestionError, 'marker'):
                runtime.authorize(Coordinator(runtime.dsn), 'mobility')
            (self.state/'migration.intent').write_text('freeze')
            (self.state/'postgres.active').write_text(json.dumps(dict(backend='postgresql', database='mobility_publication', migration_sha256='b'*64)))
            self.assertEqual(runtime.authorize(Coordinator(runtime.dsn), 'mobility'), BUCKET)
            with self.assertRaisesRegex(IngestionError, 'legacy SQLite'):
                publication_state.migration_guard()
            with patch('src.publication_runtime.ClickHouse') as ch, patch('src.publication_runtime.boto3.client'), patch('src.publication_runtime.postgres_launchers.load', return_value={'status':'fixture'}) as launch:
                self.assertEqual(runtime.load('unused.parquet')['status'], 'fixture')
                self.assertIs(launch.call_args.kwargs['_runtime'], runtime)
                self.assertEqual(launch.call_args.kwargs['database'], 'mobility')
            with patch('src.publication_runtime.run_silver.resolve_profile', return_value=('mobility_dbt', Mock())), patch('src.publication_runtime.postgres_launchers.run_silver', return_value={'status':'fixture'}) as launch:
                self.assertEqual(runtime.silver('2024-02-01', expected_raw_digest='d'*64)['status'], 'fixture')
                self.assertEqual(launch.call_args.kwargs['expected_raw_digest'], 'd'*64)
                self.assertIs(launch.call_args.kwargs['_runtime'], runtime)

    def test_external_reconciliation_uses_source_and_raw_validators_only(self):
        history = records()
        with patch.object(migration.publisher, 'compatible'), patch.object(migration, 'active_queries'), patch.object(migration.publisher, 'verified_sources') as sources, patch.object(migration.publisher, 'validate') as validate:
            sources.return_value.__enter__.return_value = []
            migration.verify_external(history, Mock(), Mock())
            self.assertEqual(sources.call_count, 2)
            self.assertEqual(validate.call_count, 1)  # Intent is preserved, never claimed complete.
            self.assertEqual(validate.call_args.args[3]['source_month'], '2024-02-01')


class DisposableProvisioningTest(unittest.TestCase):
    def test_provisioning_scope_permissions_and_atomic_history_import(self):
        with tempfile.TemporaryDirectory(prefix='pgprep-', dir='/tmp') as tmp:
            server = pgserver.get_server(Path(tmp)/'pgdata')
            try:
                with psycopg.connect(server.get_uri('postgres'), autocommit=True) as admin:
                    for name in ('metabase', 'mobility_airflow'):
                        admin.execute(psycopg.sql.SQL('CREATE DATABASE {}').format(psycopg.sql.Identifier(name)))
                    snapshot_sql = "SELECT oid,datname,datdba,datacl FROM pg_database WHERE datname IN ('metabase','mobility_airflow') ORDER BY datname"
                    before = admin.execute(snapshot_sql).fetchall()
                    environment = dict(os.environ, PUBLICATION_DB_PASSWORD='c'*64)
                    result = subprocess.run([str(POSTGRES_BIN_PATH/'psql'), '-X', server.get_uri('postgres'), '-f', str(Path('infra/publication/provision.sql').resolve())], env=environment, capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(admin.execute(snapshot_sql).fetchall(), before)
                dsn = server.get_uri('mobility_publication')
                with psycopg.connect(dsn, autocommit=True) as db:
                    self.assertEqual(db.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename").fetchall(), [('operations',), ('publications',)])
                coordinator = Coordinator(dsn)
                with coordinator.locked():
                    self.assertEqual(migration.import_records(coordinator, records()), 'imported')
                    self.assertEqual(migration.import_records(coordinator, records()), 'already-imported')
                    bad = copy.deepcopy(records())
                    bad[0]['status'] = 'complete'
                    with self.assertRaisesRegex(IngestionError, 'Nonempty'):
                        migration.import_records(coordinator, bad)
                state = coordinator.inspect()
                self.assertEqual(state['operations'], [])
                self.assertTrue(migration.equivalent(records(), migration.pg_records(state)))
                with psycopg.connect(make_conninfo(dsn, user='mobility_publication_app', password='c'*64), autocommit=True) as app:
                    app.execute('SELECT * FROM publications')
                    for sql in ('TRUNCATE publications', 'DELETE FROM publications', 'ALTER TABLE publications DISABLE TRIGGER ALL', "UPDATE publications SET query_id='changed'"):
                        with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                            app.execute(sql)
            finally:
                server.cleanup()


if __name__ == '__main__':
    unittest.main()
