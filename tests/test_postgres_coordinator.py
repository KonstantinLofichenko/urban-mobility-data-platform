"""Real PostgreSQL, synthetic manifests, fresh database per test; no .env access.

Install requirements.txt and requirements-coordinator-test.txt, then run unittest.
"""
from pathlib import Path
from contextlib import contextmanager
from unittest.mock import patch
import tempfile
import unittest
from uuid import uuid4

import pgserver
import psycopg
from psycopg.conninfo import make_conninfo

from src.postgres_coordinator import Coordinator, CoordinatorError, UncertainOutcome
from src.publish_yellow_taxi import identity


def dataset():
    return dict(schema_version=1, dataset_id='nyc_tlc.yellow', version=1,
                source_month='2025-03-01', expected_rows=1,
                files=[dict(sha256='a'*64, row_count=1, ranges=[[0, 1]],
                            bucket='synthetic', object_key='data', manifest_key='manifest')])


class PostgresTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory(prefix='coordinator-test-')
        cls.server = pgserver.get_server(Path(cls.tmp.name)/'pgdata')
        cls.admin = psycopg.connect(cls.server.get_uri(), autocommit=True)

    @classmethod
    def tearDownClass(cls):
        cls.admin.close()
        cls.server.cleanup()
        cls.tmp.cleanup()

    def setUp(self):
        self.name = 'test_' + uuid4().hex
        self.admin.execute(psycopg.sql.SQL('CREATE DATABASE {}').format(psycopg.sql.Identifier(self.name)))
        self.dsn = make_conninfo(self.server.get_uri(), dbname=self.name)
        with psycopg.connect(self.dsn, autocommit=True) as db:
            db.execute(Path('sql/postgres/publication_coordinator.sql').read_text())
        self.c = Coordinator(self.dsn)
        self.d = dataset()
        self.digest = identity(self.d)
        self.op = uuid4()

    def tearDown(self):
        self.admin.execute(psycopg.sql.SQL('DROP DATABASE {} WITH (FORCE)').format(psycopg.sql.Identifier(self.name)))

    def reserve(self, kind='raw'):
        return self.c.reserve(self.op, kind, self.d['source_month'], self.digest)

    def publish(self):
        with self.c.locked():
            self.reserve()
            self.c.intent(self.op, self.d, 'synthetic-query')
            self.c.finish(self.op, validated=True)

    def test_global_contention_all_kinds_and_months(self):
        with self.c.locked():
            self.reserve()
            for kind in ('raw', 'staging', 'silver'):
                with self.assertRaisesRegex(CoordinatorError, 'busy'):
                    with Coordinator(self.dsn).locked():
                        pass
            self.assertEqual(self.c.db.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)
        with Coordinator(self.dsn).locked() as other:
            for kind in ('raw', 'staging', 'silver'):
                with self.assertRaisesRegex(CoordinatorError, 'Unresolved'):
                    other.reserve(uuid4(), kind, '2025-04-01', self.digest)

    def test_intent_durable_crash_recovery_and_idempotency(self):
        with self.assertRaises(RuntimeError):
            with self.c.locked():
                self.reserve()
                self.c.intent(self.op, self.d, 'synthetic-query')
                self.c.intent(self.op, self.d, 'synthetic-query')
                raise RuntimeError('simulated process failure')
        self.assertEqual(self.c.inspect()['publications'][0][3], 'intent')
        with self.c.locked():
            with self.assertRaisesRegex(CoordinatorError, 'Unresolved'):
                self.reserve()
            with self.assertRaisesRegex(CoordinatorError, 'validation'):
                self.c.finish(self.op)
            self.c.finish(self.op, validated=True)
            self.assertEqual(self.reserve(), 'complete')
            with self.assertRaises(CoordinatorError):
                self.c.reserve(self.op, 'silver', '2025-03-01', self.digest)
        self.assertEqual(self.c.inspect()['publications'][0][3], 'complete')

    def test_expected_raw_digest_and_silver(self):
        self.publish()
        with self.c.locked():
            with self.assertRaisesRegex(CoordinatorError, 'digest mismatch'):
                self.c.reserve(uuid4(), 'silver', '2025-03-01', 'b'*64)
            op = uuid4()
            self.c.reserve(op, 'silver', '2025-03-01', self.digest)
            self.c.finish(op, validated=True)
        self.assertEqual(len(self.c.inspect()['operations']), 2)

    def test_connection_loss_keeps_reservation(self):
        with self.assertRaises(UncertainOutcome):
            with self.c.locked():
                self.reserve()
                pid = self.c.db.info.backend_pid
                with psycopg.connect(self.dsn, autocommit=True) as killer:
                    killer.execute('SELECT pg_terminate_backend(%s)', (pid,))
                self.c.intent(self.op, self.d, 'never-issued')
        with self.c.locked():
            with self.assertRaisesRegex(CoordinatorError, 'Unresolved'):
                self.c.reserve(uuid4(), 'staging', '2025-04-01', self.digest)
        self.assertEqual(self.c.inspect()['operations'][0][4], 'reserved')

    def test_invalid_transitions_and_unique_unresolved(self):
        with self.c.locked():
            self.reserve()
            with self.assertRaises(CoordinatorError):
                self.c.finish(self.op, validated=True)
            wrong = dict(self.d, version=2)
            with self.assertRaises(CoordinatorError):
                self.c.intent(self.op, wrong, 'wrong')
            self.c.intent(self.op, self.d, 'synthetic-query')
        with psycopg.connect(self.dsn, autocommit=True) as db:
            for sql in ("DELETE FROM operations", "UPDATE operations SET kind='silver'",
                        "UPDATE publications SET digest=repeat('b',64)",
                        "INSERT INTO operations VALUES (gen_random_uuid(),'raw','2025-04-01',repeat('a',64),'reserved',now())"):
                with self.assertRaises(psycopg.Error):
                    db.execute(sql)
        with self.c.locked():
            self.c.finish(self.op, validated=True)
        with psycopg.connect(self.dsn, autocommit=True) as db:
            with self.assertRaises(psycopg.Error):
                db.execute("UPDATE publications SET status='intent'")

    def test_lost_commit_acknowledgment_is_not_retried(self):
        real_transaction = self.c._transaction
        @contextmanager
        def lost_ack():
            with real_transaction() as db:
                yield db
            # Server committed, but client never received confirmation.
            raise psycopg.OperationalError('simulated lost acknowledgment')
        with self.assertRaises(UncertainOutcome):
            with self.c.locked():
                with patch.object(self.c, '_transaction', lost_ack):
                    self.reserve()
        self.assertEqual(self.c.inspect()['operations'][0][4], 'reserved')
        with self.c.locked():
            with self.assertRaisesRegex(CoordinatorError, 'Unresolved'):
                self.reserve()

    def test_staging_and_completion_idempotency(self):
        with self.c.locked():
            self.reserve('staging')
            self.c.finish(self.op, validated=True)
            self.c.finish(self.op, validated=True)
            self.assertEqual(self.reserve('staging'), 'complete')
        self.assertEqual(self.c.inspect()['publications'], [])

    def test_readonly_and_permissions(self):
        # Roles exist only in this disposable cluster, never on live PostgreSQL.
        role = 'reader_' + uuid4().hex
        with psycopg.connect(self.dsn, autocommit=True) as db:
            db.execute(psycopg.sql.SQL('CREATE ROLE {}').format(psycopg.sql.Identifier(role)))
            db.execute(psycopg.sql.SQL('GRANT SELECT ON publications,operations TO {}').format(psycopg.sql.Identifier(role)))
            db.execute(psycopg.sql.SQL('SET ROLE {}').format(psycopg.sql.Identifier(role)))
            db.execute('SELECT * FROM publications')
            with self.assertRaises(psycopg.errors.InsufficientPrivilege):
                db.execute("INSERT INTO operations VALUES (gen_random_uuid(),'raw','2025-03-01',repeat('a',64),'reserved',now())")
        self.assertEqual(self.c.inspect(), {'operations': [], 'publications': []})
        with self.assertRaises(CoordinatorError):
            self.reserve()


if __name__ == '__main__':
    unittest.main()
