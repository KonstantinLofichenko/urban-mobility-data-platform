"""Opt-in coordinator primitives; never selected by existing CLIs.

One dedicated session owns the global lock. No automatic reconnect or retry.
External mutations must follow reservation, intent (Raw), and validation. A crash
leaves the reservation intact; recovery requires proof all old writers stopped.
"""
from contextlib import contextmanager
import re
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from src.ingest_yellow_taxi import IngestionError
from src.publish_yellow_taxi import identity, validate_dataset
from src.run_silver import validate_month

LOCK_ID = 62160201


class CoordinatorError(IngestionError):
    pass


class UncertainOutcome(CoordinatorError):
    """Stop external work; reconnect read-only and reconcile durable state."""


class Coordinator:
    def __init__(self, dsn):
        self.dsn = dsn
        self.db = None

    @contextmanager
    def locked(self):
        if self.db is not None:
            raise CoordinatorError('Session already active')
        try:
            with psycopg.connect(self.dsn, autocommit=True) as db:
                self.db = db
                if not db.execute('SELECT pg_try_advisory_lock(%s)', (LOCK_ID,)).fetchone()[0]:
                    raise CoordinatorError('Global publication lock is busy')
                yield self
        except (psycopg.OperationalError, psycopg.InterfaceError):
            raise UncertainOutcome('PostgreSQL connection lost; stop work and reconcile operation ID; do not retry mutations') from None
        finally:
            self.db = None

    @contextmanager
    def _transaction(self):
        if self.db is None:
            raise CoordinatorError('Global lock session required')
        # autocommit leaves no transaction open across external work.
        with self.db.transaction():
            self.db.execute('SET LOCAL synchronous_commit = on')
            yield self.db

    def inspect(self):
        """Separate read-only connection: no lock, reservation, or repair."""
        try:
            with psycopg.connect(self.dsn, autocommit=True) as db:
                db.execute('SET default_transaction_read_only = on')
                with db.transaction():
                    db.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
                    return {
                        'operations': db.execute('SELECT operation_id,kind,month,raw_digest,status FROM operations ORDER BY created_at').fetchall(),
                        'publications': db.execute('SELECT month,version,digest,status,manifest,query_id FROM publications ORDER BY month,version').fetchall(),
                    }
        except (psycopg.OperationalError, psycopg.InterfaceError):
            raise CoordinatorError('PostgreSQL inspection unavailable') from None

    def _raw(self, db, month, expected):
        row = db.execute('SELECT version,digest,status,manifest FROM publications WHERE month=%s ORDER BY version DESC LIMIT 1', (month,)).fetchone()
        if not row or row[2] != 'complete':
            raise CoordinatorError('Completed Raw publication required')
        dataset = validate_dataset(row[3])
        if dataset['source_month'] != month or dataset['version'] != row[0] or identity(dataset) != row[1]:
            raise CoordinatorError('Inconsistent Raw manifest')
        if row[1] != expected:
            raise CoordinatorError('Expected Raw digest mismatch')
        return dataset

    def reserve(self, operation_id, kind, month, raw_digest):
        """Caller supplies a stable UUID before attempting any external mutation."""
        operation_id = UUID(str(operation_id))
        validate_month(month)
        if kind not in ('raw', 'staging', 'silver') or not re.fullmatch('[0-9a-f]{64}', raw_digest):
            raise CoordinatorError('Invalid operation identity')
        with self._transaction() as db:
            old = db.execute('SELECT kind,month::text,raw_digest,status FROM operations WHERE operation_id=%s', (operation_id,)).fetchone()
            if old:
                if old[:3] != (kind, month, raw_digest):
                    raise CoordinatorError('Operation ID reused with different parameters')
                if old[3] == 'reserved':
                    raise CoordinatorError('Unresolved operation; explicit reconciliation required')
                return 'complete'
            if db.execute("SELECT 1 FROM operations WHERE status='reserved'").fetchone() or db.execute("SELECT 1 FROM publications WHERE status='intent'").fetchone():
                raise CoordinatorError('Unresolved operation or publication; reconciliation required')
            if kind == 'silver':
                self._raw(db, month, raw_digest)
            db.execute("INSERT INTO operations(operation_id,kind,month,raw_digest,status) VALUES (%s,%s,%s,%s,'reserved')", (operation_id, kind, month, raw_digest))
        return 'reserved'

    def _operation(self, db, operation_id):
        row = db.execute('SELECT kind,month::text,raw_digest,status FROM operations WHERE operation_id=%s', (UUID(str(operation_id)),)).fetchone()
        if not row or row[3] != 'reserved':
            raise CoordinatorError('Reserved operation required')
        return row

    def intent(self, operation_id, dataset, query_id):
        validate_dataset(dataset)
        with self._transaction() as db:
            kind, month, digest, _ = self._operation(db, operation_id)
            if kind != 'raw' or (month, digest) != (dataset['source_month'], identity(dataset)) or not query_id:
                raise CoordinatorError('Publication differs from reservation')
            latest = db.execute('SELECT version,digest,status,query_id FROM publications WHERE month=%s ORDER BY version DESC LIMIT 1', (month,)).fetchone()
            if latest and latest[0] >= dataset['version']:
                if latest == (dataset['version'], digest, 'intent', query_id):
                    return
                raise CoordinatorError('Stale version or existing publication; validate existing Raw instead')
            db.execute("INSERT INTO publications VALUES (%s,%s,%s,'intent',%s,%s)", (month, dataset['version'], digest, Jsonb(dataset), query_id))

    def finish(self, operation_id, *, validated=False):
        """Only after existing full Raw/Silver validation and writer termination.

        Also the explicit recovery endpoint: never reruns ClickHouse or dbt.
        Caller must establish old queries/children stopped and validate actual data.
        """
        if validated is not True:
            raise CoordinatorError('External outcome validation required')
        with self._transaction() as db:
            existing = db.execute('SELECT status FROM operations WHERE operation_id=%s', (UUID(str(operation_id)),)).fetchone()
            if existing == ('complete',):
                return
            kind, month, digest, _ = self._operation(db, operation_id)
            if kind == 'raw':
                result = db.execute("UPDATE publications SET status='complete' WHERE month=%s AND digest=%s AND status='intent'", (month, digest))
                if result.rowcount != 1:
                    raise CoordinatorError('Matching publication intent required')
            elif kind == 'silver':
                self._raw(db, month, digest)
            db.execute("UPDATE operations SET status='complete' WHERE operation_id=%s", (UUID(str(operation_id)),))
