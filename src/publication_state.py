"""Durable single-host coordinator identity; callers hold the staging lock."""
import json
import os
from pathlib import Path
import sqlite3
import uuid

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / 'data/publication'
LOCK = ROOT / 'data/locks/yellow_taxi_staging.lock'


def anchor():
    return LOCK.parent / 'yellow_taxi_publication.identity'


def migration_guard():
    from src.ingest_yellow_taxi import IngestionError
    if (STATE / 'postgres.active').exists():
        raise IngestionError('PostgreSQL coordinator active; legacy SQLite writers disabled')
    if (STATE / 'migration.intent').exists():
        raise IngestionError('Unresolved migration intent; operator reconciliation required')


def durable_file(path, value):
    with path.open('x') as f:
        f.write(value)
        f.flush()
        os.fsync(f.fileno())
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def initialize():
    """Explicit fresh installation only; never repair existing state implicitly."""
    from src.ingest_yellow_taxi import IngestionError, exclusive_attempt
    with exclusive_attempt(LOCK):
        migration_guard()
        STATE.mkdir(parents=True, exist_ok=True)
        ledger = STATE / 'publication.sqlite'
        if anchor().exists() or ledger.exists():
            raise IngestionError('Existing coordinator identity/state; reconcile instead of initializing')
        token = uuid.uuid4().hex
        # Anchor first: interrupted initialization must fail closed.
        durable_file(anchor(), json.dumps({'identity': token}))
        with sqlite3.connect(ledger) as db:
            db.execute('PRAGMA synchronous=FULL')
            db.execute('CREATE TABLE identity (token TEXT NOT NULL)')
            db.execute('INSERT INTO identity VALUES (?)', (token,))
            db.execute('CREATE TABLE publications (month TEXT, version INTEGER, digest TEXT, status TEXT, manifest TEXT, query_id TEXT NOT NULL, PRIMARY KEY(month,version))')
        info = ledger.stat()
        # Separate binding is exclusive and durable too.
        durable_file(STATE / 'ledger.binding', json.dumps({'device': info.st_dev, 'inode': info.st_ino}))
        fd = os.open(STATE, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def connect(*, readonly=False):
    from src.ingest_yellow_taxi import IngestionError
    db = None
    try:
        expected = json.loads(anchor().read_text())['identity']
        binding = json.loads((STATE / 'ledger.binding').read_text())
        ledger = STATE / 'publication.sqlite'
        info = ledger.stat()
        if binding != {'device': info.st_dev, 'inode': info.st_ino}:
            raise ValueError('ledger file replaced')
        db = sqlite3.connect(ledger.as_uri() + ('?mode=ro' if readonly else '?mode=rw'), uri=True)
        if db.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
            raise ValueError('ledger corruption')
        if db.execute('SELECT token FROM identity').fetchall() != [(expected,)]:
            raise ValueError('ledger identity mismatch')
        db.execute('SELECT month,version,digest,status,manifest,query_id FROM publications LIMIT 0')
        db.execute('PRAGMA synchronous=FULL')
        return db
    except (OSError, ValueError, KeyError, sqlite3.Error) as exc:
        if db is not None:
            db.close()
        raise IngestionError('Publication ledger missing, unreadable, replaced, or uninitialized; operator reconciliation required') from exc


def assert_no_pending():
    from src.ingest_yellow_taxi import IngestionError
    migration_guard()
    # Legacy ingestion before explicit publication initialization is allowed.
    if not anchor().exists() and not STATE.exists():
        return
    with connect() as db:
        pending = db.execute("SELECT query_id FROM publications WHERE status='intent'").fetchall()
    if pending:
        raise IngestionError(f'Unresolved publication intent; staging reset blocked; query_ids={pending}')


if __name__ == '__main__':
    initialize()
