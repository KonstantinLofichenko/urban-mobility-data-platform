"""One-time Jan/Feb 2024 history export/import. Never repairs SQLite bindings.

Live export (including the device-only exception) and import require separate
approval. This module has no automatic invocation from application launchers.
"""
import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3

import boto3
from psycopg.types.json import Jsonb
from psycopg.conninfo import conninfo_to_dict

from src import publication_state, publish_yellow_taxi as publisher
from src.ingest_yellow_taxi import ClickHouse, IngestionError, exclusive_attempt
from src.postgres_coordinator import Coordinator
from src.postgres_launchers import active_queries

MONTHS = {'2024-01-01', '2024-02-01'}


def sha256(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def validate_records(records):
    seen, queries, months = set(), set(), set()
    for row in records:
        if not isinstance(row, dict) or set(row) != {'month', 'version', 'digest', 'status', 'manifest', 'query_id'}:
            raise IngestionError('Invalid historical record shape')
        dataset = publisher.validate_dataset(json.loads(row['manifest']))
        key = (row['month'], row['version'])
        if (row['month'] not in MONTHS or key in seen or row['query_id'] in queries
                or not isinstance(row['query_id'], str) or not row['query_id']
                or row['status'] not in ('intent', 'complete')
                or dataset['source_month'] != row['month'] or dataset['version'] != row['version']
                or publisher.identity(dataset) != row['digest']):
            raise IngestionError('Historical identity, state, manifest or digest mismatch')
        seen.add(key)
        queries.add(row['query_id'])
        months.add(row['month'])
    if months != MONTHS:
        raise IngestionError('Expected January and February 2024 only; missing or additional history requires review')
    return sorted(records, key=lambda r: (r['month'], r['version']))


def export_history(*, state, lock, source_sha256, approved_device_mismatch=False):
    """Immutable SQLite reads only, writers stopped; exception is device ID ONLY."""
    ledger = Path(state)/'publication.sqlite'
    binding_path = Path(state)/'ledger.binding'
    anchor = Path(lock).parent/'yellow_taxi_publication.identity'
    for path in (ledger, binding_path, anchor):
        if path.is_symlink():
            raise IngestionError('Symlinked publication identity/state requires separate review')
    if any(Path(str(ledger)+suffix).exists() for suffix in ('-wal', '-shm', '-journal')):
        raise IngestionError('SQLite sidecars present; stop writers and review a consistent backup first')
    original = ledger.stat()
    before = sha256(ledger)
    if before != source_sha256:
        raise IngestionError('Approved SQLite SHA-256 mismatch')
    binding = json.loads(binding_path.read_text())
    identity = json.loads(anchor.read_text())
    if binding['inode'] != original.st_ino:
        raise IngestionError('Ledger inode mismatch; device-only exception is not applicable')
    if binding['device'] != original.st_dev and not approved_device_mismatch:
        raise IngestionError('Device ID mismatch; explicit approved read-only exception required')
    with closing(sqlite3.connect(ledger.resolve().as_uri()+'?mode=ro&immutable=1', uri=True)) as db:
        if db.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
            raise IngestionError('SQLite integrity check failed')
        if db.execute('SELECT token FROM identity').fetchall() != [(identity['identity'],)]:
            raise IngestionError('Coordinator identity mismatch')
        cursor = db.execute('SELECT month,version,digest,status,manifest,query_id FROM publications ORDER BY month,version')
        records = validate_records([dict(zip([c[0] for c in cursor.description], row)) for row in cursor.fetchall()])
    stable_stat = lambda value: (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)
    if (stable_stat(ledger.stat()) != stable_stat(original) or sha256(ledger) != before
            or json.loads(binding_path.read_text()) != binding or json.loads(anchor.read_text()) != identity):
        raise IngestionError('SQLite state changed during immutable export')
    return dict(format=1, sqlite_sha256=before, records=records)


def read_export(path, approved_sha256):
    content = Path(path).read_bytes()
    if hashlib.sha256(content).hexdigest() != approved_sha256:
        raise IngestionError('Approved history export SHA-256 mismatch')
    payload = json.loads(content)
    if set(payload) != {'format', 'sqlite_sha256', 'records'} or payload['format'] != 1:
        raise IngestionError('Invalid one-time history export')
    return validate_records(payload['records'])


def verify_external(records, s3, ch):
    """Source verification for every manifest; full Raw readback for latest complete versions."""
    publisher.compatible(ch)
    active_queries(ch)
    latest = {row['month']: row for row in records}
    for row in records:
        dataset = json.loads(row['manifest'])
        with publisher.verified_sources(dataset, s3) as sources:
            if row == latest[row['month']] and row['status'] == 'complete':
                publisher.validate(ch, publisher.RAW, sources, dataset, 65536)
    active_queries(ch)


def pg_records(state):
    return [dict(month=r[0].isoformat(), version=r[1], digest=r[2], status=r[3],
                 manifest=json.dumps(r[4], sort_keys=True), query_id=r[5]) for r in state['publications']]


def equivalent(left, right):
    def normalized(records):
        return [dict(row, manifest=json.loads(row['manifest'])) for row in records]
    return normalized(left) == normalized(right)


def import_records(coordinator, records):
    """Caller holds advisory lock. Atomic, empty-target-only, exact replay detection."""
    records = validate_records(records)
    state = coordinator.inspect()
    if state['operations']:
        raise IngestionError('Target has operation history; not a fresh migration target')
    if state['publications']:
        if equivalent(records, pg_records(state)):
            return 'already-imported'
        raise IngestionError('Nonempty/different target; no merge, overwrite or automatic cleanup permitted')
    with coordinator._transaction() as db:
        for row in records:
            db.execute("INSERT INTO publications VALUES (%s,%s,%s,'intent',%s,%s)",
                       (row['month'], row['version'], row['digest'], Jsonb(json.loads(row['manifest'])), row['query_id']))
            if row['status'] == 'complete':
                db.execute("UPDATE publications SET status='complete' WHERE month=%s AND version=%s",
                           (row['month'], row['version']))
        actual = db.execute('SELECT month,version,digest,status,manifest,query_id FROM publications ORDER BY month,version').fetchall()
        if not equivalent(records, pg_records({'publications': actual})):
            raise IngestionError('Imported history differs; rolling back')
    return 'imported'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    export = sub.add_parser('export')
    export.add_argument('--source-sha256', required=True)
    export.add_argument('--approved-device-id-mismatch', action='store_true')
    export.add_argument('--output', required=True)
    for name in ('verify', 'apply'):
        command = sub.add_parser(name)
        command.add_argument('--export', dest='export_path', required=True)
        command.add_argument('--approve-export-sha256', required=True)
    args = parser.parse_args(argv)
    # Migration guard is installed manually AFTER writer-stop/backup approval.
    if not (publication_state.STATE/'migration.intent').is_file() or (publication_state.STATE/'postgres.active').exists():
        raise IngestionError('Stopped writers and migration.intent required; active PostgreSQL cutover is forbidden')
    with exclusive_attempt(publication_state.LOCK):
        if args.command == 'export':
            payload = export_history(state=publication_state.STATE, lock=publication_state.LOCK,
                source_sha256=args.source_sha256, approved_device_mismatch=args.approved_device_id_mismatch)
            os.umask(0o077)
            output = Path(args.output)
            publication_state.durable_file(output, json.dumps(payload, sort_keys=True, indent=2)+'\n')
            print('Read-only history exported; review file SHA-256 before separately approving import.')
            return
        records = read_export(args.export_path, args.approve_export_sha256)
        dsn = os.environ['PUBLICATION_MIGRATION_DSN']
        if conninfo_to_dict(dsn).get('dbname') != 'mobility_publication':
            raise IngestionError('Migration target must explicitly be mobility_publication')
        coordinator = Coordinator(dsn)
        ch = ClickHouse()
        try:
            s3 = boto3.client('s3', endpoint_url=os.getenv('MINIO_ENDPOINT_URL', 'http://127.0.0.1:9000'),
                              aws_access_key_id=os.environ['MINIO_USER'], aws_secret_access_key=os.environ['MINIO_PASSWORD'])
            if args.command == 'verify':
                verify_external(records, s3, ch)
                state = coordinator.inspect()
                if state['operations'] or not equivalent(records, pg_records(state)):
                    raise IngestionError('PostgreSQL history verification failed')
                print('PostgreSQL history and current Raw/Bronze verified; no processing enabled.')
            else:
                with coordinator.locked():
                    # Long ClickHouse/MinIO checks hold a session lock, never a transaction.
                    verify_external(records, s3, ch)
                    result = import_records(coordinator, records)
                print(result + '; inspect/verify before cutover. No historical operations/timestamps created.')
        finally:
            ch.session.close()


if __name__ == '__main__':
    try:
        main()
    except (Exception, KeyboardInterrupt) as exc:
        # Library errors can contain connection strings; never print exception details.
        print('Migration stopped: ' + publisher.diagnostic(exc))
        raise SystemExit(1)
