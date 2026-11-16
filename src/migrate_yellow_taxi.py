"""Operator-only offline-reviewed migration. Never invoked by ingestion/publication."""
import argparse
import json
import logging
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from dotenv import load_dotenv
import pyarrow as pa
from src.ingest_yellow_taxi import ROOT, ClickHouse, IngestionError, exclusive_attempt, SOURCE_COLUMNS, TECHNICAL, compare_batch
from src.publish_yellow_taxi import load_dataset, COLUMNS, COLUMN_TYPES
from src import publication_state

TABLES = ('mobility.yellow_taxi_raw', 'mobility.yellow_taxi_raw_staging')
LOG = logging.getLogger(__name__)
PROGRESS_SECONDS = 30
COLS = ','.join(f'`{c}`' for c in SOURCE_COLUMNS + TECHNICAL)


def selections(datasets):
    seen = {}
    for d in datasets:
        for f in d['files']:
            for start,end in f['ranges']:
                for a,b in seen.setdefault(f['sha256'], []):
                    if start < b and a < end:
                        raise IngestionError('Migration mappings overlap')
                seen[f['sha256']].append((start,end))
                yield d['source_month'], f['sha256'], start, end


def predicate(source,start,end):
    return f"source_file_id='{source}' AND source_row_number >= {start} AND source_row_number < {end}"


def count(ch,table,where='1'):
    return int(ch.execute(f'SELECT count() FROM {table} WHERE {where} FORMAT TSV').strip())


def verify(ch, datasets, suffix='_v2'):
    mapping=list(selections(datasets))
    for old in TABLES:
        new=old+suffix
        covered=0
        source_rows, destination_rows = count(ch,old), count(ch,new)
        LOG.info('Validation started: source=%s rows=%d destination=%s rows=%d',
                 old, source_rows, new, destination_rows)
        last_progress=time.monotonic()
        for month,source,start,end in mapping:
            for lo in range(start,end,65536):
                hi=min(lo+65536,end)
                pred=predicate(source,lo,hi)
                before=pa.ipc.open_stream(ch.execute(f'SELECT {COLS} FROM {old} WHERE {pred} ORDER BY source_row_number FORMAT ArrowStream')).read_all()
                after=pa.ipc.open_stream(ch.execute(f"SELECT {COLS} FROM {new} WHERE {pred} AND source_month=toDate('{month}') ORDER BY source_row_number FORMAT ArrowStream")).read_all()
                if before.num_rows:
                    compare_batch(before.combine_chunks().to_batches()[0], after)
                elif after.num_rows:
                    raise IngestionError('Unexpected migration rows')
                covered += before.num_rows
                now=time.monotonic()
                if now-last_progress >= PROGRESS_SECONDS:
                    LOG.info('Validation progress: %s -> %s checked_rows=%d source_rows=%d',
                             old, new, covered, source_rows)
                    last_progress=now
        if covered != count(ch,old) or covered != count(ch,new):
            raise IngestionError('Migration contains missing, unexpected, or unmapped rows')
        unique=int(ch.execute(f'SELECT uniqExact(trip_row_id) FROM {new} FORMAT TSV').strip())
        if unique != covered:
            raise IngestionError('Migration identifiers are not unique')
        LOG.info('Validation completed: %s -> %s checked_rows=%d unique_ids=%d',
                 old, new, covered, unique)


def preflight(ch, action):
    """Accept only complete known generations, never infer a partial rename."""
    names = [t.split('.')[1] + suffix for t in TABLES for suffix in ('', '_v2', '_legacy')]
    rows = json.loads(ch.execute(
        "SELECT name, engine, partition_key, sorting_key FROM system.tables "
        "WHERE database='mobility' AND name IN (" +
        ','.join("'" + n + "'" for n in names) + ") FORMAT JSON"))['data']
    actual = {r['name']: r for r in rows}
    suffixes = ('',) if action == 'create' else (('', '_legacy') if action == 'rollback' else ('', '_v2'))
    expected = {t.split('.')[1] + suffix for t in TABLES for suffix in suffixes}
    if set(actual) != expected or len(rows) != len(expected):
        raise IngestionError('Unexpected migration table names / partial cutover; reconcile under downtime')
    schemas = {}
    for name, row in actual.items():
        v2 = (not name.endswith('_legacy')) if action == 'rollback' else name.endswith('_v2')
        partition = 'toYYYYMM(source_month)' if v2 else ''
        if (row['engine'], row['partition_key'], row['sorting_key']) != (
                'MergeTree', partition, 'source_file_id, source_row_number'):
            raise IngestionError('Unexpected migration table engine or keys')
        schema = json.loads(ch.execute(f'DESCRIBE TABLE mobility.{name} FORMAT JSON'))['data']
        fields = list(zip(COLUMNS, COLUMN_TYPES))
        if not v2:
            fields = fields[:-1]
        if [(r['name'], r['type']) for r in schema] != fields:
            raise IngestionError('Unexpected migration schema')
        schemas.setdefault(v2, []).append(schema)
    if any(len(group) == 2 and group[0] != group[1] for group in schemas.values()):
        raise IngestionError('Migration generation defaults differ')


def _perform(ch, datasets, action):
    mapping=list(selections(datasets))
    with exclusive_attempt(publication_state.LOCK):
        publication_state.assert_no_pending()
        if int(ch.execute("SELECT count() FROM system.processes WHERE startsWith(query_id,'mobility-yellow-staging-') AND query_id != currentQueryID() FORMAT TSV").strip()):
            raise IngestionError('Active coordinator queries; migration refused')
        LOG.info('Preflight started: action=%s', action)
        preflight(ch, action)
        LOG.info('Preflight completed: action=%s', action)
        before_suffixes = ('',) if action == 'create' else (('', '_legacy') if action == 'rollback' else ('', '_v2'))
        row_counts(ch, 'before', before_suffixes)
        if action == 'create':
            sql=(ROOT/'sql/clickhouse/002_create_partitioned_tables.sql').read_text()
            for statement in sql.split(';'):
                if statement.strip():
                    LOG.info('Creating partitioned migration table')
                    ch.execute(statement)
        elif action == 'copy':
            # Fail closed on partial previous execution. Never append a second copy.
            if any(count(ch,t+'_v2') for t in TABLES):
                raise IngestionError('v2 tables must be empty; reconcile partial copy manually')
            for table in TABLES:
                LOG.info('Copy started: %s -> %s_v2', table, table)
                queries=[f"SELECT {COLS},toDate('{month}') AS source_month FROM {table} WHERE {predicate(source,start,end)}" for month,source,start,end in mapping]
                ch.execute(f'INSERT INTO {table}_v2 ({COLS},source_month) '+ ' UNION ALL '.join(queries))
                LOG.info('Copy completed: source=%s rows=%d destination=%s_v2 rows=%d',
                         table, count(ch,table), table, count(ch,table+'_v2'))
            verify(ch,datasets)
        elif action == 'verify':
            verify(ch,datasets)
        elif action == 'cutover':
            verify(ch,datasets)
            publication_state.STATE.mkdir(parents=True, exist_ok=True)
            publication_state.durable_file(publication_state.STATE / 'migration.intent',
                                           json.dumps({'action': action, 'datasets': datasets}, sort_keys=True))
            LOG.info('Rename started: action=%s; multi-table rename is nontransactional', action)
            ch.execute('RENAME TABLE '+', '.join(f'{t} TO {t}_legacy, {t}_v2 TO {t}' for t in TABLES))
            preflight(ch, 'rollback')
            (publication_state.STATE / 'migration.intent').unlink()
        elif action == 'rollback':
            # Retain both generations. Requires writers stopped and explicit approval.
            publication_state.STATE.mkdir(parents=True, exist_ok=True)
            publication_state.durable_file(publication_state.STATE / 'migration.intent',
                                           json.dumps({'action': action, 'datasets': datasets}, sort_keys=True))
            LOG.info('Rename started: action=%s; multi-table rename is nontransactional', action)
            ch.execute('RENAME TABLE '+', '.join(f'{t} TO {t}_v2, {t}_legacy TO {t}' for t in TABLES))

        after_suffixes = ('', '_legacy') if action == 'cutover' else ('', '_v2')
        row_counts(ch, 'after', after_suffixes)
        if action == 'rollback':
            LOG.info('Rollback rename completed; migration intent retained; operator reconciliation required')


def row_counts(ch, phase, suffixes):
    for table in TABLES:
        LOG.info('Row counts %s: %s', phase, ' '.join(
            f'{table+suffix}={count(ch,table+suffix)}' for suffix in suffixes))


def diagnostic(exc):
    # IngestionError messages are controlled, credential-free application diagnostics.
    # Never print arbitrary library exceptions, request URLs, SQL payloads or tracebacks.
    if isinstance(exc, IngestionError):
        return str(exc)
    if isinstance(exc, KeyboardInterrupt):
        return 'Interrupted; inspect migration intent and server queries before resuming'
    return f'{type(exc).__name__}; inspect coordinator state and server query logs'


def perform(ch, datasets, action):
    started=time.monotonic()
    timestamp=lambda: datetime.now(timezone.utc).isoformat(timespec='seconds')
    suffixes = ('', '_v2', '_legacy') if action in ('cutover', 'rollback') else ('', '_v2')
    tables=', '.join(t+suffix for t in TABLES for suffix in suffixes)
    LOG.info('Migration started: action=%s start=%s affected_tables=%s', action, timestamp(), tables)
    stop=threading.Event()
    def heartbeat():
        while not stop.wait(PROGRESS_SECONDS):
            LOG.info('Migration running: action=%s elapsed=%.1fs; waiting for current operation',
                     action, time.monotonic()-started)
    thread=threading.Thread(target=heartbeat, daemon=True)
    thread.start()
    try:
        _perform(ch, datasets, action)
    except (Exception, KeyboardInterrupt) as exc:
        LOG.error('Migration FAILED: action=%s end=%s elapsed=%.1fs reason=%s',
                  action, timestamp(), time.monotonic()-started, diagnostic(exc))
        raise
    else:
        LOG.info('Migration SUCCESS: action=%s end=%s elapsed=%.1fs',
                 action, timestamp(), time.monotonic()-started)
    finally:
        stop.set()
        thread.join()



def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=['create','copy','verify','cutover','rollback'])
    p.add_argument('manifests',nargs='+',type=Path)
    p.add_argument('--approve-live-migration',action='store_true')
    args=p.parse_args()
    if not args.approve_live_migration:
        p.error('--approve-live-migration is required; stop all writers first')
    logging.basicConfig(level=logging.INFO, format='%(asctime)sZ %(levelname)s %(message)s')
    logging.Formatter.converter=time.gmtime
    try:
        load_dotenv(ROOT/'.env')
        datasets=[load_dataset(f) for f in args.manifests]
        ch=ClickHouse()
    except Exception as exc:
        LOG.error('Migration FAILED: action=%s setup: %s', args.action, diagnostic(exc))
        return 1
    try:
        perform(ch,datasets,args.action)
    except KeyboardInterrupt:
        return 130
    except Exception:
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
