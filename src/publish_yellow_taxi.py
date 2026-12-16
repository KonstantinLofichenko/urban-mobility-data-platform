"""Single-host dataset staging and recoverable month publication; no implicit live actions."""
import argparse
from contextlib import contextmanager
from datetime import date
import hashlib
import json
import logging
import time
from pathlib import Path
import tempfile
import re
import uuid

from src import publication_state

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingest_yellow_taxi import (
    ROOT, SOURCE_COLUMNS, TECHNICAL, STAGING, ClickHouse, IngestionError,
    exclusive_attempt, read_manifest, download_verified, verify_parquet,
    enriched_batches, compare_batch,
)

LOG = logging.getLogger(__name__)

RAW = 'mobility.yellow_taxi_raw'
COLUMNS = SOURCE_COLUMNS + TECHNICAL + ('source_month',)
COLUMN_TYPES = (
    'Int32', "DateTime64(6, 'UTC')", "DateTime64(6, 'UTC')", 'Nullable(Int64)',
    'Float64', 'Nullable(Int64)', 'LowCardinality(Nullable(String))', 'Int32',
    'Int32', 'Int64', 'Float64', 'Float64', 'Float64', 'Float64', 'Float64',
    'Float64', 'Float64', 'Nullable(Float64)', 'Nullable(Float64)',
    'String', 'UInt64', 'String', 'Date',
)



def validate_dataset(d):
    """Validate schema shape plus relational range/count constraints without asserts."""
    def require(condition):
        if not condition:
            raise ValueError('manifest constraint')
    try:
        require(isinstance(d, dict) and set(d) == {'schema_version', 'dataset_id', 'version', 'source_month', 'expected_rows', 'files'})
        require(type(d['schema_version']) is int and d['schema_version'] == 1)
        require(d['dataset_id'] == 'nyc_tlc.yellow')
        require(type(d['version']) is int and 0 < d['version'] <= 2**63 - 1)
        require(isinstance(d['source_month'], str) and re.fullmatch(r'\d{4}-\d{2}-01', d['source_month']))
        month = date.fromisoformat(d['source_month'])
        require(date(1970, 1, 1) <= month <= date(2149, 6, 1))
        require(isinstance(d['files'], list) and bool(d['files']))
        seen, locations, total = set(), set(), 0
        for f in d['files']:
            require(isinstance(f, dict) and set(f) == {'sha256', 'row_count', 'ranges', 'bucket', 'object_key', 'manifest_key'})
            require(isinstance(f['sha256'], str) and re.fullmatch('[0-9a-f]{64}', f['sha256']))
            require(f['sha256'] not in seen)
            seen.add(f['sha256'])
            require(type(f['row_count']) is int and 0 < f['row_count'] < 2**64)
            require(isinstance(f['ranges'], list) and bool(f['ranges']))
            previous = 0
            for r in f['ranges']:
                require(isinstance(r, list) and len(r) == 2)
                start, end = r
                require(type(start) is int and type(end) is int and previous <= start < end <= f['row_count'])
                previous = end
                total += end - start
            for k in ('bucket', 'object_key', 'manifest_key'):
                require(isinstance(f[k], str) and bool(f[k]) and not any(ord(c) < 32 for c in f[k]))
            require(f['object_key'] != f['manifest_key'])
            location = (f['bucket'], f['object_key'])
            require(location not in locations)
            locations.add(location)
        require(type(d['expected_rows']) is int and d['expected_rows'] == total)
    except (KeyError, ValueError, TypeError, OverflowError):
        raise IngestionError('Invalid dataset manifest; explicit ranges and matching expected_rows required') from None
    return d


def load_dataset(path):
    try:
        return validate_dataset(json.loads(Path(path).read_text()))
    except (ValueError, OSError) as exc:
        raise IngestionError('Cannot read dataset manifest') from exc


def identity(d):
    return hashlib.sha256(json.dumps(d, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def batches(parquet, f, month, size):
    for b in enriched_batches(parquet, f['sha256'], size):
        offset = b['source_row_number'][0].as_py()
        for start, end in f['ranges']:
            lo, hi = max(start, offset), min(end, offset + b.num_rows)
            if lo < hi:
                part = b.slice(lo - offset, hi - lo)
                yield part.append_column('source_month', pa.array([date.fromisoformat(month)] * part.num_rows, type=pa.date32()))


def read_batch(ch, table, b, month):
    source = b['source_file_id'][0].as_py()
    start, end = b['source_row_number'][0].as_py(), b['source_row_number'][-1].as_py() + 1
    cols = ','.join(f'`{c}`' for c in COLUMNS)
    data = ch.execute(f"SELECT {cols} FROM {table} WHERE source_month = toDate('{month}') AND source_file_id = '{source}' AND source_row_number >= {start} AND source_row_number < {end} ORDER BY source_row_number FORMAT ArrowStream")
    return pa.ipc.open_stream(data).read_all()


def validate(ch, table, sources, d, size, *, staging=STAGING):
    LOG.info('Data validation started: table=%s month=%s expected_rows=%d',
             table, d['source_month'], d['expected_rows'])
    expected = sum(end-start for f in d['files'] for start,end in f['ranges'])
    month = d['source_month']
    partition = int(month[:4] + month[5:7])
    scope = '' if table == staging else f" WHERE toYYYYMM(source_month) = {partition}"
    result = json.loads(ch.execute(f'SELECT count() AS n, uniqExact(trip_row_id) AS u FROM {table}{scope} FORMAT JSONEachRow'))
    if int(result['n']) != expected or int(result['u']) != expected:
        raise IngestionError('Incomplete dataset or duplicate identifiers')
    for f, parquet in sources:
        for b in batches(parquet, f, month, size):
            compare_batch(b, read_batch(ch, table, b, month))
    LOG.info('Data validation successful: table=%s month=%s rows=%d', table, month, expected)


def compatible(ch, database='mobility'):
    if not re.fullmatch('[A-Za-z_][A-Za-z0-9_]*', database):
        raise IngestionError('Invalid Raw database')
    rows = json.loads(ch.execute(f"SELECT name, engine, partition_key, sorting_key FROM system.tables WHERE database='{database}' AND name IN ('yellow_taxi_raw','yellow_taxi_raw_staging') FORMAT JSON"))['data']
    if len(rows) != 2 or any(r['engine'] != 'MergeTree' or r['partition_key'] != 'toYYYYMM(source_month)' or r['sorting_key'] != 'source_file_id, source_row_number' for r in rows):
        raise IngestionError('Controlled partition migration required')
    schemas = [json.loads(ch.execute(f'DESCRIBE TABLE {t} FORMAT JSON'))['data'] for t in (f'{database}.yellow_taxi_raw', f'{database}.yellow_taxi_raw_staging')]
    expected = list(zip(COLUMNS, COLUMN_TYPES))
    if any([(f['name'], f['type']) for f in schema] != expected for schema in schemas):
        raise IngestionError('Raw/staging schema differs from required v2 types')
    if schemas[0] != schemas[1]:
        raise IngestionError('Raw and staging schema defaults differ')


@contextmanager
def verified_sources(d, s3):
    """Shared source/manifest/checksum/schema validation; files live until exit."""
    with tempfile.TemporaryDirectory() as tmp:
        sources = []
        try:
            LOG.info('Source manifest and Parquet verification started: files=%d', len(d['files']))
            for i,f in enumerate(d['files']):
                m = read_manifest(s3, f['bucket'], f['manifest_key'], f['object_key'])
                if m['sha256'] != f['sha256'] or m['row_count'] != f['row_count']:
                    raise IngestionError('Dataset and file manifest disagree')
                path = Path(tmp)/str(i)
                download_verified(s3, f['bucket'], f['object_key'], m, path)
                p = pq.ParquetFile(path)
                sources.append((f,p))
                verify_parquet(p,m)
                for field in p.schema_arrow:
                    if pa.types.is_timestamp(field.type) and (field.type.unit != 'us' or field.type.tz):
                        raise IngestionError('Incompatible source timestamp schema')
                LOG.info('Source manifest, checksum and Parquet verified: file=%d/%d',
                         i+1, len(d['files']))
            LOG.info('Source manifest and Parquet verification successful')
            yield sources
        finally:
            for _, parquet in sources:
                parquet.close()


def _run(d, s3, ch, state, stage=False, approve=None, size=65536):
    with exclusive_attempt(publication_state.LOCK):
        return run_locked(d, s3, ch, state, stage, approve, size)


def run_locked(d, s3, ch, state, stage=False, approve=None, size=65536):
    """Internal coordinator API: caller MUST hold publication_state.LOCK throughout."""
    validate_dataset(d)
    LOG.info('Dataset: dataset_id=%s source_month=%s version=%d canonical_manifest_digest=%s',
             d['dataset_id'], d['source_month'], d['version'], identity(d))
    if not 1 <= size <= 1_048_576:
        raise IngestionError('Invalid batch size')
    state = Path(state).resolve()
    if state != publication_state.STATE.resolve():
        raise IngestionError('All coordinators must use the canonical publication state directory')
    state.mkdir(parents=True, exist_ok=True)
    LOG.info('Publication ledger and identity validation started')
    publication_state.migration_guard()
    with publication_state.connect() as db:
        LOG.info('Publication ledger and identity validation successful')
        pending = db.execute("SELECT month,version,digest FROM publications WHERE status='intent'").fetchall()
        key = (d['source_month'], d['version'], identity(d))
        if pending:
            LOG.warning('Pending publication intent detected; only matching-manifest recovery is permitted')
        if pending and (pending != [key] or stage):
            raise IngestionError('Unresolved intent; reconcile original manifest before changing staging; query_ids=' + str(db.execute("SELECT query_id FROM publications WHERE status='intent'").fetchall()))
        latest = db.execute('SELECT version,digest,status FROM publications WHERE month=? ORDER BY version DESC LIMIT 1', (key[0],)).fetchone()
        if latest:
            LOG.info('Existing publication detected: version=%d digest=%s status=%s',
                     latest[0], latest[1], latest[2])
        else:
            LOG.info('No existing publication detected for source month')
        if latest and (latest[0] > key[1] or (latest[0] == key[1] and latest[1] != key[2])):
            raise IngestionError('Stale version or changed manifest for existing version')
        compatible(ch)
        active = ch.execute("SELECT count() FROM system.processes WHERE startsWith(query_id,'mobility-yellow-staging-') AND query_id != currentQueryID() FORMAT TSV")
        if int(active.strip()):
            raise IngestionError('Previous query still active; operator reconciliation required')
        with verified_sources(d, s3) as sources:
            if stage:
                LOG.warning('Explicit staging reset requested; rebuilding staging')
                ch.execute(f'TRUNCATE TABLE {STAGING}')
                for f,p in sources:
                    for b in batches(p,f,key[0],size):
                        ch.insert(b)
                validate(ch,STAGING,sources,d,size)
                LOG.info('Staging rebuild and validation completed')
                return
            if approve != key[2]:
                raise IngestionError('Publication requires explicit approved manifest SHA-256')
            if latest and latest[0] == key[1]:
                LOG.info('Validating raw for existing version; no partition replacement will be attempted')
                try:
                    validate(ch,RAW,sources,d,size)
                except IngestionError:
                    raise IngestionError('Existing intent/completion does not match raw; operator intervention required; query_id=' + str(db.execute('SELECT query_id FROM publications WHERE month=? AND version=?', key[:2]).fetchone()[0])) from None
                db.execute("UPDATE publications SET status='complete' WHERE month=? AND version=?", key[:2])
                db.commit()
                if latest[2] == 'complete':
                    LOG.info('Already published — validation successful; no partition replacement performed.')
                else:
                    LOG.info('Pending publication recovered — raw validation successful; no partition replacement performed.')
                return
            validate(ch,STAGING,sources,d,size)
            query_id = f'mobility-yellow-staging-{uuid.uuid4()}'
            LOG.info('Publication intent creation started: query_id=%s', query_id)
            db.execute("INSERT INTO publications (month,version,digest,status,manifest,query_id) VALUES (?,?,?,'intent',?,?)", (*key, json.dumps(d, sort_keys=True), query_id))
            db.commit()
            LOG.info('Publication intent durably committed: query_id=%s', query_id)
            partition = int(key[0][:4]+key[0][5:7])
            LOG.info('ClickHouse REPLACE PARTITION started: partition=%d query_id=%s', partition, query_id)
            ch.execute(f'ALTER TABLE {RAW} REPLACE PARTITION {partition} FROM {STAGING}', query_id=query_id)
            LOG.info('ClickHouse REPLACE PARTITION acknowledged: query_id=%s', query_id)
            validate(ch,RAW,sources,d,size)
            db.execute("UPDATE publications SET status='complete' WHERE month=? AND version=?", key[:2])
            db.commit()
            LOG.info('Publication completion durably recorded: version=%d query_id=%s', key[1], query_id)


def diagnostic(exc):
    # Application errors are controlled messages. Library errors can contain URLs,
    # credentials or environment values, so log only their class.
    if isinstance(exc, IngestionError):
        return str(exc)
    if isinstance(exc, KeyboardInterrupt):
        return 'Interrupted; reconcile ledger intent and server query outcome before resuming'
    return f'{type(exc).__name__}; inspect coordinator state and server query logs'


def run(d, s3, ch, state, stage=False, approve=None, size=65536):
    started=time.monotonic()
    operation='Staging' if stage else 'Publication'
    LOG.info('%s started', operation)
    try:
        result=_run(d,s3,ch,state,stage,approve,size)
    except (Exception, KeyboardInterrupt) as exc:
        LOG.error('%s FAILED: elapsed=%.2fs reason=%s',
                  operation, time.monotonic()-started, diagnostic(exc))
        raise
    LOG.info('%s SUCCESS: elapsed=%.2fs', operation, time.monotonic()-started)
    return result


def main():
    import boto3
    import os
    from dotenv import load_dotenv
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest')
    parser.add_argument('--state-dir', default=str(publication_state.STATE))
    parser.add_argument('--reset-staging', action='store_true')
    parser.add_argument('--approve-manifest-sha256')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)sZ %(levelname)s %(message)s')
    logging.Formatter.converter=time.gmtime
    started=time.monotonic()
    try:
        load_dotenv(ROOT / '.env')
        s3 = boto3.client('s3', endpoint_url=os.getenv('MINIO_ENDPOINT_URL','http://127.0.0.1:9000'), aws_access_key_id=os.environ['MINIO_USER'], aws_secret_access_key=os.environ['MINIO_PASSWORD'])
        d=load_dataset(args.manifest)
        ch=ClickHouse()
    except (Exception, KeyboardInterrupt) as exc:
        LOG.error('Publication setup FAILED: elapsed=%.2fs reason=%s',
                  time.monotonic()-started, diagnostic(exc))
        return 130 if isinstance(exc, KeyboardInterrupt) else 1
    try:
        run(d,s3,ch,args.state_dir,args.reset_staging,args.approve_manifest_sha256)
    except KeyboardInterrupt:
        return 130
    except Exception:
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
