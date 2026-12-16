"""Guarded monthly Silver execution using the existing Raw ledger and shared lock."""
import argparse
from contextlib import closing
import json
import logging
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import time

from dotenv import load_dotenv
from src import publication_state
from src.ingest_yellow_taxi import ROOT, ClickHouse, IngestionError, exclusive_attempt
from src.publish_yellow_taxi import validate_dataset, identity, diagnostic

LOG = logging.getLogger(__name__)
MARKER = 'M14_SILVER_PREFLIGHT'
MODEL = 'fct_yellow_taxi_trips'
PROFILE_DIR = ROOT / 'dbt'


def validate_month(month):
    if (not isinstance(month, str)
            or not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])-01', month)
            or not '1970-01-01' <= month <= '2149-06-01'):
        raise IngestionError('processing_month must be YYYY-MM-01 within ClickHouse Date bounds')
    return month


def quote(name):
    if not isinstance(name, str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name):
        raise IngestionError('Unsupported database/column identifier in preflight')
    return '`' + name + '`'


def resolve_profile():
    """Use the installed dbt renderer, not a second credentials/config implementation."""
    from dbt.config.profile import Profile, read_profile
    from dbt.config.renderer import ProfileRenderer
    from dbt_common.context import set_invocation_context
    set_invocation_context(dict(os.environ))
    try:
        _, config = Profile.render_profile(
            raw_profile=read_profile(str(PROFILE_DIR))['urban_mobility'],
            profile_name='urban_mobility', target_override='dev', renderer=ProfileRenderer())
        if (config.get('type') != 'clickhouse' or config.get('driver', 'http') != 'http'
                or config.get('cluster') or config.get('cluster_mode')
                or config.get('custom_settings') or config.get('role')):
            raise ValueError('unsupported connection features')
        schema = config['schema']
        quote(schema)
        if schema != 'mobility_dbt' and schema != 'mobility_dbt_m14_shadow':
            raise ValueError('unsupported destination')
        if any(not isinstance(config.get(key), str) or not config[key] for key in ('user', 'password')):
            raise ValueError('missing HTTP credentials')
        if config['user'] == 'mobility_mcp_reader':
            raise ValueError('metadata credentials cannot run transformations')
        host, port = config['host'], int(config.get('port', 8123))
        if not isinstance(host, str) or any(c in host for c in '/@?#') or not 1 <= port <= 65535:
            raise ValueError('invalid endpoint')
        secure, verify = config.get('secure', False), config.get('verify', True)
        if type(secure) is not bool or type(verify) is not bool:
            raise ValueError('invalid TLS settings')
        if ':' in host and not host.startswith('['):
            host = '[' + host + ']'
        client = ClickHouse(url=f"{'https' if secure else 'http'}://{host}:{port}/",
                            username=config['user'], password=config['password'], verify=verify)
        return schema, client
    except Exception:
        raise IngestionError('Cannot resolve supported existing dbt dev HTTP profile; check configuration/credentials') from None


def published_month(month):
    """Caller holds the existing lock; never create, repair or update publication state."""
    publication_state.migration_guard()
    with closing(publication_state.connect(readonly=True)) as db:
        if db.execute("SELECT 1 FROM publications WHERE status='intent' LIMIT 1").fetchone():
            raise IngestionError('Unresolved Raw publication intent; reconcile before running Silver')
        row = db.execute('SELECT version,digest,status,manifest FROM publications WHERE month=? '
                         'ORDER BY version DESC LIMIT 1', (month,)).fetchone()
    if row is None or row[2] != 'complete':
        raise IngestionError('Requested month has no successfully completed Raw publication')
    try:
        dataset = validate_dataset(json.loads(row[3]))
        if (dataset['source_month'] != month or dataset['version'] != row[0]
                or identity(dataset) != row[1]):
            raise ValueError('ledger identity differs')
    except (ValueError, TypeError, IngestionError):
        raise IngestionError('Raw publication manifest/digest is inconsistent; reconcile ledger') from None
    return dataset, row[1]


def rows(ch, sql):
    return json.loads(ch.execute(sql + ' FORMAT JSON'))['data']


def schema_columns(ch, schema, table):
    # schema/table have been validated before these literals are interpolated.
    quote(schema); quote(table)
    return rows(ch, "SELECT name,type,position,default_kind,default_expression FROM system.columns "
                f"WHERE database='{schema}' AND table='{table}' ORDER BY position")


def compatible_silver(ch, schema):
    source = schema_columns(ch, schema, 'int_yellow_taxi_quality')
    if not source:
        raise IngestionError('Silver upstream view is missing')
    target = schema_columns(ch, schema, MODEL)
    if target:
        if source != target:
            raise IngestionError('Silver schema drift: ordered names/types/defaults differ from upstream')
        info = rows(ch, "SELECT engine,partition_key,sorting_key FROM system.tables "
                    f"WHERE database='{schema}' AND name='{MODEL}'")[0]
        compact = lambda value: ''.join(value.split()).strip('()')
        if (info['engine'] != 'MergeTree'
                or compact(info['partition_key']) != compact('toYYYYMM(source_month)')
                or compact(info['sorting_key']) != compact('source_month,trip_row_id')):
            raise IngestionError('Silver engine or partition/sorting key is incompatible')
    return source, bool(target)


def scoped_stats(ch, relation, month, *, raw_partition=False):
    scope = (f'toYYYYMM(source_month) = {month[:4] + month[5:7]}' if raw_partition
             else f"source_month = toDate('{month}')")
    result = rows(ch, 'SELECT count() AS n,uniqExact(trip_row_id) AS u,'
                  f"countIf(source_month != toDate('{month}')) AS wrong_month "
                  f'FROM {relation} WHERE {scope}')[0]
    return tuple(int(result[k]) for k in ('n', 'u', 'wrong_month'))


def fingerprint(ch, relation, columns, predicate):
    fields = ','.join(quote(c['name']) for c in columns)
    return rows(ch, f'SELECT source_month,count() AS n,sum(cityHash64(tuple({fields}))) AS s,'
                f'groupBitXor(cityHash64(tuple({fields}))) AS x FROM {relation} '
                f'WHERE {predicate} GROUP BY source_month ORDER BY source_month')


def verify_silver_values(client, schema, month, expected):
    """Read-only full-row verification, shared by postflight and Airflow acceptance."""
    validate_month(month); quote(schema)
    silver = f'{quote(schema)}.`{MODEL}`'
    upstream = f'{quote(schema)}.`int_yellow_taxi_quality`'
    if scoped_stats(client, silver, month) != (expected, expected, 0):
        raise IngestionError('Silver month count/identifier validation failed')
    for left, right in ((silver, upstream), (upstream, silver)):
        diff = rows(client, 'SELECT count() AS differences FROM ('
                    f"SELECT * FROM {left} WHERE source_month=toDate('{month}') "
                    'EXCEPT ALL '
                    f"SELECT * FROM {right} WHERE source_month=toDate('{month}'))")[0]
        if int(diff['differences']) != 0:
            raise IngestionError('Silver full-row values differ from upstream; run is not accepted')


def stop_child(process):
    """Keep the parent's lock held even if Ctrl-C is pressed again during cleanup."""
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + 10
    while True:
        try:
            process.wait(timeout=max(0, deadline - time.monotonic()))
            return
        except KeyboardInterrupt:
            continue
        except subprocess.TimeoutExpired:
            break
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    while True:
        try:
            process.wait()
            return
        except KeyboardInterrupt:
            continue


def execute_dbt(command, env):
    """The parent alone holds the lock. Confirm child termination before releasing it."""
    with subprocess.Popen(command, cwd=ROOT, env=env, close_fds=True,
                          start_new_session=True) as process:
        try:
            return process.wait()
        except BaseException:
            stop_child(process)
            raise


def run_validated(month, client, schema, executor, read_publication, *,
                  dry_run=False, raw_database='mobility', before_execute=None,
                  isolated_command=None):
    """Shared preflight, execution and complete postflight; no coordinator writes."""
    raw = f'{quote(raw_database)}.`yellow_taxi_raw`'
    upstream = f'{quote(schema)}.`int_yellow_taxi_quality`'
    silver = f'{quote(schema)}.`{MODEL}`'
    dataset, digest = read_publication(month)
    expected = dataset['expected_rows']
    if scoped_stats(client, raw, month, raw_partition=True) != (expected, expected, 0):
        raise IngestionError('Raw partition is empty, duplicated, or differs from completed ledger count/month')
    if scoped_stats(client, upstream, month) != (expected, expected, 0):
        raise IngestionError('Silver source month is empty or differs from completed Raw publication')
    columns, exists = compatible_silver(client, schema)
    raw_columns = schema_columns(client, raw_database, 'yellow_taxi_raw')
    if not raw_columns:
        raise IngestionError('Raw schema missing')
    raw_before = fingerprint(client, raw, raw_columns,
                             f'toYYYYMM(source_month) = {month[:4] + month[5:7]}')
    other_before = (fingerprint(client, silver, columns,
                               f"source_month != toDate('{month}')") if exists else [])
    LOG.info('Preflight PASS: month=%s schema=%s rows=%d Raw version=%d digest=%s',
             month, schema, expected, dataset['version'], digest)
    if dry_run:
        LOG.info('Dry run: dbt was not started; no Silver result is claimed')
        return dict(status='preflight-only', month=month, rows=expected)
    marker = dict(month=month, schema=schema, raw_digest=digest,
                  nonce=secrets.token_hex(16), issued_at=time.time())
    env = dict(os.environ)
    env[MARKER] = json.dumps(marker)  # Always replace any inherited marker.
    command = [str(Path(sys.executable).with_name('dbt')), 'run', '--select', MODEL,
               '--project-dir', str(PROFILE_DIR), '--profiles-dir', str(PROFILE_DIR),
               '--target', 'dev', '--vars', json.dumps({'processing_month': month})]
    if isolated_command is not None:
        command = isolated_command
    if before_execute is not None:
        before_execute()
    result = executor(command, env)
    if result != 0:
        raise IngestionError('dbt failed; inspect server query outcome and Silver before retrying')
    after_dataset, after_digest = read_publication(month)
    if after_dataset != dataset or after_digest != digest:
        raise IngestionError('Raw publication changed during Silver execution')
    if raw_before != fingerprint(client, raw, raw_columns,
                                 f'toYYYYMM(source_month) = {month[:4] + month[5:7]}'):
        raise IngestionError('Raw partition changed during Silver execution')
    after_columns, exists = compatible_silver(client, schema)
    if not exists or after_columns != columns:
        raise IngestionError('Silver target missing or schema changed after dbt')
    verify_silver_values(client, schema, month, expected)
    if other_before != fingerprint(client, silver, columns,
                                   f"source_month != toDate('{month}')"):
        raise IngestionError('An unrelated Silver month changed; run is not accepted')
    LOG.info('Silver postflight PASS: month=%s rows=%d; values and unrelated months verified', month, expected)
    return dict(status='verified', month=month, rows=expected)


def run(month, *, dry_run=False, client=None, schema=None, executor=None):
    month = validate_month(month)  # No client, lock or child on malformed input.
    if os.getenv('DBT_FULL_REFRESH', '').strip().lower() not in ('', '0', 'false', 'no', 'off'):
        raise IngestionError('Full refresh is disabled for the guarded Silver launcher')
    if client is None:
        schema, client = resolve_profile()
    quote(schema)
    executor = executor or execute_dbt
    try:
        # Nonblocking acquisition; child neither inherits this FD nor takes this lock.
        with exclusive_attempt(publication_state.LOCK):
            result = run_validated(month, client, schema, executor, published_month,
                                   dry_run=dry_run)
            if not dry_run:
                LOG.info('Silver SUCCESS: month=%s rows=%d; values and unrelated months verified',
                         month, result['rows'])
            return result
    finally:
        client.session.close()


def run_postgres(*args, **kwargs):
    """Explicit isolated PostgreSQL path; existing CLI selection is unchanged."""
    from src.postgres_launchers import run_silver
    return run_silver(*args, **kwargs)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--processing-month', required=True, help='Published reporting month, YYYY-MM-01')
    parser.add_argument('--dry-run', action='store_true', help='Read-only preflight; do not start dbt')
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    try:
        load_dotenv(ROOT / '.env')
        if not os.environ.get('DBT_ENV_SECRET_CLICKHOUSE_PASSWORD') and os.environ.get('CLICKHOUSE_PASSWORD'):
            os.environ['DBT_ENV_SECRET_CLICKHOUSE_PASSWORD'] = os.environ['CLICKHOUSE_PASSWORD']
        run(args.processing_month, dry_run=args.dry_run)
    except (Exception, KeyboardInterrupt) as exc:
        LOG.error('Silver FAILED: %s', diagnostic(exc))
        return 130 if isinstance(exc, KeyboardInterrupt) else 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
