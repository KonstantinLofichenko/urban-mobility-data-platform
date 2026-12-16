"""Selected monthly Gold builds and reconciliation; no new publication ledger."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import sys
import tempfile

import psycopg

from src import publication_state, run_silver
from src.ingest_yellow_taxi import ClickHouse, IngestionError
from src.postgres_coordinator import LOCK_ID

MODELS = {
    'gold_business': ['agg_yellow_taxi_daily', 'agg_yellow_taxi_hourly', 'agg_yellow_taxi_zone'],
    'gold_quality': ['agg_yellow_taxi_quality_daily', 'agg_yellow_taxi_quality_reasons'],
}
# Match m15_quality_flags; business eligibility intentionally omits only passenger count.
QUALITY_FLAGS = ('is_invalid_duration', 'is_zero_distance', 'is_extreme_distance',
                 'is_suspicious_speed', 'is_missing_passenger_count', 'is_negative_fare',
                 'is_negative_total', 'is_pickup_outside_source_month')
BUSINESS_FLAGS = tuple(f for f in QUALITY_FLAGS if f != 'is_missing_passenger_count')


@contextmanager
def shared_source_locks(dsn):
    """Gold branches may overlap; both exclude existing exclusive Raw/Silver writers."""
    with publication_state.LOCK.open('r') as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        with psycopg.connect(dsn, autocommit=True) as db:
            if not db.execute('SELECT pg_try_advisory_lock_shared(%s)', (LOCK_ID,)).fetchone()[0]:
                raise IngestionError('Publication writer active; Gold cannot start')
            yield db


def expected_counts(client, month, raw_rows):
    run_silver.validate_month(month)
    relation = 'mobility_dbt.fct_yellow_taxi_trips'
    if run_silver.scoped_stats(client, relation, month) != (raw_rows, raw_rows, 0):
        raise IngestionError('Gold requires unique Silver rows matching completed Raw')
    strict = ' OR '.join(QUALITY_FLAGS)
    business = ' OR '.join(BUSINESS_FLAGS)
    fields = [f'countIf(NOT ({business})) AS business',
              f'countIf(NOT ({strict})) AS valid', f'countIf({strict}) AS excluded']
    # ClickHouse substitutes aliases across the SELECT: never shadow source flags.
    fields += [f'countIf({flag}) AS {flag}_count' for flag in QUALITY_FLAGS]
    result = run_silver.rows(client, 'SELECT '+','.join(fields)+
                            f" FROM {relation} WHERE source_month=toDate('{month}')")[0]
    counts = {k: int(v) for k, v in result.items()}
    if counts['valid'] + counts['excluded'] != raw_rows:
        raise IngestionError('Strict quality counts do not reconcile with Raw')
    return dict(counts, total=raw_rows)


def verify_gold(client, month, counts, branch=None):
    """Compare business totals separately from strict quality totals/reason counts."""
    predicate = f"source_month=toDate('{run_silver.validate_month(month)}')"
    if branch in (None, 'gold_business'):
        totals = []
        for model in MODELS['gold_business']:
            row = run_silver.rows(client, f'SELECT sum(trip_count) AS n FROM mobility_dbt.{model} WHERE {predicate}')[0]
            totals.append(int(row['n']))
        if totals != [counts['business']] * 3:
            raise IngestionError('Gold daily/hourly/zone totals differ from business-eligible Silver')
    if branch in (None, 'gold_quality'):
        row = run_silver.rows(client, 'SELECT sum(total_trips) AS total,sum(valid_trips) AS valid,'
                              'sum(excluded_trips) AS excluded FROM mobility_dbt.agg_yellow_taxi_quality_daily '
                              f'WHERE {predicate}')[0]
        if tuple(int(row[k]) for k in ('total','valid','excluded')) != tuple(counts[k] for k in ('total','valid','excluded')):
            raise IngestionError('Gold quality daily totals do not reconcile with Raw/strict quality')
        reasons = run_silver.rows(client, 'SELECT quality_reason,issue_trip_count,total_trips,valid_trips,excluded_trips '
                                  f'FROM mobility_dbt.agg_yellow_taxi_quality_reasons WHERE {predicate}')
        if len(reasons) != len(QUALITY_FLAGS) or {r['quality_reason'] for r in reasons} != set(QUALITY_FLAGS):
            raise IngestionError('Gold quality reasons missing or duplicated')
        for row in reasons:
            if (int(row['issue_trip_count']) != counts[row['quality_reason'] + '_count']
                    or tuple(int(row[k]) for k in ('total_trips','valid_trips','excluded_trips'))
                    != tuple(counts[k] for k in ('total','valid','excluded'))):
                raise IngestionError('Gold quality reason counts differ from strict Silver flags')


def read_client():
    """BI credentials are injected only into the final validation container."""
    return ClickHouse(username=os.environ['GOLD_READ_USER'], password=os.environ['GOLD_READ_PASSWORD'])


def run(branch, month, runtime, read_publication, *, validation_only=False):
    models = MODELS[branch]
    with shared_source_locks(runtime.dsn) as session:
        dataset, digest = read_publication()
        client = ClickHouse()  # Gold task-scoped build identity, existing authorized account.
        try:
            counts = expected_counts(client, month, dataset['expected_rows'])
            if branch == 'gold_business' and counts['business'] == 0:
                raise IngestionError('Empty business month requires manual reconciliation; no automatic partition clearing')
            if validation_only:
                verify_gold(client, month, counts, branch)
                return dict(status='existing-gold-verified', rows=counts['business'] if branch=='gold_business' else counts['total'])
            protected = {}
            for table in ['mobility.yellow_taxi_raw', 'mobility_dbt.fct_yellow_taxi_trips']:
                db, name = table.split('.')
                columns = run_silver.schema_columns(client, db, name)
                protected[table] = (columns, run_silver.fingerprint(client, table, columns, '1'))
            others = {}
            for model in models:
                columns = run_silver.schema_columns(client, 'mobility_dbt', model)
                others[model] = (columns, run_silver.fingerprint(client, 'mobility_dbt.'+model, columns,
                                 f"source_month!=toDate('{month}')") if columns else [])
            # Separate output/log paths prevent the parallel dbt invocations colliding.
            with tempfile.TemporaryDirectory(prefix=branch+'-') as tmp:
                env = dict(os.environ, DBT_TARGET_PATH=tmp+'/target', DBT_LOG_PATH=tmp+'/logs',
                           DBT_SEND_ANONYMOUS_USAGE_STATS='false')
                profile = {'urban_mobility': {'target':'dev','outputs':{'dev': {
                    'type':'clickhouse','driver':'http','host':os.environ['CLICKHOUSE_HOST'],
                    'port':int(os.environ['CLICKHOUSE_PORT']), 'schema':'mobility_dbt',
                    'user':"{{ env_var('PUBLICATION_CLICKHOUSE_USER') }}",
                    'password':"{{ env_var('DBT_ENV_SECRET_PUBLICATION_CLICKHOUSE_PASSWORD') }}",
                    'threads':1,'check_exchange':False,'use_lw_deletes':False,
                }}}}
                Path(tmp, 'profiles.yml').write_text(json.dumps(profile))
                command = [str(Path(sys.executable).with_name('dbt')), 'run', '--select', *models,
                           '--project-dir', str(run_silver.PROFILE_DIR), '--profiles-dir', tmp,
                           '--target','dev','--threads','1','--vars',json.dumps({'processing_month':month})]
                session.execute('SELECT 1')
                if run_silver.execute_dbt(command, env) != 0:
                    raise IngestionError('Gold dbt failed; inspect partitions/queries before any manual retry')
            if read_publication() != (dataset, digest):
                raise IngestionError('Publication changed during Gold processing')
            session.execute('SELECT 1')
            verify_gold(client, month, counts, branch)
            for table, (columns, before) in protected.items():
                if run_silver.fingerprint(client, table, columns, '1') != before:
                    raise IngestionError('Raw/Silver changed during Gold processing')
            for model, (_, before) in others.items():
                columns = run_silver.schema_columns(client, 'mobility_dbt', model)
                if run_silver.fingerprint(client, 'mobility_dbt.'+model, columns,
                                          f"source_month!=toDate('{month}')") != before:
                    raise IngestionError('Unrelated Gold month changed')
            return dict(status='gold-built-verified', rows=counts['business'] if branch=='gold_business' else counts['total'])
        finally:
            client.session.close()
