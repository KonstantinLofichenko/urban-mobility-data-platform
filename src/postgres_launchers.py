"""PostgreSQL launcher sequences, with no automatic backend fallback.

Default entry points accept only matched disposable test namespaces/clients.
The production runtime must authorize its fixed targets through cutover guards.
"""
import logging
import os
from pathlib import Path
import re
import shutil
import tempfile
from uuid import UUID, uuid4

from psycopg.conninfo import conninfo_to_dict

from src import load_yellow_taxi as loader, publish_yellow_taxi as publisher
from src import run_silver as silver
from src.ingest_yellow_taxi import IngestionError

LOG = logging.getLogger(__name__)


def isolation(coordinator, database, runtime=None):
    if runtime is not None:
        return runtime.authorize(coordinator, database)
    if not isinstance(database, str) or not re.fullmatch(r'mobility_pg_test_[0-9a-f]{32}', database):
        raise IngestionError('PostgreSQL launchers require an isolated ClickHouse test namespace')
    name = conninfo_to_dict(coordinator.dsn).get('dbname', '')
    if not re.fullmatch(r'test_[0-9a-f]{32}', name):
        raise IngestionError('PostgreSQL launchers require an explicit disposable test database')
    token = database.removeprefix('mobility_pg_test_')
    if name != 'test_' + token:
        raise IngestionError('Disposable PostgreSQL database must match the isolated ClickHouse namespace')
    return 'mobility-pg-test-' + token


def checked_dataset(row, bucket):
    month, version, digest, status, dataset, query_id = row
    publisher.validate_dataset(dataset)
    if (dataset['source_month'] != month.isoformat() or dataset['version'] != version
            or publisher.identity(dataset) != digest
            or (bucket is not None and any(f['bucket'] != bucket for f in dataset['files']))):
        raise IngestionError('Inconsistent or non-isolated publication manifest')
    return dataset


def clear_state(state):
    if any(row[4] == 'reserved' for row in state['operations']) or any(row[3] == 'intent' for row in state['publications']):
        raise IngestionError('Unresolved operation or intent; explicit reconciliation required')


def active_queries(ch):
    active = ch.execute("SELECT count() FROM system.processes WHERE startsWith(query_id,'mobility-yellow-staging-') AND query_id != currentQueryID() FORMAT TSV")
    if int(active.strip()):
        raise IngestionError('Previous query still active; operator reconciliation required')


def checkpoint(coordinator, operation_id):
    # Detect a lost owner session before issuing more work. Never reconnect.
    with coordinator._transaction() as db:
        coordinator._operation(db, operation_id)


def raw_others(ch, database, month):
    columns = silver.schema_columns(ch, database, 'yellow_taxi_raw')
    if not columns:
        raise IngestionError('Raw schema missing')
    return silver.fingerprint(ch, f'{database}.yellow_taxi_raw', columns,
                              f'toYYYYMM(source_month) != {month[:4] + month[5:7]}')


def plan(coordinator, manifest, key, ch, database, bucket, force):
    state = coordinator.inspect()
    clear_state(state)
    latest = {}
    for row in state['publications']:
        dataset = checked_dataset(row, bucket)
        latest[dataset['source_month']] = dataset
    previous = latest.get(manifest['source_month'])
    for month, dataset in latest.items():
        if month != manifest['source_month'] and any(f['sha256'] == manifest['sha256'] for f in dataset['files']):
            raise IngestionError('Source checksum is active in another reporting month')
    if previous and loader.same_source(previous, manifest) and not force:
        return previous, 'verify-skip'
    dataset = loader.dataset_for(manifest, key, previous['version'] + 1 if previous else 1)
    publisher.compatible(ch, database)
    partition = dataset['source_month'][:4] + dataset['source_month'][5:7]
    count = int(ch.execute(f'SELECT count() FROM {database}.yellow_taxi_raw WHERE toYYYYMM(source_month) = {partition} FORMAT TSV').strip())
    return dataset, 'replace' if previous or count else 'new'


def load(source_file, *, coordinator, database, s3, ch, operation_id=None,
         dry_run=False, force=False, approve=None, prompt=None, size=65536, _runtime=None):
    """Bronze -> staging -> Raw using existing validators, explicit isolation only."""
    bucket = isolation(coordinator, database, _runtime)
    if s3 is None or ch is None:
        raise IngestionError('Explicit isolated clients required')
    if not 1 <= size <= 1_048_576:
        raise IngestionError('Invalid batch size')
    source = Path(source_file)
    if not source.is_file():
        raise IngestionError('Source file does not exist or is not a regular file')

    def inspect(path):
        manifest, key = loader.inspect_source(path, source.name)
        manifest['storage']['bucket'] = bucket
        return manifest, key

    if dry_run:
        manifest, key = inspect(source)
        dataset, action = plan(coordinator, manifest, key, ch, database,
                               bucket if _runtime is None else None, force)
        return dict(status='dry-run', dataset=dataset, digest=loader.show_plan(dataset, action), action=action)
    operation_id = UUID(str(operation_id)) if operation_id is not None else uuid4()
    LOG.info('PostgreSQL Raw operation_id=%s', operation_id)
    raw, staging = f'{database}.yellow_taxi_raw', f'{database}.yellow_taxi_raw_staging'
    with tempfile.TemporaryDirectory() as directory:
        snapshot = Path(directory)/'source.parquet'
        shutil.copyfile(source, snapshot)
        manifest, key = inspect(snapshot)
        with coordinator.locked():
            dataset, action = plan(coordinator, manifest, key, ch, database,
                               bucket if _runtime is None else None, force)
            digest = loader.show_plan(dataset, action)
            if action != 'verify-skip' and approve != digest:
                if prompt is None or prompt(f'Approve {action}; type manifest digest {digest}: ').strip() != digest:
                    raise IngestionError('Explicit manifest approval required')
            publisher.compatible(ch, database)
            active_queries(ch)
            if action == 'verify-skip':
                with publisher.verified_sources(dataset, s3) as sources:
                    publisher.validate(ch, raw, sources, dataset, size)
                return dict(status='skipped', dataset=dataset, digest=digest, action=action)
            if coordinator.reserve(operation_id, 'raw', dataset['source_month'], digest) != 'reserved':
                raise IngestionError('Operation ID already completed; replan with original input')
            before = raw_others(ch, database, dataset['source_month'])
            checkpoint(coordinator, operation_id)
            loader.ensure_bronze(s3, snapshot, manifest, key)
            with publisher.verified_sources(dataset, s3) as sources:
                checkpoint(coordinator, operation_id)
                ch.execute(f'TRUNCATE TABLE {staging}')
                for file, parquet in sources:
                    for batch in publisher.batches(parquet, file, dataset['source_month'], size):
                        checkpoint(coordinator, operation_id)
                        ch.insert(batch, table=staging)
                publisher.validate(ch, staging, sources, dataset, size, staging=staging)
                query_id = f'mobility-yellow-staging-{operation_id}'
                coordinator.intent(operation_id, dataset, query_id)
                checkpoint(coordinator, operation_id)
                partition = dataset['source_month'][:4] + dataset['source_month'][5:7]
                ch.execute(f'ALTER TABLE {raw} REPLACE PARTITION {partition} FROM {staging}', query_id=query_id)
                publisher.validate(ch, raw, sources, dataset, size)
                if raw_others(ch, database, dataset['source_month']) != before:
                    raise IngestionError('Unrelated Raw partition changed')
                # Only this path, after all readback succeeds, attests completion.
                coordinator.finish(operation_id, validated=True)
            return dict(status='published', dataset=dataset, digest=digest,
                        action=action, operation_id=str(operation_id))


def run_silver(month, *, coordinator, database, client, executor, expected_raw_digest,
               operation_id=None, dry_run=False, _runtime=None):
    bucket = isolation(coordinator, database, _runtime)
    month = silver.validate_month(month)
    if client is None or executor is None or (_runtime is None and executor is silver.execute_dbt):
        raise IngestionError('Explicit isolated client and executor required; live dbt dispatch is disabled')
    if os.getenv('DBT_FULL_REFRESH', '').strip().lower() not in ('', '0', 'false', 'no', 'off'):
        raise IngestionError('Full refresh is disabled for the guarded Silver launcher')
    operation_id = UUID(str(operation_id)) if operation_id is not None else uuid4()
    LOG.info('PostgreSQL Silver operation_id=%s', operation_id)

    schema = database if _runtime is None else _runtime.silver_schema

    def read_publication(requested):
        state = coordinator.inspect()
        rows = [r for r in state['publications'] if r[0].isoformat() == requested]
        if not rows or rows[-1][3] != 'complete':
            raise IngestionError('Completed Raw publication required')
        dataset = checked_dataset(rows[-1], bucket if _runtime is None else None)
        digest = publisher.identity(dataset)
        if digest != expected_raw_digest:
            raise IngestionError('Expected Raw digest mismatch')
        return dataset, digest

    def reserve():
        if coordinator.reserve(operation_id, 'silver', month, expected_raw_digest) != 'reserved':
            raise IngestionError('Completed operation ID cannot execute again')
        checkpoint(coordinator, operation_id)

    try:
        # Dry-run only inspects; no advisory lock and no durable reservation.
        if dry_run:
            clear_state(coordinator.inspect())
            return silver.run_validated(month, client, schema, executor, read_publication,
                                        dry_run=True, raw_database=database)
        with coordinator.locked():
            clear_state(coordinator.inspect())
            active_queries(client)
            result = silver.run_validated(
                month, client, schema, executor, read_publication,
                raw_database=database, before_execute=reserve,
                isolated_command=(['isolated-silver', '--processing-month', month, '--schema', database]
                                  if _runtime is None else None))
            # Shared run_validated performed full postflight and returned success.
            coordinator.finish(operation_id, validated=True)
            result['operation_id'] = str(operation_id)
            LOG.info('PostgreSQL Silver SUCCESS: month=%s operation_id=%s', month, operation_id)
            return result
    finally:
        client.session.close()


def reconcile_raw(operation_id, *, coordinator, database, s3, ch, size=65536, _runtime=None):
    """Readback-only recovery after operator has stopped ALL original writers.

    No replacement, staging reset, Bronze upload, or caller-supplied validation flag.
    A missing intent or mismatching actual result stays blocked for manual repair.
    """
    bucket = isolation(coordinator, database, _runtime)
    operation_id = UUID(str(operation_id))
    with coordinator.locked():
        state = coordinator.inspect()
        operations = [r for r in state['operations'] if r[0] == operation_id]
        if not operations or operations[0][1] != 'raw':
            raise IngestionError('Original Raw operation ID required')
        _, _, month, digest, status = operations[0]
        publications = [r for r in state['publications'] if r[0] == month and r[2] == digest]
        if len(publications) != 1:
            raise IngestionError('Matching original publication intent required')
        dataset = checked_dataset(publications[0], bucket if _runtime is None else None)
        publisher.compatible(ch, database)
        active_queries(ch)
        with publisher.verified_sources(dataset, s3) as sources:
            publisher.validate(ch, f'{database}.yellow_taxi_raw', sources, dataset, size)
        coordinator.finish(operation_id, validated=True)
        return dict(status='recovered', dataset=dataset, digest=digest)
