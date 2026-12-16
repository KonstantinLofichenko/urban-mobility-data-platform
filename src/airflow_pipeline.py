"""Monthly download and pipeline steps using the production runtime; validation never reserves work."""
import argparse
import json
import logging

LOG = logging.getLogger(__name__)
from pathlib import Path

import boto3
import os

from src.download_yellow_taxi import download
from src import gold_pipeline
from src import publication_state, postgres_launchers, publish_yellow_taxi as publisher, run_silver
from src.ingest_yellow_taxi import ClickHouse, IngestionError, exclusive_attempt
from src.postgres_coordinator import Coordinator
from src.publication_runtime import ProductionRuntime


def publication(runtime, month, expected=None):
    coordinator = Coordinator(runtime.dsn)
    runtime.authorize(coordinator, runtime.database)
    state = coordinator.inspect()
    postgres_launchers.clear_state(state)
    rows = [r for r in state['publications'] if r[0].isoformat() == month]
    if not rows or rows[-1][3] != 'complete':
        raise IngestionError('Completed monthly Raw publication required')
    row = rows[-1]
    dataset = postgres_launchers.checked_dataset(row, None)
    if expected and row[2] != expected:
        raise IngestionError('Raw digest changed between pipeline tasks')
    return dataset, row[2]


def source_client():
    return boto3.client('s3', endpoint_url=os.environ['MINIO_ENDPOINT_URL'],
                       aws_access_key_id=os.environ['MINIO_USER'],
                       aws_secret_access_key=os.environ['MINIO_PASSWORD'])


def source_path(month, value):
    path = Path(value).resolve()
    if (not path.is_relative_to(Path('/workspace/data/input'))
            or path.name != f'yellow_tripdata_{month[:7]}.parquet' or not path.is_file()):
        raise IngestionError('Use the selected month file under /workspace/data/input')
    return path


def execute(step, month, *, validation_only=True, digest=None, source_file='', approval='', preparation=False):
    month = run_silver.validate_month(month)
    mode = 'preparation' if preparation else ('validation-only' if validation_only else 'processing')
    if preparation and step not in ('download_source', 'check_source'):
        raise IngestionError('Preparation mode cannot dispatch warehouse processing')
    if step == 'download_source':
        return dict(download(month), month=month,
                    mode=mode)
    runtime = ProductionRuntime()
    if step != 'check_source' and not digest:
        raise IngestionError('Previous task Raw digest required')
    if step == 'check_source' and (preparation or not validation_only):
        plan = runtime.load(source_path(month, source_file), dry_run=True)
        if not preparation and plan['digest'] != approval:
            raise IngestionError('Exact planned manifest approval required')
        LOG.info('PUBLICATION MANIFEST SHA-256 (requires separate approval): %s', plan['digest'])
        LOG.info('Publication manifest: %s', json.dumps(plan['dataset'], sort_keys=True))
        return dict(month=month, digest=plan['digest'], mode=mode, status='source-planned', action=plan['action'])
    if step == 'bronze_to_raw' and not validation_only:
        path = source_path(month, source_file)
        plan = runtime.load(path, dry_run=True)
        if plan['digest'] != digest:
            raise IngestionError('Source plan changed between tasks')
        if plan['dataset']['source_month'] != month:
            raise IngestionError('Source month mismatch')
        if plan['digest'] != approval:
            raise IngestionError('Exact planned manifest approval required')
        result = runtime.load(path, approve=approval)
        return dict(month=month, digest=result['digest'], mode='processing', status=result['status'])
    dataset, current = publication(runtime, month, digest)
    if step in gold_pipeline.MODELS:
        result = gold_pipeline.run(step, month, runtime,
                                   lambda: publication(runtime, month, current),
                                   validation_only=validation_only)
        return dict(result, month=month, digest=current, mode=mode)
    if step == 'raw_to_silver':
        result = runtime.silver(month, expected_raw_digest=current, dry_run=validation_only)
        return dict(month=month, digest=current, mode='validation-only' if validation_only else 'processing',
                    status=result['status'], rows=result['rows'])
    with exclusive_attempt(publication_state.LOCK):
        # Read-only checks share the normal lock and refuse stale publication state.
        publication(runtime, month, current)
        ch = ClickHouse()
        try:
            publisher.compatible(ch, runtime.database)
            postgres_launchers.active_queries(ch)
            if step == 'check_source':
                if source_file:
                    manifest, _ = postgres_launchers.loader.inspect_source(
                        source_path(month, source_file), f'yellow_tripdata_{month[:7]}.parquet')
                    if not postgres_launchers.loader.same_source(dataset, manifest):
                        raise IngestionError('Downloaded source differs from the completed publication')
                with publisher.verified_sources(dataset, source_client()):
                    pass
                status = 'source-verified'
            elif step == 'bronze_to_raw':
                with publisher.verified_sources(dataset, source_client()) as sources:
                    publisher.validate(ch, 'mobility.yellow_taxi_raw', sources, dataset, 65536)
                status = 'existing-raw-verified'
            elif step == 'validate_publication':
                if run_silver.scoped_stats(ch, 'mobility.yellow_taxi_raw', month, raw_partition=True) != (dataset['expected_rows'], dataset['expected_rows'], 0):
                    raise IngestionError('Raw monthly count/identity mismatch')
                schema, client = run_silver.resolve_profile()
                try:
                    _, exists = run_silver.compatible_silver(client, schema)
                    if not exists:
                        raise IngestionError('Silver target missing')
                    run_silver.verify_silver_values(client, schema, month, dataset['expected_rows'])
                finally:
                    client.session.close()
                counts = gold_pipeline.expected_counts(ch, month, dataset['expected_rows'])
                reader = gold_pipeline.read_client()
                try:
                    gold_pipeline.verify_gold(reader, month, counts)
                finally:
                    reader.session.close()
                publication(runtime, month, current)
                status = 'raw-silver-gold-consistent'
            else:
                raise IngestionError('Unsupported pipeline step')
        finally:
            ch.session.close()
    return dict(month=month, digest=current, mode='validation-only' if validation_only else 'processing',
                status=status, rows=dataset['expected_rows'])


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--step', choices=['download_source','check_source','bronze_to_raw','raw_to_silver','gold_business','gold_quality','validate_publication'], required=True)
    p.add_argument('--processing-month', required=True)
    p.add_argument('--mode', choices=['preparation','validation-only','processing'], default='validation-only')
    p.add_argument('--digest')
    p.add_argument('--source-file', default='')
    p.add_argument('--approve-manifest-sha256', default='')
    a = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    try:
        result = execute(a.step, a.processing_month, validation_only=a.mode=='validation-only',
                         digest=a.digest, source_file=a.source_file, approval=a.approve_manifest_sha256, preparation=a.mode=='preparation')
        if a.source_file:
            result['source_file'] = a.source_file
        print('PIPELINE_RESULT '+json.dumps(result, sort_keys=True))
        return 0
    except Exception as exc:
        logging.error('Pipeline step failed: %s', publisher.diagnostic(exc))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
