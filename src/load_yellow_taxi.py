"""One approved local Parquet -> immutable Bronze -> Staging -> monthly Raw load."""
import argparse
from contextlib import closing
from datetime import date
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile

try:
    import boto3
    from botocore.exceptions import ClientError
    from dotenv import load_dotenv
    import pyarrow as pa
    import pyarrow.parquet as pq

    from src import publication_state, publish_yellow_taxi as publisher
    from src.ingest_yellow_taxi import (
        BUCKET, ROOT, ClickHouse, IngestionError, exclusive_attempt,
        verify_parquet, download_verified, read_manifest,
    )
except ModuleNotFoundError as exc:
    raise SystemExit(
        f"Missing ingestion dependency {exc.name!r}. "
        "Install requirements.txt in the selected Python environment."
    ) from None

LOG = logging.getLogger(__name__)
BATCH_SIZE = 65536


def inspect_source(path, original_name):
    """Decode every batch before touching services; operate on a private snapshot."""
    match = re.fullmatch(r'yellow_tripdata_(\d{4})-(0[1-9]|1[0-2])\.parquet', original_name)
    if not match:
        raise IngestionError('Expected filename yellow_tripdata_YYYY-MM.parquet')
    try:
        month = date(int(match[1]), int(match[2]), 1)
        if not date(1970, 1, 1) <= month <= date(2149, 6, 1):
            raise ValueError
        with path.open('rb') as stream:
            checksum = hashlib.file_digest(stream, 'sha256').hexdigest()
        with pq.ParquetFile(path) as parquet:
            manifest = dict(sha256=checksum, file_size_bytes=path.stat().st_size,
                            row_count=parquet.metadata.num_rows,
                            column_count=parquet.metadata.num_columns,
                            row_group_count=parquet.num_row_groups,
                            schema=[dict(name=f.name, type=str(f.type), nullable=f.nullable)
                                    for f in parquet.schema_arrow])
            verify_parquet(parquet, manifest)
            if manifest['row_count'] <= 0:
                raise IngestionError('Empty source file is not a complete monthly dataset')
            # put_object is deliberately conditional; avoid mutable multipart overwrites.
            if manifest['file_size_bytes'] > 5 * 1024**3:
                raise IngestionError('Conditional Bronze upload supports files up to 5 GiB')
            for name in ('tpep_pickup_datetime', 'tpep_dropoff_datetime'):
                if parquet.schema_arrow.field(name).type != pa.timestamp('us'):
                    raise IngestionError('Expected naive microsecond source timestamps')
            count = 0
            for batch in parquet.iter_batches(batch_size=BATCH_SIZE):
                batch.validate(full=True)
                count += batch.num_rows
            if count != manifest['row_count']:
                raise IngestionError('Incomplete Parquet source')
    except (OSError, ValueError, pa.ArrowException):
        raise IngestionError('Source is not a readable, complete supported Parquet file') from None
    prefix = f'nyc_tlc/yellow/year={month.year:04}/month={month.month:02}/sha256={checksum}'
    manifest.update(storage=dict(bucket=BUCKET, object_key=f'{prefix}/{original_name}'),
                    source_file=original_name, source_month=month.isoformat())
    return manifest, f'{prefix}/manifest.json'


def dataset_for(manifest, manifest_key, version):
    return publisher.validate_dataset(dict(
        schema_version=1, dataset_id='nyc_tlc.yellow', version=version,
        source_month=manifest['source_month'], expected_rows=manifest['row_count'],
        files=[dict(**manifest['storage'], manifest_key=manifest_key,
                    sha256=manifest['sha256'], row_count=manifest['row_count'],
                    ranges=[[0, manifest['row_count']]])]))


def same_source(dataset, manifest):
    """Only a complete single-file publication can be skipped by this entry point."""
    files = dataset['files']
    return (dataset['source_month'] == manifest['source_month'] and len(files) == 1
            and files[0]['sha256'] == manifest['sha256']
            and files[0]['row_count'] == manifest['row_count']
            and files[0]['ranges'] == [[0, manifest['row_count']]]
            and dataset['expected_rows'] == manifest['row_count'])


def plan_load(manifest, manifest_key, ch, force=False):
    """Read-only, advisory without the shared lock; re-evaluated under it for loading."""
    publication_state.migration_guard()
    with closing(publication_state.connect(readonly=True)) as db:
        pending = db.execute("SELECT manifest FROM publications WHERE status='intent'").fetchall()
        if pending:
            if len(pending) != 1:
                raise IngestionError('Multiple unresolved intents; operator reconciliation required')
            dataset = publisher.validate_dataset(json.loads(pending[0][0]))
            if not same_source(dataset, manifest):
                raise IngestionError('Unresolved intent for different input; reconcile original source first')
            return dataset, 'recover'
        latest = db.execute('SELECT manifest FROM publications WHERE month=? ORDER BY version DESC LIMIT 1',
                            (manifest['source_month'],)).fetchone()
        if latest:
            previous = publisher.validate_dataset(json.loads(latest[0]))
            if same_source(previous, manifest) and not force:
                return previous, 'verify-skip'
            version = previous['version'] + 1
        else:
            version = 1
        # A renamed source must not duplicate original ordinals in another month.
        # Explicit multi-month corrections remain the existing manifest workflow.
        others = db.execute(
            'SELECT manifest FROM publications p WHERE month != ? AND version = '
            '(SELECT max(version) FROM publications WHERE month=p.month)',
            (manifest['source_month'],)).fetchall()
        for row in others:
            other = publisher.validate_dataset(json.loads(row[0]))
            if any(file['sha256'] == manifest['sha256'] for file in other['files']):
                raise IngestionError('Source checksum is active in another reporting month; use the explicit multi-month reconciliation workflow')
    publisher.compatible(ch)
    partition = int(manifest['source_month'][:4] + manifest['source_month'][5:7])
    count = int(ch.execute(f'SELECT count() FROM {publisher.RAW} WHERE toYYYYMM(source_month) = {partition} FORMAT TSV').strip())
    dataset = dataset_for(manifest, manifest_key, version)
    return dataset, 'replace' if count or latest else 'new'


def object_exists(s3, bucket, key):
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        if exc.response['Error']['Code'] in ('404', 'NoSuchKey', 'NotFound'):
            return False
        raise


def conditional_put(s3, **kwargs):
    try:
        s3.put_object(**kwargs, IfNoneMatch='*')
    except ClientError as exc:
        if exc.response['Error']['Code'] not in ('PreconditionFailed', '412'):
            raise
        # A concurrent writer won. Callers verify its object instead of overwriting.


def ensure_bronze(s3, snapshot, manifest, manifest_key):
    bucket, key = manifest['storage']['bucket'], manifest['storage']['object_key']
    if not object_exists(s3, bucket, key):
        with snapshot.open('rb') as source:
            conditional_put(s3, Bucket=bucket, Key=key, Body=source,
                            ContentType='application/octet-stream')
    with tempfile.TemporaryDirectory() as directory:
        download_verified(s3, bucket, key, manifest, Path(directory) / 'verify.parquet')
    if not object_exists(s3, bucket, manifest_key):
        conditional_put(s3, Bucket=bucket, Key=manifest_key,
                        Body=json.dumps(manifest, sort_keys=True).encode(), ContentType='application/json')
    saved = read_manifest(s3, bucket, manifest_key, key)
    if saved != manifest:
        raise IngestionError('Existing immutable Bronze manifest differs; refusing overwrite')


def save_dataset(dataset):
    directory = publication_state.STATE / 'datasets' / dataset['source_month'][:7]
    directory.mkdir(parents=True, exist_ok=True)
    output = directory / f"v{dataset['version']}-{publisher.identity(dataset)}.json"
    text = json.dumps(dataset, sort_keys=True, indent=2) + '\n'
    if output.exists():
        if output.read_text() != text:
            raise IngestionError('Saved dataset manifest differs; preserve it for investigation')
    else:
        publication_state.durable_file(output, text)
    return output


def show_plan(dataset, action):
    digest = publisher.identity(dataset)
    LOG.info('Plan: action=%s month=%s version=%d rows=%d manifest_sha256=%s',
             action, dataset['source_month'], dataset['version'], dataset['expected_rows'], digest)
    return digest


def load(source_file, *, s3=None, ch=None, dry_run=False, force=False,
         approve=None, prompt=None):
    """Never initialize/repair the ledger or authorize a replacement implicitly."""
    source = Path(source_file)
    if not source.is_file():
        raise IngestionError('Source file does not exist or is not a regular file')
    # Snapshot prevents a source changing between checksum, upload and validation.
    # Dry run reads the original directly and creates no files or locks.
    if dry_run:
        manifest, key = inspect_source(source, source.name)
        ch = ch if ch is not None else ClickHouse()
        dataset, action = plan_load(manifest, key, ch, force)
        show_plan(dataset, action)
        return dict(status='dry-run', dataset=dataset, digest=publisher.identity(dataset), action=action)
    with tempfile.TemporaryDirectory() as directory:
        snapshot = Path(directory) / 'source.parquet'
        try:
            shutil.copyfile(source, snapshot)
        except OSError:
            raise IngestionError('Cannot snapshot source file') from None
        manifest, key = inspect_source(snapshot, source.name)
        ch = ch if ch is not None else ClickHouse()
        with exclusive_attempt(publication_state.LOCK):
            dataset, action = plan_load(manifest, key, ch, force)
            digest = show_plan(dataset, action)
            if action != 'verify-skip' and approve != digest:
                if prompt is None or prompt(
                    f'Approve staging reset and {action} of ONLY {dataset["source_month"]} '
                    f'({dataset["expected_rows"]} rows). Type manifest digest {digest}: '
                ).strip() != digest:
                    raise IngestionError('Explicit manifest approval required; use interactive confirmation or --approve-manifest-sha256 from --dry-run')
            if s3 is None:
                s3 = boto3.client('s3', endpoint_url=os.getenv('MINIO_ENDPOINT_URL', 'http://127.0.0.1:9000'),
                                  aws_access_key_id=os.environ['MINIO_USER'],
                                  aws_secret_access_key=os.environ['MINIO_PASSWORD'])
            if action in ('verify-skip', 'recover'):
                # Exact recorded manifest, including legacy Bronze paths. No staging reset.
                publisher.run_locked(dataset, s3, ch, publication_state.STATE, approve=digest)
            else:
                ensure_bronze(s3, snapshot, manifest, key)
                saved = save_dataset(dataset)
                LOG.info('Dataset manifest saved: %s', saved)
                publisher.run_locked(dataset, s3, ch, publication_state.STATE, stage=True)
                publisher.run_locked(dataset, s3, ch, publication_state.STATE, approve=digest)
            with closing(publication_state.connect(readonly=True)) as db:
                completed = db.execute('SELECT status,digest FROM publications WHERE month=? AND version=?',
                                       (dataset['source_month'], dataset['version'])).fetchone()
                if completed != ('complete', digest):
                    raise IngestionError('Publication completion not durable; retry exact input for reconciliation')
            status = {'verify-skip': 'skipped', 'recover': 'recovered'}.get(action, 'published')
            LOG.info('Load SUCCESS: status=%s month=%s rows=%d', status, dataset['source_month'], dataset['expected_rows'])
            return dict(status=status, dataset=dataset, digest=digest, action=action)


def load_postgres(*args, **kwargs):
    """Explicit isolated PostgreSQL path; existing CLI selection is unchanged."""
    from src.postgres_launchers import load
    return load(*args, **kwargs)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-file', required=True, help='Local yellow_tripdata_YYYY-MM.parquet path')
    parser.add_argument('--dry-run', action='store_true', help='Read-only plan; no uploads, staging, ledger writes or locks')
    parser.add_argument('--force', action='store_true', help='Request a new version even for identical input; still requires approval')
    parser.add_argument('--approve-manifest-sha256', help='Explicit approval of the automatically generated dataset digest')
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    try:
        load_dotenv(ROOT / '.env')
        load(args.source_file, dry_run=args.dry_run, force=args.force,
             approve=args.approve_manifest_sha256, prompt=input if sys.stdin.isatty() else None)
    except (Exception, KeyboardInterrupt) as exc:
        LOG.error('Load FAILED: %s', publisher.diagnostic(exc))
        return 130 if isinstance(exc, KeyboardInterrupt) else 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
