"""M1: reproducible source ingestion, provenance, and local ClickHouse loading.

Usage: python src/m1.py download | inspect | stage | load | verify
Run from repository root with .env configured and docker compose up -d.
"""
import hashlib
import json
import os
import sys
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from botocore.config import Config
from dotenv import load_dotenv

load_dotenv()
ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data'
NAME = 'yellow_tripdata_2024-01.parquet'
SOURCE_URL = f'https://d37ci6vzurychx.cloudfront.net/trip-data/{NAME}'
RAW = DATA / NAME
CURATED = DATA / 'yellow_2024_01_with_provenance.parquet'
MANIFEST = DATA / 'manifest.json'
BUCKET = 'mobility'


def checksum(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def download():
    DATA.mkdir(exist_ok=True)
    if RAW.exists():
        print('Existing source file:', RAW, 'sha256:', checksum(RAW))
        return
    tmp = RAW.with_suffix('.part')
    with requests.get(SOURCE_URL, stream=True, timeout=(15, 90)) as response:
        response.raise_for_status()
        with tmp.open('wb') as f:
            for chunk in response.iter_content(8 * 1024 * 1024):
                if chunk:
                    f.write(chunk)
    tmp.replace(RAW)
    print('Downloaded:', RAW, 'sha256:', checksum(RAW))


def inspect():
    pf = pq.ParquetFile(RAW)
    report = {'url': SOURCE_URL, 'filename': NAME, 'sha256': checksum(RAW),
              'bytes': RAW.stat().st_size, 'row_count': pf.metadata.num_rows,
              'row_groups': pf.metadata.num_row_groups, 'schema': str(pf.schema_arrow)}
    print(json.dumps(report, indent=2))
    return report


def client():
    return boto3.client('s3', endpoint_url='http://127.0.0.1:9000',
        aws_access_key_id=os.environ['MINIO_USER'],
        aws_secret_access_key=os.environ['MINIO_PASSWORD'],
        config=Config(signature_version='s3v4'), region_name='us-east-1')


def stage():
    info = inspect()
    s3 = client()
    if BUCKET not in [b['Name'] for b in s3.list_buckets()['Buckets']]:
        s3.create_bucket(Bucket=BUCKET)
    s3.upload_file(str(RAW), BUCKET, f'bronze/nyc_tlc/yellow/2024/01/{NAME}')
    pf = pq.ParquetFile(RAW)
    writer = None
    total = 0
    prefix = info['sha256'][:16]
    try:
        for batch in pf.iter_batches(batch_size=65536):
            n = batch.num_rows
            # Technical IDs only, not TLC business identifiers.
            extras = [
                pa.array([f'{prefix}-{i:012d}' for i in range(total, total+n)], type=pa.string()),
                pa.array([NAME] * n, type=pa.string()),
                pa.array(range(total, total+n), type=pa.int64()),
                pa.array([info['sha256']] * n, type=pa.string()),
            ]
            names = ['trip_id', 'source_file', 'source_row_number', 'source_sha256']
            output = pa.RecordBatch.from_arrays(list(batch.columns) + extras,
                                                 names=list(batch.schema.names) + names)
            if writer is None:
                writer = pq.ParquetWriter(CURATED, output.schema, compression='zstd')
            writer.write_batch(output)
            total += n
    finally:
        if writer:
            writer.close()
    assert total == info['row_count'], 'Source row count mismatch'
    s3.upload_file(str(CURATED), BUCKET, 'm1/yellow/2024/01/trips.parquet')
    info.update({'curated_rows': total, 'curated_sha256': checksum(CURATED),
                 'trip_id_rule': 'first 16 hex chars of source sha256 + 0-based original row position'})
    MANIFEST.write_text(json.dumps(info, indent=2))
    s3.upload_file(str(MANIFEST), BUCKET, 'manifests/yellow/2024/01.json')
    print('Staged original Bronze, enriched M1 Parquet, and manifest:', total, 'rows')


def query(sql):
    response = requests.post('http://127.0.0.1:8123/', params={
        'database': 'mobility', 'user': os.environ['CLICKHOUSE_USER'],
        'password': os.environ['CLICKHOUSE_PASSWORD']}, data=sql.encode(), timeout=600)
    response.raise_for_status()
    return response.text.strip()


def load():
    access = os.environ['MINIO_USER'].replace("'", "''")
    secret = os.environ['MINIO_PASSWORD'].replace("'", "''")
    uri = 'http://minio:9000/mobility/m1/yellow/2024/01/trips.parquet'
    source = f"s3('{uri}', '{access}', '{secret}', 'Parquet')"
    print(query(f'CREATE TABLE IF NOT EXISTS mobility.trips ENGINE = MergeTree ORDER BY trip_id AS SELECT * FROM {source} LIMIT 0'))
    # Replace partition data, not append; consistent for a single-month starter.
    print(query('TRUNCATE TABLE mobility.trips'))
    print(query(f'INSERT INTO mobility.trips SELECT * FROM {source}'))
    print('ClickHouse rows:', query('SELECT count() FROM mobility.trips'))


def verify():
    info = json.loads(MANIFEST.read_text())
    result = query('SELECT count(), uniqExact(trip_id), min(source_row_number), max(source_row_number), uniqExact(source_sha256) FROM mobility.trips FORMAT TSV')
    count, unique, minimum, maximum, hashes = map(int, result.split('\t'))
    assert count == unique == info['row_count']
    assert minimum == 0 and maximum == count - 1 and hashes == 1
    assert checksum(RAW) == info['sha256']
    print('PASS: source rows == loaded rows == unique IDs:', count)
    print('PASS: continuous row positions, one source checksum, raw source checksum matches manifest')
    print('Daily trip counts (pickup date):')
    print(query('SELECT toDate(tpep_pickup_datetime), count(), round(avg(trip_distance), 2) FROM mobility.trips GROUP BY 1 ORDER BY 1 LIMIT 10 FORMAT TSV'))
    print('Top pickup locations:')
    print(query('SELECT PULocationID, count() AS trips FROM mobility.trips GROUP BY PULocationID ORDER BY trips DESC LIMIT 10 FORMAT TSV'))


if __name__ == '__main__':
    commands = {'download': download, 'inspect': inspect, 'stage': stage,
                'load': load, 'verify': verify}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        sys.exit(f'Usage: python src/m1.py {"|".join(commands)}')
    commands[sys.argv[1]]()
