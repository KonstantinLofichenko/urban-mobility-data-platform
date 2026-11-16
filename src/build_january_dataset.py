"""Read-only Bronze verification; emit a real January dataset manifest locally."""
import argparse
import json
from pathlib import Path
import tempfile
import boto3
import os
import pyarrow.parquet as pq
from dotenv import load_dotenv
from src.ingest_yellow_taxi import ROOT, BUCKET, PREFIX, OBJECT, read_manifest, download_verified, verify_parquet
from src.publish_yellow_taxi import validate_dataset


def build(s3, output):
    m = read_manifest(s3, BUCKET, f'{PREFIX}/manifest.json', OBJECT)
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)/'source'
        download_verified(s3, BUCKET, OBJECT, m, path)
        with pq.ParquetFile(path) as p:
            verify_parquet(p, m)
    d = validate_dataset(dict(schema_version=1, dataset_id='nyc_tlc.yellow', version=1,
        source_month='2024-01-01', expected_rows=m['row_count'], files=[dict(bucket=BUCKET,
        object_key=OBJECT, manifest_key=f'{PREFIX}/manifest.json', sha256=m['sha256'],
        row_count=m['row_count'], ranges=[[0,m['row_count']]])]))
    with Path(output).open('x') as stream:
        json.dump(d, stream, indent=2)
        stream.write('\n')


if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output')
    args=parser.parse_args()
    load_dotenv(ROOT/'.env')
    s3=boto3.client('s3',endpoint_url=os.getenv('MINIO_ENDPOINT_URL','http://127.0.0.1:9000'),aws_access_key_id=os.environ['MINIO_USER'],aws_secret_access_key=os.environ['MINIO_PASSWORD'])
    build(s3,args.output)
