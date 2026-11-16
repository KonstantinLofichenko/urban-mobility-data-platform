
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

# Configuration
load_dotenv(dotenv_path=".env")

SOURCE = Path(
    "data/raw/nyc_tlc/yellow/2024/"
    "yellow_tripdata_2024-01.parquet"
)

BUCKET = "mobility-bronze"
PREFIX = "nyc_tlc/yellow/year=2024/month=01"

PARQUET_KEY = f"{PREFIX}/{SOURCE.name}"
MANIFEST_KEY = f"{PREFIX}/manifest.json"

SOURCE_URL = (
    "https://d37ci6vzurychx.cloudfront.net/"
    "trip-data/yellow_tripdata_2024-01.parquet"
)

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id=os.environ["MINIO_USER"],
    aws_secret_access_key=os.environ["MINIO_PASSWORD"],
)


def sha256_local(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(
            lambda: stream.read(1024 * 1024), b""
        ):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_minio(bucket, key):
    digest = hashlib.sha256()
    response = s3.get_object(Bucket=bucket, Key=key)
    body = response["Body"]

    try:
        for chunk in body.iter_chunks(
            chunk_size=1024 * 1024
        ):
            if chunk:
                digest.update(chunk)
    finally:
        body.close()

    return digest.hexdigest()


def main():
    if not SOURCE.is_file():
        raise FileNotFoundError(SOURCE)

    # Inspect original Parquet metadata
    parquet = pq.ParquetFile(SOURCE)
    metadata = parquet.metadata

    schema = [
        {
            "name": field.name,
            "type": str(field.type),
            "nullable": field.nullable,
        }
        for field in parquet.schema_arrow
    ]

    # Verify source and remote object integrity
    local_hash = sha256_local(SOURCE)
    remote_hash = sha256_minio(BUCKET, PARQUET_KEY)

    if local_hash != remote_hash:
        raise RuntimeError(
            "Local and MinIO SHA-256 checksums differ"
        )

    # Deterministic metadata
    manifest_data = {
        "dataset": "nyc_tlc_yellow_taxi",
        "year": 2024,
        "month": 1,
        "source_url": SOURCE_URL,
        "source_file": SOURCE.name,
        "file_size_bytes": SOURCE.stat().st_size,
        "row_count": metadata.num_rows,
        "column_count": metadata.num_columns,
        "row_group_count": metadata.num_row_groups,
        "sha256": local_hash,
        "schema": schema,
        "storage": {
            "bucket": BUCKET,
            "object_key": PARQUET_KEY,
        },
        "tool_versions": {
            "pyarrow": pa.__version__,
        },
    }

    # If a manifest exists, verify its contents
    # rather than changing its creation timestamp.
    try:
        existing = s3.get_object(
            Bucket=BUCKET,
            Key=MANIFEST_KEY,
        )
    except s3.exceptions.NoSuchKey:
        existing = None

    if existing is not None:
        body = existing["Body"]
        try:
            saved = json.loads(body.read())
        finally:
            body.close()

        comparable = {
            k: v for k, v in saved.items()
            if k != "created_at"
        }

        if comparable != manifest_data:
            raise RuntimeError(
                "Existing manifest differs from current source"
            )

        print("Existing manifest verified.")
        return

    manifest = {
        **manifest_data,
        "created_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    content = json.dumps(
        manifest,
        indent=2,
        ensure_ascii=False,
    ).encode("utf-8")

    # Conditional write prevents overwriting
    # an existing manifest.
    s3.put_object(
        Bucket=BUCKET,
        Key=MANIFEST_KEY,
        Body=content,
        ContentType="application/json",
        IfNoneMatch="*",
    )

    print("Manifest created successfully.")
    print(f"s3://{BUCKET}/{MANIFEST_KEY}")
    print(f"Rows: {metadata.num_rows:,}")
    print(f"Columns: {metadata.num_columns}")
    print(f"SHA-256: {local_hash}")


if __name__ == "__main__":
    main()
