
import hashlib
import os
from pathlib import Path

import boto3
from dotenv import load_dotenv

# Load credentials from the project root
load_dotenv(dotenv_path=".env")

# Connect to MinIO
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id=os.environ["MINIO_USER"],
    aws_secret_access_key=os.environ["MINIO_PASSWORD"],
)

# Local Parquet file
source = Path(
    "data/raw/nyc_tlc/yellow/2024/"
    "yellow_tripdata_2024-01.parquet"
)

# MinIO object
bucket = "mobility-bronze"
object_key = (
    "nyc_tlc/yellow/year=2024/month=01/"
    "yellow_tripdata_2024-01.parquet"
)


def calculate_local_sha256(path):
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024), b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def calculate_minio_sha256(client, bucket, key):
    digest = hashlib.sha256()

    response = client.get_object(
        Bucket=bucket,
        Key=key
    )

    try:
        for chunk in response["Body"].iter_chunks(
            chunk_size=1024 * 1024
        ):
            if chunk:
                digest.update(chunk)
    finally:
        response["Body"].close()

    return digest.hexdigest()


# Calculate SHA-256 hashes
local_hash = calculate_local_sha256(source)
remote_hash = calculate_minio_sha256(
    s3, bucket, object_key
)

print("Local SHA-256:", local_hash)
print("MinIO SHA-256:", remote_hash)

# Verify integrity
if local_hash != remote_hash:
    raise RuntimeError(
        "ERROR: SHA-256 checksum mismatch!"
    )

print("SUCCESS: Both files are identical.")
