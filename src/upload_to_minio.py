
import os
from pathlib import Path

import boto3
from dotenv import load_dotenv

# Load credentials
load_dotenv(dotenv_path=".env")

# Initialize MinIO S3 client
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id=os.getenv("MINIO_USER"),
    aws_secret_access_key=os.getenv("MINIO_PASSWORD"),
)

# Local source file
source = Path(
    "data/raw/nyc_tlc/yellow/2024/"
    "yellow_tripdata_2024-01.parquet"
)

# MinIO destination
bucket = "mobility-bronze"

object_key = (
    "nyc_tlc/yellow/year=2024/month=01/"
    "yellow_tripdata_2024-01.parquet"
)

# Verify the local file exists
if not source.is_file():
    raise FileNotFoundError(source)

# Upload original Parquet file
s3.upload_file(
    str(source),
    bucket,
    object_key,
)

print(f"Uploaded: s3://{bucket}/{object_key}")
