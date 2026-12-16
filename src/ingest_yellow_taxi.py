"""Verified Bronze ingestion; legacy schema or explicit dataset-driven v2 staging."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import tempfile
from typing import Any, Iterator
import uuid

import boto3
from dotenv import load_dotenv
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

ROOT = Path(__file__).resolve().parents[1]
if __package__ in (None, ""):
    import sys
    sys.path.insert(0, str(ROOT))
BUCKET = "mobility-bronze"
PREFIX = "nyc_tlc/yellow/year=2024/month=01"
OBJECT = f"{PREFIX}/yellow_tripdata_2024-01.parquet"
STAGING = "mobility.yellow_taxi_raw_staging"
LOG = logging.getLogger(__name__)
SOURCE_COLUMNS = (
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
    "trip_distance", "RatecodeID", "store_and_fwd_flag", "PULocationID",
    "DOLocationID", "payment_type", "fare_amount", "extra", "mta_tax",
    "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
    "congestion_surcharge", "Airport_fee",
)
TECHNICAL = ("source_file_id", "source_row_number", "trip_row_id")


class IngestionError(RuntimeError):
    """A source, transport, or validation failure; staging is not publishable."""


@contextmanager
def exclusive_attempt(path: Path) -> Iterator[None]:
    """Cooperative single-host lock; keep the inode after releasing the lock."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise IngestionError("Another local staging attempt owns the lock") from None
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def read_manifest(s3: Any, bucket: str, manifest_key: str, object_key: str) -> dict[str, Any]:
    response = s3.get_object(Bucket=bucket, Key=manifest_key)
    try:
        manifest = json.loads(response["Body"].read(1024 * 1024 + 1))
    finally:
        response["Body"].close()
    if not isinstance(manifest, dict):
        raise IngestionError("Manifest must be a JSON object")
    if not re.fullmatch(r"[0-9a-f]{64}", str(manifest.get("sha256", ""))):
        raise IngestionError("Manifest SHA-256 is invalid")
    for name in ("row_count", "file_size_bytes", "column_count", "row_group_count"):
        if type(manifest.get(name)) is not int or manifest[name] <= 0:
            raise IngestionError(f"Invalid manifest field: {name}")
    if manifest.get("storage") != {"bucket": bucket, "object_key": object_key}:
        raise IngestionError("Manifest storage identity differs from requested source")
    return manifest


def download_verified(s3: Any, bucket: str, key: str, manifest: dict[str, Any], path: Path) -> None:
    """Hash exactly the bytes downloaded from MinIO, never a preexisting local file."""
    digest = hashlib.sha256()
    size = 0
    response = s3.get_object(Bucket=bucket, Key=key)
    body = response["Body"]
    try:
        with path.open("wb") as output:
            for chunk in body.iter_chunks(chunk_size=1024 * 1024):
                if chunk:
                    size += len(chunk)
                    if size > manifest["file_size_bytes"]:
                        raise IngestionError("Source exceeds manifest size")
                    digest.update(chunk)
                    output.write(chunk)
    finally:
        body.close()
    if size != manifest["file_size_bytes"] or digest.hexdigest() != manifest["sha256"]:
        raise IngestionError("Downloaded Bronze bytes do not match manifest size/SHA-256")


def verify_parquet(parquet: pq.ParquetFile, manifest: dict[str, Any]) -> None:
    schema = [{"name": f.name, "type": str(f.type), "nullable": f.nullable}
              for f in parquet.schema_arrow]
    if (parquet.metadata.num_rows != manifest["row_count"]
            or parquet.metadata.num_columns != manifest["column_count"]
            or parquet.num_row_groups != manifest["row_group_count"]
            or schema != manifest.get("schema")
            or tuple(parquet.schema_arrow.names) != SOURCE_COLUMNS):
        raise IngestionError("Parquet metadata/schema does not match manifest or expected 19 columns")


def enrich_batch(batch: pa.RecordBatch, source_id: str, offset: int) -> pa.RecordBatch:
    if offset < 0 or not re.fullmatch(r"[0-9a-f]{64}", source_id):
        raise ValueError("Invalid offset or source checksum")
    numbers = range(offset, offset + batch.num_rows)
    return pa.RecordBatch.from_arrays(
        list(batch.columns) + [pa.array([source_id] * batch.num_rows),
                              pa.array(numbers, type=pa.uint64()),
                              pa.array([f"{source_id}:{n}" for n in numbers])],
        names=batch.schema.names + list(TECHNICAL),
    )


def enriched_batches(parquet: pq.ParquetFile, source_id: str, batch_size: int) -> Iterator[pa.RecordBatch]:
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    group_offset = 0
    for group in range(parquet.num_row_groups):
        position = 0
        for batch in parquet.iter_batches(batch_size=batch_size, row_groups=[group]):
            yield enrich_batch(batch, source_id, group_offset + position)
            position += batch.num_rows
        if position != parquet.metadata.row_group(group).num_rows:
            raise IngestionError("Parquet row-group read was incomplete")
        group_offset += position


def transport_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Label naive microsecond timestamps UTC without altering their integer ticks.

    This preserves TLC wall-clock values in the existing UTC DDL; it does not
    interpret them as America/New_York instants or apply a daylight-saving shift.
    """
    arrays = []
    for field, column in zip(batch.schema, batch.columns):
        if pa.types.is_timestamp(field.type):
            if field.type.tz is not None or field.type.unit != "us":
                raise IngestionError("Expected naive microsecond source timestamps")
            column = column.cast(pa.int64()).cast(pa.timestamp("us", tz="UTC"))
        arrays.append(column)
    return pa.RecordBatch.from_arrays(arrays, names=batch.schema.names)


class ClickHouse:
    def __init__(self, *, url=None, username=None, password=None, verify=True) -> None:
        self.url = url or os.getenv("CLICKHOUSE_URL", "http://127.0.0.1:8123/")
        self.session = requests.Session()
        self.session.auth = (
            username if username is not None else os.environ["CLICKHOUSE_USER"],
            password if password is not None else os.environ["CLICKHOUSE_PASSWORD"],
        )
        self.session.verify = verify

    def execute(self, sql: str, data: bytes = b"", *, query_id=None) -> bytes:
        # No automatic retries: a timed-out insert may already have succeeded.
        query_id = query_id or f"mobility-yellow-staging-{uuid.uuid4()}"
        try:
            with self.session.post(
                self.url, params={"query": sql, "query_id": query_id, "wait_end_of_query": "1",
                                  "async_insert": "0", "input_format_null_as_default": "0"},
                data=data, timeout=(10, 600), allow_redirects=False,
            ) as response:
                if response.status_code != 200:
                    raise IngestionError(f"ClickHouse operation failed (HTTP {response.status_code}); query_id={query_id}")
                return response.content
        except requests.RequestException:
            # Do not expose request URLs, credentials, or server error payloads.
            raise IngestionError(f"ClickHouse transport failed; outcome unknown for query_id={query_id}") from None

    def insert(self, batch: pa.RecordBatch, *, table: str = STAGING) -> None:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*", table):
            raise IngestionError("Invalid staging relation")
        batch = transport_batch(batch)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, batch.schema) as writer:
            writer.write_batch(batch)
        columns = ", ".join(f"`{name}`" for name in batch.schema.names)
        self.execute(f"INSERT INTO {table} ({columns}) FORMAT ArrowStream", sink.getvalue().to_pybytes())

    def stats(self, source_id: str) -> dict[str, Any]:
        # source_id is strictly validated hex, not arbitrary SQL text.
        if not re.fullmatch(r"[0-9a-f]{64}", source_id):
            raise ValueError("Invalid checksum")
        result = self.execute(f"""SELECT count() AS rows,
            uniqExact(trip_row_id) AS unique_ids,
            uniqExact(source_row_number) AS unique_rows,
            min(source_row_number) AS minimum, max(source_row_number) AS maximum,
            countIf(source_file_id != '{source_id}') AS wrong_source,
            countIf(empty(source_file_id) OR empty(trip_row_id)
                OR trip_row_id != concat(source_file_id, ':', toString(source_row_number))) AS invalid_ids
            FROM {STAGING} FORMAT JSONEachRow""")
        return json.loads(result)

    def read_range(self, start: int, size: int) -> pa.Table:
        columns = ", ".join(f"`{name}`" for name in SOURCE_COLUMNS + TECHNICAL)
        data = self.execute(f"SELECT {columns} FROM {STAGING} "
                            f"WHERE source_row_number >= {start} AND source_row_number < {start + size} "
                            "ORDER BY source_row_number FORMAT ArrowStream")
        return pa.ipc.open_stream(data).read_all()


def validate_stats(stats: dict[str, Any], expected: int) -> None:
    target = {"rows": expected, "unique_ids": expected, "unique_rows": expected,
              "minimum": 0, "maximum": expected - 1, "wrong_source": 0, "invalid_ids": 0}
    if expected <= 0 or any(int(stats.get(key, -1)) != value for key, value in target.items()):
        raise IngestionError("Staging count, identity, or contiguous ordinal validation failed")


def compare_batch(expected: pa.RecordBatch, actual: pa.Table) -> None:
    if actual.num_rows != expected.num_rows or actual.column_names != expected.schema.names:
        raise IngestionError("Staging readback shape differs from source")
    for field, left in zip(expected.schema, expected.columns):
        right = actual[field.name].combine_chunks()
        if pa.types.is_dictionary(right.type):
            right = right.dictionary_decode()
        # Compare timestamp ticks, deliberately avoiding timezone conversion.
        if pa.types.is_timestamp(field.type):
            if not pa.types.is_timestamp(right.type) or right.type.unit != field.type.unit:
                raise IngestionError("Staging timestamp precision differs from source")
            left, right = left.cast(pa.int64()), right.cast(pa.int64())
        else:
            right = right.cast(field.type, safe=True)
        if not pc.is_null(left).equals(pc.is_null(right)):
            raise IngestionError(f"NULL positions differ for {field.name}")
        equal = pc.equal(left, right)
        if pa.types.is_floating(left.type):
            equal = pc.or_(equal, pc.and_(pc.is_nan(left), pc.is_nan(right)))
        if not pc.all(pc.fill_null(equal, True)).as_py():
            raise IngestionError(f"Source values differ for {field.name}")


def ingest(s3: Any, clickhouse: ClickHouse, batch_size: int, lock_path: Path) -> None:
    attempt_id = str(uuid.uuid4())
    with exclusive_attempt(lock_path), tempfile.TemporaryDirectory(prefix="mobility-ingest-") as tmp:
        LOG.info("Attempt %s: verifying Bronze source", attempt_id)
        manifest = read_manifest(s3, BUCKET, f"{PREFIX}/manifest.json", OBJECT)
        path = Path(tmp) / "source.parquet"
        download_verified(s3, BUCKET, OBJECT, manifest, path)
        with pq.ParquetFile(path) as parquet:
            verify_parquet(parquet, manifest)
            # Preflight timestamp compatibility before clearing staging.
            for field in parquet.schema_arrow:
                if pa.types.is_timestamp(field.type) and (field.type.unit != "us" or field.type.tz):
                    raise IngestionError("Source timestamp schema is incompatible with existing DDL")
            from src import publication_state
            publication_state.assert_no_pending()
            schema = json.loads(clickhouse.execute(f"DESCRIBE TABLE {STAGING} FORMAT JSON"))
            if any(field['name'] == 'source_month' for field in schema['data']):
                raise IngestionError('Migrated staging requires --dataset-manifest; legacy reset refused')
            LOG.info("Attempt %s: clearing staging only", attempt_id)
            active = clickhouse.execute("SELECT count() FROM system.processes "
                                        "WHERE startsWith(query_id, 'mobility-yellow-staging-') "
                                        "AND query_id != currentQueryID() FORMAT TSV")
            if int(active.strip()) != 0:
                raise IngestionError("A previous staging query is still active; wait and reconcile before retrying")
            clickhouse.execute(f"TRUNCATE TABLE {STAGING}")
            total = 0
            for batch in enriched_batches(parquet, manifest["sha256"], batch_size):
                clickhouse.insert(batch)
                total += batch.num_rows
                LOG.info("Attempt %s: staged %d/%d rows", attempt_id, total, manifest["row_count"])
            validate_stats(clickhouse.stats(manifest["sha256"]), manifest["row_count"])
            for batch in enriched_batches(parquet, manifest["sha256"], batch_size):
                start = batch.column(batch.schema.get_field_index("source_row_number"))[0].as_py()
                compare_batch(batch, clickhouse.read_range(start, batch.num_rows))
            validate_stats(clickhouse.stats(manifest["sha256"]), manifest["row_count"])
        LOG.info("Attempt %s: staging validated (%d rows); raw publication is disabled", attempt_id, total)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reset-staging", action="store_true", help="Authorize clearing the shared staging table")
    parser.add_argument("--batch-size", type=int, default=65536)
    parser.add_argument("--dataset-manifest", type=Path, help="Explicit reporting-month dataset for migrated v2 tables")
    args = parser.parse_args()
    if not args.reset_staging:
        parser.error("--reset-staging is required to authorize staging replacement")
    if not 1 <= args.batch_size <= 1_048_576:
        parser.error("--batch-size must be between 1 and 1048576")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(ROOT / ".env")
    try:
        s3 = boto3.client("s3", endpoint_url=os.getenv("MINIO_ENDPOINT_URL", "http://127.0.0.1:9000"),
                          aws_access_key_id=os.environ["MINIO_USER"],
                          aws_secret_access_key=os.environ["MINIO_PASSWORD"])
        if args.dataset_manifest:
            from src.publish_yellow_taxi import load_dataset, run
            from src.publication_state import STATE
            run(load_dataset(args.dataset_manifest), s3, ClickHouse(), STATE, stage=True, size=args.batch_size)
        else:
            ingest(s3, ClickHouse(), args.batch_size, ROOT / "data/locks/yellow_taxi_staging.lock")
    except Exception as exc:
        # SDK exceptions can contain endpoint details. Log only sanitized application errors.
        LOG.error("Ingestion failed: %s. Staging must not be published; restart exclusively from verified Bronze.",
                  str(exc) if isinstance(exc, IngestionError) else type(exc).__name__)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
