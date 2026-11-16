"""Offline ingestion tests; no services or credentials required."""
import hashlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingest_yellow_taxi import (
    IngestionError, SOURCE_COLUMNS, compare_batch, download_verified,
    enrich_batch, enriched_batches, exclusive_attempt, ingest, read_manifest,
    transport_batch, validate_stats, verify_parquet,
)

SOURCE_ID = "a" * 64


def manifest_for(path: Path) -> dict:
    with pq.ParquetFile(path) as parquet:
        return {
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "file_size_bytes": path.stat().st_size,
            "row_count": parquet.metadata.num_rows,
            "column_count": parquet.metadata.num_columns,
            "row_group_count": parquet.num_row_groups,
            "schema": [{"name": f.name, "type": str(f.type), "nullable": f.nullable}
                       for f in parquet.schema_arrow],
        }


class IdentifiersTest(unittest.TestCase):
    def test_row_groups_and_batch_sizes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.parquet"
            pq.write_table(pa.table({"value": range(11)}), path, row_group_size=4)
            for size in (1, 3, 7):
                with pq.ParquetFile(path) as parquet:
                    batches = list(enriched_batches(parquet, SOURCE_ID, size))
                self.assertTrue(all(batch.num_rows <= size for batch in batches))
                result = pa.Table.from_batches(batches).to_pydict()
                self.assertEqual(result["source_row_number"], list(range(11)))
                self.assertEqual(result["trip_row_id"], [f"{SOURCE_ID}:{i}" for i in range(11)])

    def test_january_group_boundaries_without_large_allocation(self):
        offset = 0
        for count in (1_048_576, 1_048_576, 867_472):
            row = enrich_batch(pa.record_batch({"x": [1]}), SOURCE_ID, offset + count - 1)
            self.assertEqual(row.to_pydict()["trip_row_id"], [f"{SOURCE_ID}:{offset + count - 1}"])
            offset += count
        self.assertEqual(offset, 2_964_624)

    def test_timestamp_ticks_and_nulls(self):
        batch = pa.record_batch([pa.array([-1, None, 1_704_067_200_123456], type=pa.timestamp("us")),
                                 pa.array([None, 1.5, float("nan")])], names=["time", "value"])
        enriched = enrich_batch(batch, SOURCE_ID, 0)
        transported = transport_batch(enriched)
        self.assertEqual(transported.column(0).cast(pa.int64()).to_pylist(), [-1, None, 1_704_067_200_123456])
        compare_batch(enriched, pa.Table.from_batches([transported]))
        bad = transported.set_column(1, "value", pa.array([0.0, 1.5, float("nan")]))
        with self.assertRaisesRegex(IngestionError, "NULL"):
            compare_batch(enriched, pa.Table.from_batches([bad]))
        shifted = transported.set_column(0, "time", pa.array([0, None, 1_704_067_200_123456], type=pa.timestamp("us", "UTC")))
        with self.assertRaisesRegex(IngestionError, "values"):
            compare_batch(enriched, pa.Table.from_batches([shifted]))


class ValidationTest(unittest.TestCase):
    def test_stats_reject_every_invariant(self):
        good = dict(rows=3, unique_ids=3, unique_rows=3, minimum=0, maximum=2, wrong_source=0, invalid_ids=0)
        validate_stats(good, 3)
        for name in good:
            with self.subTest(name=name), self.assertRaises(IngestionError):
                validate_stats({**good, name: good[name] + 1}, 3)

    def test_value_mismatch(self):
        expected = enrich_batch(pa.record_batch({"x": [1, 2]}), SOURCE_ID, 0)
        actual = pa.Table.from_batches([expected]).set_column(0, "x", pa.array([1, 3]))
        with self.assertRaises(IngestionError):
            compare_batch(expected, actual)

    def test_download_verification_and_close(self):
        body = Mock()
        body.iter_chunks.return_value = iter([b"ab", b"c"])
        s3 = Mock()
        s3.get_object.return_value = {"Body": body}
        manifest = {"sha256": hashlib.sha256(b"abc").hexdigest(), "file_size_bytes": 3}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source"
            download_verified(s3, "bucket", "key", manifest, path)
            self.assertEqual(path.read_bytes(), b"abc")
            body.iter_chunks.return_value = iter([b"bad"])
            with self.assertRaises(IngestionError):
                download_verified(s3, "bucket", "key", manifest, path)
        self.assertEqual(body.close.call_count, 2)

    def test_manifest_rejects_storage_mismatch(self):
        s3 = Mock()
        s3.get_object.return_value = {"Body": io.BytesIO(b'{"sha256":"bad"}')}
        with self.assertRaises(IngestionError):
            read_manifest(s3, "bucket", "manifest", "object")

    def test_lock_excludes_other_attempt(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "lock"
            with exclusive_attempt(path):
                with self.assertRaises(IngestionError), exclusive_attempt(path):
                    self.fail("must not acquire")
            with exclusive_attempt(path):
                pass

    def test_checksum_failure_never_clears_staging(self):
        import json
        s3, ch = Mock(), Mock()
        manifest = dict(sha256=SOURCE_ID, file_size_bytes=3, row_count=1, column_count=19,
                        row_group_count=1, storage={"bucket": "mobility-bronze",
                        "object_key": "nyc_tlc/yellow/year=2024/month=01/yellow_tripdata_2024-01.parquet"})
        body = Mock()
        body.iter_chunks.return_value = iter([b"bad"])
        s3.get_object.side_effect = [{"Body": io.BytesIO(json.dumps(manifest).encode())}, {"Body": body}]
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(IngestionError):
                ingest(s3, ch, 10, Path(directory) / "lock")
        ch.execute.assert_not_called()

    def test_manifest_schema_verification(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.parquet"
            pq.write_table(pa.table({name: [None] for name in SOURCE_COLUMNS}), path)
            manifest = manifest_for(path)
            with pq.ParquetFile(path) as parquet:
                verify_parquet(parquet, manifest)
                manifest["row_count"] += 1
                with self.assertRaises(IngestionError):
                    verify_parquet(parquet, manifest)

    def test_complete_staging_flow_and_validation_failure(self):
        import json
        from src.ingest_yellow_taxi import BUCKET, OBJECT, STAGING

        for corrupt in (False, True):
            with self.subTest(corrupt=corrupt), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "fixture.parquet"
                arrays = {}
                for name in SOURCE_COLUMNS:
                    if name.endswith("datetime"):
                        arrays[name] = pa.array([0, 1, 2, 3, 4], type=pa.timestamp("us"))
                    elif name == "store_and_fwd_flag":
                        arrays[name] = pa.array(["N", None, "Y", "N", "N"])
                    else:
                        arrays[name] = pa.array([1, None, 3, 4, 5], type=pa.int64())
                pq.write_table(pa.table(arrays), path, row_group_size=2)
                manifest = {**manifest_for(path), "storage": {"bucket": BUCKET, "object_key": OBJECT}}
                body = Mock()
                body.iter_chunks.return_value = iter([path.read_bytes()])
                s3, ch = Mock(), Mock()
                s3.get_object.side_effect = [{"Body": io.BytesIO(json.dumps(manifest).encode())}, {"Body": body}]
                staged = []
                ch.execute.side_effect = lambda sql: b'{"data":[]}' if sql.startswith("DESCRIBE") else b"0\n"
                ch.insert.side_effect = lambda batch: staged.append(transport_batch(batch))
                ch.stats.return_value = dict(rows=5, unique_ids=5, unique_rows=5, minimum=0,
                                             maximum=4, wrong_source=0, invalid_ids=0)

                def read_range(start, size):
                    table = pa.Table.from_batches(staged).slice(start, size)
                    if corrupt:
                        table = table.set_column(0, "VendorID", pa.array([999] * size))
                    return table

                ch.read_range.side_effect = read_range
                if corrupt:
                    with self.assertRaises(IngestionError):
                        ingest(s3, ch, 2, Path(directory) / "lock")
                else:
                    ingest(s3, ch, 2, Path(directory) / "lock")
                    self.assertEqual(sum(batch.num_rows for batch in staged), 5)
                self.assertEqual(ch.execute.call_count, 3)
                self.assertEqual(ch.execute.call_args.args, (f"TRUNCATE TABLE {STAGING}",))
                self.assertTrue(all("yellow_taxi_raw " not in call.args[0] for call in ch.execute.call_args_list))


if __name__ == "__main__":
    unittest.main()
