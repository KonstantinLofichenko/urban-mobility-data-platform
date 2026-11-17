import pyarrow as pa
import pyarrow.parquet as pq

parquet_path = (
    "data/raw/nyc_tlc/yellow/2024/"
    "yellow_tripdata_2024-01.parquet"
)
'''
parquet_file = pq.ParquetFile(parquet_path)

offset = 0

for i in range(parquet_file.num_row_groups):
    rows = parquet_file.metadata.row_group(i).num_rows

    print(
        f"Row group: {i}, "
        f"Rows: {rows:,}, "
        f"Start: {offset:,}, "
        f"End: {offset + rows - 1:,}"
    )

    offset += rows
'''
parquet_file = pq.ParquetFile(parquet_path)

# Use the verified SHA-256 from the Bronze manifest
source_file_id = (
    "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"
)

# Read the first row group, then select five records
table = parquet_file.read_row_group(0).slice(0, 5)

# Generate deterministic row numbers
row_numbers = list(range(5))

# Generate stable trip identifiers
trip_ids = [
    f"{source_file_id}:{row_number}"
    for row_number in row_numbers
]

# Append metadata columns
table = table.append_column(
    "source_file_id",
    pa.array([source_file_id] * 5, type=pa.string())
)

table = table.append_column(
    "source_row_number",
    pa.array(row_numbers, type=pa.uint64())
)

table = table.append_column(
    "trip_row_id",
    pa.array(trip_ids, type=pa.string())
)

print(
    table.select([
        "VendorID",
        "source_file_id",
        "source_row_number",
        "trip_row_id"
    ]).to_pandas().to_string(index=False)
)
