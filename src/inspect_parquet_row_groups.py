import pyarrow.parquet as pq

parquet_path = (
    "data/raw/nyc_tlc/yellow/2024/"
    "yellow_tripdata_2024-01.parquet"
)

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
