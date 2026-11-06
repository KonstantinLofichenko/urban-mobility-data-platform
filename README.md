# Urban Mobility Data Platform — Milestone 1 starter

Experimental, **not yet run on the target Mac**. January 2024 NYC TLC Yellow Taxi records, stored as immutable raw Parquet in MinIO and loaded to local ClickHouse with deterministic technical IDs.

## Requirements

- Apple Silicon Mac with Docker Desktop and Python 3.11+
- Internet access to TLC's public Parquet download
- Approximately 5–10 GB of free disk for M1 plus Docker images (measure actual use)

## Start

```bash
cp .env.example .env
# Edit .env and replace BOTH passwords
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose config
docker compose up -d
docker compose ps
python src/m1.py download
python src/m1.py inspect
python src/m1.py stage
python src/m1.py load
python src/m1.py verify
```

MinIO Console: http://localhost:9001 (credentials in .env)
ClickHouse HTTP: http://localhost:8123 (credentials in .env)

## Provenance and semantics

The downloaded file remains unchanged under `bronze/...`. The derived M1 file contains every source column plus `trip_id`, `source_file`, `source_row_number` (0-based), and `source_sha256`. `trip_id` combines the first 16 characters of file SHA-256 and a zero-based ordinal; it is a **technical record ID**, not a business identifier and not a cross-publication trip key. Source files may be revised: file checksums and generated IDs would change on a revised publication. An import manifest records source URL, file size, row count, schema and hashes.

M1 does not clean or reject anomalies. This is intentional; Spark-derived canonical Silver will be introduced in M3. The enriched `m1/` object is not called Silver.

## Caveats

- The ClickHouse `load` step truncates/replaces the single-month table. Do **not** use this script on a production database.
- MinIO and ClickHouse image tags and arm64 availability must be verified on the target machine before accepting M1.
- This is an initial lab: it does not yet implement partial-download recovery, resumable uploads, multi-month transactional replacement, complete schema drift management, authentication hardening, or parallelism.
- The example `.env` is intentionally invalid for secure deployment; do not commit real credentials.
- Check the actual source schema on `inspect`, then adjust if inference or field casing differs.
- The TLC may publish corrections. Keep the file hash/manifest as part of each run.

## Official references

- Data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Jan 2024: https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
- NYC Open Data FAQ: https://www.nyc.gov/opendata/get-started/FAQs
