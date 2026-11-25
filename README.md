# Urban Mobility Data Platform

Data flow: **Bronze (MinIO) → Raw (ClickHouse) → Silver (dbt) → Gold (dbt) → Metabase**.
M1.5 — Gold Analytics Layer and Metabase BI Dashboard is complete for January and
February 2024. M1.6.1 adds a validated Airflow placeholder skeleton.

## Implemented pipeline

- Bronze preserves source Parquet and manifests; controlled publication loads
  partitioned Raw in ClickHouse. See the [publication/recovery runbook](docs/m1.2-publication.md).
- Silver retains every source trip and all eight quality flags. Guarded monthly
  processing and acceptance are described in the [M1.4 closeout](docs/m1.4-closeout.md).
- Gold provides the taxi-zone dimension, daily/hourly/pickup-zone business
  aggregates, a zone presentation view, and daily/monthly-reason quality aggregates.
  Business metrics use trips with no quality flags. Quality metrics retain all
  trips; a trip is excluded once even when its individual reason counts overlap.
- Metabase provides **Yellow Taxi — Business Analytics** with Overview, Demand
  Patterns, Geographic Analytics and Data Quality tabs. All saved questions are
  editable through the graphical Query Builder (MBQL), with no native SQL questions.

| Reporting month | Source trips | Valid trips | Excluded trips |
| --- | ---: | ---: | ---: |
| January 2024 | 2,964,624 | 2,753,761 | 210,863 |
| February 2024 | 3,007,526 | 2,751,996 | 255,530 |
| Combined | 5,972,150 | 5,505,757 | 466,393 |

Deployment and both monthly replay checks are accepted. See the
[M1.5 final review](docs/m1.5-closeout.md), [business Gold contract](docs/m1.5-gold.md),
[business deployment evidence](docs/m1.5-gold-deployment-acceptance.md), and
[quality analytics acceptance](docs/m1.5-quality-analytics.md).

## Local BI operation

Requires Docker Desktop and the existing configured ClickHouse/MinIO stack;
Python 3.12 and the repository requirements support the dbt/test workflows.
Keep real credentials in ignored `.env`; `.env.example` contains placeholders.
Do not overwrite an existing `.env` with the example.

```sh
docker compose config -q
docker compose up -d --no-deps --no-recreate metabase-postgres metabase
# Stop only BI; preserve application metadata and existing data services:
docker compose stop metabase metabase-postgres
```

Metabase: http://localhost:3000. Dashboard: http://localhost:3000/dashboard/2.
[Setup, Query Builder editing, filters, synchronization and backup/recovery](docs/metabase.md)
are documented separately. Existing ClickHouse and MinIO services must not be
recreated by a broad stack update without review. Metadata-only MCP uses its own
account; see the [MCP guide](docs/clickhouse-mcp.md).

## Operational limits

Gold uses complete-month `insert_overwrite` partitions keyed by `source_month`.
Updates across aggregate models are not transactional as a group. Empty valid-trip
months need special handling; do not assume an empty replacement clears old data.
Keep source writers stable and use explicit approved model/month selections.
Dashboard definitions currently live in persistent Metabase PostgreSQL and are
not version-controlled. Back up that application database; JSON export/import
scripts are intentionally out of scope. Pipeline orchestration remains M1.6 work.

## Load a local monthly Yellow Taxi file

```sh
uv run --no-project python -m src.load_yellow_taxi --source-file yellow_tripdata_2024-02.parquet --dry-run
# After reviewing the plan, execute manually and confirm the displayed digest:
uv run --no-project python -m src.load_yellow_taxi --source-file yellow_tripdata_2024-02.parquet
```

The command handles SHA-256, immutable MinIO Bronze upload, manifests, validated
staging, monthly Raw publication and ledger completion. Existing connection and
coordinator configuration is reused. `--force` requests reprocessing but retains
explicit publication approval and recovery guards. See the
[single-command ingestion guide](docs/load-yellow-taxi.md) for prerequisites,
idempotency, noninteractive approval and recovery. The February CLI load was
previously reported successful; this review does not rerun live ingestion.


## M1.6.1 — Airflow skeleton

An optional `orchestration` Compose profile defines pinned Airflow 3 API,
scheduler/LocalExecutor and DAG-processor services. The manual-only
`yellow_taxi_monthly_pipeline` has six log-only tasks; it does not invoke ingestion,
dbt or data modification. Existing default services remain unchanged. See the
[Airflow setup, approval boundary and safe validation guide](docs/m1.6-airflow.md).
The dedicated PostgreSQL database/role was provisioned after approval. The manual
February 2024 run passed all six tasks; logs and history survived an Airflow restart.
UI: http://localhost:8080, user `airflow_admin`; password is in ignored `.env`
under `AIRFLOW_ADMIN_PASSWORD`. Real pipeline integration remains future work.
