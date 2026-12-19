# Urban Mobility Data Platform

**English** · [Русский](README_RU.md)

[![CI](https://github.com/KonstantinLofichenko/urban-mobility-data-platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/KonstantinLofichenko/urban-mobility-data-platform/actions/workflows/ci.yml)

A Data Engineering portfolio project that turns monthly NYC Yellow Taxi Parquet
files into reconciled business and data-quality analytics. Built and validated in
a **local Docker environment**, with a working manual Airflow pipeline and an
existing Metabase dashboard.

Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

**41.17M source records · full year (January–December 2024) · Python / SQL / Airflow /
ClickHouse / dbt / PostgreSQL / MinIO / Metabase**

| Verified result | January–December 2024 |
| --- | ---: |
| Source records retained in Raw and Silver | **41,169,720** |
| Business-eligible trips | **39,700,540** |
| Strict quality-valid trips | **36,005,420** |
| Total amount for business-eligible trips | **$1,136,896,937.16** |
| Business Gold reconciliation | Exact trip totals; revenue within **$0.01** of Silver per month |

Figures are backed by the [full-year reconciliation report](docs/guides/m1.9-2024-completion.md).
The [five-month analytics review](docs/guides/m1.7-analytics-review.md) and
[executed SQL evidence](docs/sql/m1.7-analytics-review.sql) preserve the earlier analysis. Trip amount is the
source `total_amount`, not company profit. This project demonstrates implemented
local engineering workflows; it does not claim production deployment experience.

## Architecture

```mermaid
flowchart LR
    TLC["NYC TLC monthly Parquet"] --> Download["Python download + SHA-256"]
    Download -->|approved publication| Bronze["Bronze: MinIO files + manifests"]
    Bronze --> Raw["Raw: ClickHouse monthly partitions"]
    Raw --> Silver["Silver: dbt trips + quality flags"]
    Silver --> Business["Gold: daily / hourly / pickup-zone"]
    Silver --> Quality["Gold: quality daily / reasons"]
    Business --> BI["Metabase: existing five-tab dashboard"]
    Quality --> BI
    Airflow["Airflow: manual runs"] --> Runner["Linux publication-runner"]
    PG["PostgreSQL: publication history + locks"] -.-> Runner
    Runner -.-> Download
    Runner -.-> Raw
    Runner -.-> Silver
    Runner -.-> Business
    Runner -.-> Quality
```

Airflow executes **download → source check → Bronze/Raw → Silver → parallel business
and quality Gold → final validation**. A separate preparation run generates the
publication plan; processing requires the operator to approve its exact manifest
SHA-256 in a subsequent run. PostgreSQL coordinates Raw/Silver publication and
records operations; Gold shares source locks without introducing another ledger.

| Technology | Implemented role |
| --- | --- |
| Python, requests, PyArrow | Streaming downloads, full Parquet validation, checksums and source/readback comparison |
| MinIO, Parquet | Persistent Bronze source files and manifests |
| ClickHouse, SQL | Partitioned warehouse, validation queries and analytical aggregations |
| dbt Core + ClickHouse adapter | Silver models and monthly incremental Gold partition replacement |
| PostgreSQL, Psycopg | Publication state, operation reservations and advisory locks |
| Apache Airflow, Docker Compose | Manual orchestration; existing Linux runner image pinned by immutable ID |
| Metabase | Business and quality analytics through saved Query Builder questions |

## Engineering work demonstrated

- **Safe ingestion and replay:** reuse valid downloads, publish through validated
  staging, detect identical sources and verify Raw before reporting a skip.
- **Traceable publication:** canonical manifests, checksums, recorded query IDs,
  explicit approval, operation state transitions and reconciliation after uncertainty.
- **Complete-month transformations:** `insert_overwrite` partitions by
  `source_month`, guarded Silver processing, and checks for changes to unrelated months.
- **Data integrity:** Raw/Silver counts and identifiers, full-row source/readback
  checks, business daily/hourly/zone totals and strict quality reconciliation.
- **Operational boundaries:** separate workload identities, task-scoped Gold
  credentials, manual scheduling, zero automatic retries and documented recovery.
  The scheduler's Docker socket is an explicit local-development trust boundary.

See the [end-to-end runbook](docs/guides/m1.6.6-airflow-end-to-end.md),
[publication contracts](docs/guides/m1.6-postgres-coordinator.md) and
[Silver safeguards](docs/guides/m1.4-silver-safeguards.md).

## ClickHouse performance case study

Gold pre-aggregation was **3.7×–9.3× faster** than Silver for the measured monthly
and annual totals, and **6.0× faster** for May JFK pickups. A separate physical
projection on an isolated May copy improved a trip-level query from **17 ms to
6 ms (2.83×)**, with **94.3% fewer rows scanned** and **6.69% additional storage**.
These are local measurements, not production latency guarantees. Gold stores
aggregates; the projection keeps selected trip-level columns in another sort order.
It was **not deployed to production Silver**: the existing dashboard already uses Gold.

See the [English optimization report](docs/performance/clickhouse-optimization.md),
[Russian report](docs/performance/clickhouse-optimization.ru.md) and shared
[SQL examples](docs/sql/m2.0-clickhouse-readonly.sql).

## Two quality definitions, one retained source population

Silver retains **every source trip** and eight quality flags: invalid duration,
zero/extreme distance, suspicious speed, missing passenger count, negative fare,
negative total, and pickup outside the source month.

| Population | Rule | Use |
| --- | --- | --- |
| Business-eligible | All non-passenger quality checks pass; missing passenger count alone is allowed | Business trip, amount, fare and distance metrics |
| Strict quality-valid | None of the eight flags is set | Quality reporting |

There are **3,695,120** business-eligible trips that fail only the passenger-count
requirement. Distinct excluded trips are counted once; per-reason counts overlap
and must not be added together. Quality KPIs retain anomalous pickup dates, while
the labelled in-month quality trend deliberately excludes out-of-month dates.

## Selected full-year findings

- October has the highest monthly business demand: **3,681,369 eligible trips**
  and **$108,154,584.82** in total trip amount; August has the lowest eligible
  volume at **2,866,688**. These observations do not establish seasonality or causes.
- December exceeds January by **22.64%** in eligible trips and **31.80%** in
  total trip amount. Amount per eligible trip rises from **$27.33 to $29.37**.
- Calendar-normalized demand peaks in October at **118,753.84 eligible trips/day**.
  February averages **100,030.72** over **29 calendar days**; comparisons use
  calendar days rather than the number of dates with records.
- Full-year strict-quality exclusion is **12.54%**, versus **3.57%** business
  exclusion. The **3,695,120-trip** difference is eligible for business analytics
  but fails the passenger-count requirement of strict quality.

These are descriptive findings, not causal explanations or statistical-significance
claims. Monthly values and reconciliation are in the
[full-year report](docs/guides/m1.9-2024-completion.md); calendar-demand and exclusion-rate
calculations have [independent SQL evidence](docs/sql/m1.9.1-dashboard-validation.sql).

## Metabase dashboard

The existing **Yellow Taxi — Business Analytics** dashboard contains five tabs,
24 saved questions and 25 chart placements. **Historical Trends** compares all
12 reporting months using Query Builder questions and existing Gold aggregates.
Its five charts passed full-year and June–December filter checks. The earlier
January–May review verified all 100 reporting-month/card combinations.

The first four screenshots show **December 2024**; Historical Trends shows
**June–December 2024**. Both language versions use the same five PNG files.

### Overview

Business-eligible KPIs and daily trends — December 2024.

![Metabase Overview — December 2024](docs/images/metabase-overview.png)

### Demand Patterns

Hourly distribution, daily trends and average daily trips by weekday — December 2024.

![Metabase Demand Patterns — December 2024](docs/images/metabase-demand.png)

### Geographic Analytics

Pickup zones, boroughs and zone performance — December 2024.

![Metabase Geographic Analytics — December 2024](docs/images/metabase-geography.png)

### Data Quality

Source totals and strict quality validity — December 2024. The reason table and bars
are filtered to missing passenger count; monthly KPIs retain all source trips.

![Metabase Data Quality — December 2024](docs/images/metabase-quality.png)

### Historical Trends

Monthly demand, trip amounts, average daily trips and quality exclusion rates — June–December 2024.

![Metabase Historical Trends — June–December 2024](docs/images/metabase-history.png)

## Run locally

Requires Docker / Docker Compose and Python 3.12 for host-side Python workflows.
Data, secrets, database state and dashboard definitions are not bundled with a
fresh clone. Dashboard definitions persist in Metabase's PostgreSQL database.

For a new checkout, copy `.env.example` to an ignored `.env` **only if `.env` does
not already exist**, and supply your own private credentials. Install the existing
Python dependencies if using host-side tooling:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

Follow the documented [Airflow/bootstrap setup](docs/guides/m1.6-airflow.md),
[PostgreSQL provisioning](docs/guides/m1.6-postgres-provisioning.md) and
[restricted-account configuration](docs/guides/m1.6.2c-processing-account-setup.md).
These include explicit initialization/activation boundaries; the example environment
starts with publication processing disabled. Historical milestone reports record
their state at the time; the current processing workflow is the end-to-end runbook.
Do not use the legacy SQLite load commands after PostgreSQL cutover.

On an **already configured stack**, preserve existing service state:

```sh
docker compose config -q
docker compose up -d --no-deps --no-recreate metabase-postgres metabase
```

Local UIs: [Airflow](http://localhost:8080) and
[Metabase dashboard](http://localhost:3000/dashboard/2); these are local addresses,
not public demo links. Use the Airflow UI for preparation and separately approved
processing as described in the [current runbook](docs/guides/m1.6.6-airflow-end-to-end.md).
Keep the DAG paused outside manual runs. After rebuilding the runner, use the
[one-command image update](docs/guides/m1.6.7-runner-image-updates.md) while the DAG is idle:

```sh
./scripts/rebuild-publication-runner.py
```

## CI and controlled delivery

GitHub Actions checks Python syntax, focused correctness lint, existing synthetic
and disposable-PostgreSQL tests, the real Airflow DAG import, offline dbt parsing,
a documented SQLFluff model scope, Compose configuration and the publication-runner
image build. Hosted runners receive no local platform credentials or datasets.

For equivalent local checks, use a clean checkout and Python 3.12:

```sh
python3.12 -m venv .venv-ci
.venv-ci/bin/python -m pip install -r requirements-ci.txt
.venv-ci/bin/python -m pytest -q tests --ignore=tests/mcp --ignore=tests/airflow/test_monthly_dag.py
```

Docker Compose must be installed; PostgreSQL tests start only disposable test
databases. The [CI guide](docs/guides/m2.1-ci-cd.md) includes the remaining commands,
SQL/dbt limitations and checks that still require an authorized local environment.

**CI** validates changes. Explicit `vMAJOR.MINOR.PATCH` tags also validate a versioned
image build. **Image delivery** to GHCR is not enabled; built images are temporary
runner-local outputs. **Deployment** remains a separate manual local operation
using the existing image-update script. CI never deploys to the Mac or processes data.
The main-branch badge becomes available after this workflow is merged.

## Documentation and limits

- [Five-month KPI review](docs/guides/m1.7-analytics-review.md) and [SQL evidence](docs/sql/m1.7-analytics-review.sql)
- [Airflow preparation, processing and recovery](docs/guides/m1.6.6-airflow-end-to-end.md)
- [Gold business models](docs/guides/m1.5-gold.md) and [quality analytics](docs/guides/m1.5-quality-analytics.md)
- [Metabase setup, filter scopes and persistence](docs/guides/metabase.md)
- [Metadata-only ClickHouse MCP](docs/guides/clickhouse-mcp.md)
- [Focused runtime tests](tests/test_airflow_pipeline.py) and [Gold reconciliation tests](tests/test_gold_pipeline.py)

Gold model updates are not one transaction across all aggregates. Empty eligible
months need explicit reconciliation; an empty result does not guarantee old
partitions are cleared. Failed or uncertain work requires inspection before a
manual retry. This is a local batch-processing portfolio, without production SLA,
streaming, high-availability or automated disaster-recovery claims.
