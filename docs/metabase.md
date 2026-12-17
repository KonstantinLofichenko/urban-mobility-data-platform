# Metabase — local BI operation

M1.5 is deployed and the administrator/ClickHouse connection/dashboard setup is
complete. Metabase serves http://localhost:3000; **Yellow Taxi — Business Analytics**
is at http://localhost:3000/dashboard/2. All saved questions use graphical Query
Builder / MBQL. There are no native SQL dashboard questions.

## Services and lifecycle

Official images are pinned to `metabase/metabase:v0.65.6` and PostgreSQL major
`postgres:16`. The maintained ClickHouse driver is bundled; no external JAR is
required. Metabase supports the project's ClickHouse 26.8 server:
https://www.metabase.com/docs/latest/databases/connections/clickhouse

The existing Compose default network connects the services. Metabase publishes
only `127.0.0.1:3000`; PostgreSQL publishes no host port. Existing ClickHouse/MinIO
service definitions, mounts, ports and volumes are preserved. Their running MinIO
image historically differed from compose.yaml: do not use a broad stack-wide up
for BI maintenance or recreate existing data services without review.

From the repository root:

```sh
docker compose config -q
docker compose up -d --no-deps --no-recreate metabase-postgres metabase
docker compose ps
curl --fail http://localhost:3000/api/health
# Stop only BI services; keep metadata/data volumes:
docker compose stop metabase metabase-postgres
```

PostgreSQL health gates Metabase startup. `/api/health` reports application and
metadata-database readiness. Both services use restart=unless-stopped. First
startup or an approved upgrade can take several minutes. Never use down -v or
volume deletion to troubleshoot a failed startup.

## Environment, persistence and credentials

`.env.example` contains placeholders only. Keep actual credentials in ignored
`.env`, never in Git, printed resolved Compose output, shared logs or SQL files.
`METABASE_DB_PASSWORD` is the only new required Compose variable. It maps to
PostgreSQL POSTGRES_PASSWORD and Metabase MB_DB_PASS; database/user are metabase,
host metabase-postgres, port 5432, type postgres. Compose rejects an empty password.
Existing MinIO and ClickHouse environment variables remain unchanged.

PostgreSQL metadata persists in named volume `metabase_postgres_data` mounted at
`/var/lib/postgresql/data`. It stores users, saved MBQL questions, visualization
settings, dashboard tabs/cards/filter mappings and connection metadata—not taxi
trip data. Metabase is otherwise stateless. Changing `.env` alone does not rotate
an initialized PostgreSQL user's password. No administrator credentials are
required by Compose or included in the repository. For a fresh separate install,
create the initial administrator through the web setup with a unique password.

Dashboard definitions currently live in this PostgreSQL application database and
are **not version-controlled**. No dashboard JSON export/import scripts are
implemented or proposed for M1.5. Historical local automation/validation artifacts
under ignored data/ are not an export/import feature or a portable dashboard backup.

## ClickHouse connection and least privilege

In Admin > Databases, the configured ClickHouse connection uses:

| Setting | Value |
| --- | --- |
| Internal Docker host | clickhouse |
| HTTP port | 8123 |
| Target ClickHouse database/schema | mobility_dbt |
| User | mobility_bi_reader |
| Password | Separate BI password from ignored .env / approved secret store |
| SSL / SSH | Off for this local Docker connection |

The dedicated BI account was explicitly approved and provisioned. Its original Gold workload has SELECT
on these seven objects: dim_taxi_zone, agg_yellow_taxi_daily,
agg_yellow_taxi_hourly, agg_yellow_taxi_zone, vw_yellow_taxi_zone_analytics,
agg_yellow_taxi_quality_daily and agg_yellow_taxi_quality_reasons. The analytics
view's aggregate/dimension dependencies are included. `readonly=2` allows JDBC
session settings while SELECT-only grants prohibit writes. Do not reuse the
metadata-only mobility_mcp_reader or build/administrator credentials for BI.

`CLICKHOUSE_BI_USER` and `CLICKHOUSE_BI_PASSWORD` are optional local connection
references, not Metabase's PostgreSQL credentials and not consumed by Compose.
Reviewed provisioning SQL lives in `infra/clickhouse/sql/metabase-reader.sql` and
`metabase-quality-reader.sql`. The original user-creation SQL is a placeholder
review template, not an init mount; do not rerun it against the existing account.
Any future user/grant/password change needs explicit approval. No grants were
changed during final review. The live audit additionally found existing SELECT
grants on fct_yellow_taxi_trips and taxi_zone_lookup (nine total object grants),
broader than the original seven-object Gold-only scope. These were preserved,
not added or revoked. All 19 dashboard questions still read Gold only; Raw,
write and access-management checks remain denied. See the final-review security
finding before considering any separate privilege change.

## Schema sync and Query Builder editing

After an approved Gold schema change, open Admin > Databases > Urban Mobility
Analytics > **Sync database schema**. Wait for completion, then refresh the data
browser. Sync cannot create missing Gold objects or bypass missing SELECT grants.
Use scanning only when distinct filter values need refreshing; it is separate
from schema discovery. Routine dashboard edits do not require dbt rebuilds.

To add a card, use New > Question, select the permitted Gold table/view, and use
Filter, Summarize, Group by and Visualization. Save it into the existing Yellow
Taxi collection, then add that saved question to the appropriate dashboard tab.
To edit an existing card, open its saved question and use the graphical notebook
editor. Preserve its aggregation grain, weighted metrics and existing mappings.
Do not convert to SQL or duplicate the dbt quality policy in Metabase.

Average fare = Sum(total_fare_amount)/Sum(trip_count); average distance =
Sum(total_trip_distance)/Sum(trip_count). Percentage metrics use their own summed
numerator/denominator. Never average unweighted group averages/percentages.

## Dashboard and filter scope

| Tab | Data sources / cards | Compatible filters |
| --- | --- | --- |
| Overview | daily business KPIs and trip/amount trends | Reporting month, Pickup date |
| Demand Patterns | daily business and hourly demand; weekday averages | Reporting month, Pickup date |
| Geographic Analytics | zone analytics view: top zones, boroughs, performance table | Reporting month, Borough, Pickup zone |
| Data Quality | daily quality KPIs/trend/month comparison; reason table and supplementary count bars | See below |
| Historical Trends | monthly eligible trips, total amount, weighted amount/trip, calendar-normalized daily demand and two exclusion rates | History period — reporting months only |

M1.9 extended the verified dataset through December 2024 and added Historical
Trends to dashboard 2 (tab 16). Questions 59–61 use Query Builder / MBQL over the
existing daily business Gold model. M1.9.1 adds question 62 for average daily
demand and question 63 for strict/business exclusion rates; question 56 remains
on Data Quality and is no longer placed on Historical Trends.
History period is a Date Range widget mapped to `source_month` on all five history
charts. Each reporting month is stored as its first day: select June 1–December 31
for June–December, or clear the filter for all months. Charts stay grouped monthly.
The single-month Reporting month filter is disconnected from Historical Trends
and retained on the original four tabs. Pickup date, Borough, Pickup zone and
Quality reason do not apply to history. The shortened introduction leaves this
technical filter guidance here rather than occupying chart space.
Average daily demand divides monthly eligible trips by calendar days, including
29 for February 2024. The rate question aggregates business and quality Gold by
month separately before joining, avoiding daily-row multiplication. Strict rate
is `100 * strict_excluded / source`; business rate is
`100 * (source - eligible) / source`. Both use the complete source denominator.
Compact English display columns in Query Builder provide `Jan`–`Dec`, `Jan 15`,
`Mon`–`Sun` and `00:00`–`23:00` labels while retaining real dates/hours for filters
and chronological sorting. There is no timezone conversion or warehouse change.
The saved June-only filter on question 41 was removed with separate approval;
its SUM and number formatting are unchanged.
Five-chart checks passed for January–December and June–December; representative
filters on all four other tabs also passed. All tab and original placement IDs
are preserved. See [M1.9.1 verification and browser checks](m1.9.1-dashboard-improvements.md).
See the [full-year results and verification](m1.9-2024-completion.md).

Reporting month always maps to source_month, independently of anomalous pickup
dates. Pickup zone maps to zone_name and can include multiple IDs with the same
label. Geography is monthly; never map Pickup date to those cards. Borough and
Pickup zone must not change whole-population KPIs or quality metrics.

For Data Quality, Reporting month maps to all eight card placements. Pickup date
maps only to the first five daily-source cards (four KPIs plus daily trend), not
the whole-month valid/excluded comparison or monthly reason cards. Quality reason
maps only to the reason table and supplementary reason bars; it must not change
population denominators or business cards. Quality reason counts overlap; overall
excluded trips count each trip once if any of the eight stored flags is true.

**Daily Exclusion Rate — In-Month Pickups** additionally uses the MBQL custom filter:

```text
[Pickup Date] >= [Source Month]
AND [Pickup Date] < datetimeAdd([Source Month], 1, "month")
```

It groups by daily pickup_date and source_month, calculates
100*Sum(excluded_trips)/Sum(total_trips), and uses a labelled 0–100% Y-axis. Only
this trend excludes out-of-month pickups. The underlying Gold and monthly KPI
cards retain every source trip. The reason table is sorted by count descending;
percentages have two decimals. All seven original quality cards remain.

Geographic charts use descending horizontal bars, including Unknown/N/A/EWR.
The zone table uses descending trip count and en-US formatting (1,234.56), USD,
and miles. Its manually edited saved formatting is authoritative. Other user
text, card sizes, names, logic and visualization choices are preserved.
See [dashboard implementation history](m1.5-metabase-business-analytics.md) and
[quality contract/acceptance](m1.5-quality-analytics.md) for details.

## Backup, recovery and troubleshooting

Take a logical metadata backup using a unique private filename (do not overwrite
previous evidence). Example filename below must be changed for each backup:

```sh
mkdir -p data/backups/metabase
docker compose exec -T metabase-postgres pg_dump -U metabase -d metabase -Fc > data/backups/metabase/metabase-YYYYMMDD-HHMM.dump
```

Protect the dump and `.env`: metadata can contain sensitive connection details.
Back up before Metabase upgrades, which can migrate application tables. Keep
image version, PostgreSQL version and recovery credentials with the backup.
A recovery plan restores a verified dump into a separate approved PostgreSQL
instance/volume, checks compatibility, reconnects Metabase and validates users,
questions, mappings and results before switching. No restore, overwrite, credential
rotation, container recreation or volume deletion is authorized by this guide;
request approval for persistent-state changes. Restore/recreation durability has
not been rehearsed as part of this milestone.

For failures inspect docker compose ps, /api/health and redacted local logs. Review
logs privately before sharing. Use config -q, not the resolved config containing
passwords. Check PostgreSQL health, port 3000 conflicts, internal host/HTTP port,
and approved grants before considering schema sync. Do not restart ClickHouse or
MinIO as a BI troubleshooting step. Open saved /question/<id> URLs to see current
settings: /question#... links can embed older unsaved query/formatting snapshots.
