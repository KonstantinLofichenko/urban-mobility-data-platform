# M1.3 — dbt Silver layer

The implemented pipeline is `stg_yellow_taxi` → `int_yellow_taxi_quality` →
`fct_yellow_taxi_trips`, sourced from M1.2's existing
`mobility.yellow_taxi_raw`. Staging and intermediate are views; Silver is a
monthly incremental MergeTree table using `insert_overwrite`. Anomalies remain
present and receive quality flags. Initial creation and incremental runs require
a validated `processing_month` supplied by the
[guarded launcher](../docs/m1.4-silver-safeguards.md); full refresh is disabled.
The launcher checks the existing Raw ledger/nonempty partition before dbt and
validates Silver afterward. Direct main-model runs require its per-run marker. The code change alone
does not authorize a live run: follow the
[M1.4 shadow migration and monthly runbook](../docs/m1.4-incremental-silver.md).

See [pipeline and field definitions](../docs/m1.3-silver-layer.md) and the
[acceptance review](../docs/m1.3-acceptance-review.md) for exact metric/flag
semantics, observed test results, reconciliation and limitations. M1.2 ingestion
and publication remain separate. This documentation review did not build models
or change raw data.

See the [M1.4 final acceptance and cleanup record](../docs/m1.4-closeout.md)
for the verified guarded live run and final Git scope.

## Layout

| Directory | Intended future purpose |
| --- | --- |
| `models/staging/` | Source definition and pass-through staging view |
| `models/intermediate/` | Quality metrics and flags view |
| `models/silver/` | Materialized Silver trips table |
| `models/gold/` | Future analytical models |
| `macros/` | Reusable SQL/Jinja macros |
| `seeds/` | Reviewed static reference data |
| `snapshots/` | Future snapshot definitions |
| `tests/` | Seven singular SQL data tests |

Empty future-use directories retain `.gitkeep` so Git preserves their layout.
No `packages.yml` is needed: there are no external dbt macro packages.
Python adapter dependencies belong in the repository's `requirements.txt`.

## Install

Use Python 3.12, as for M1.2. From the repository root:

```sh
uv venv --python 3.12 .venv-dbt
uv pip install --python .venv-dbt/bin/python -r requirements.txt
.venv-dbt/bin/dbt --version
cp dbt/profiles.yml.example dbt/profiles.yml
```

The separate environment avoids changing a working ingestion environment.
The existing pip workflow also works with `python -m pip install -r requirements.txt`.
dbt-core uses the 1.11 minor release and dbt-clickhouse uses 1.10.3 or a later
1.10 patch; requirements use bounded ranges, matching this repository's approach
rather than a new lockfile. Adapter and Core version numbers need not match.

## Connection settings

The example profile contains only environment references and nonsecret defaults.
Local `profiles.yml`, environments, logs, packages and target artifacts are ignored.
Do not put real passwords in the example or commit a personal profile.

| Environment variable | Default / meaning |
| --- | --- |
| `CLICKHOUSE_HOST` | `127.0.0.1` — hostname without a scheme |
| `CLICKHOUSE_PORT` | `8123` — Compose HTTP port |
| `CLICKHOUSE_USER` | Required; existing M1.2 username variable |
| `DBT_ENV_SECRET_CLICKHOUSE_PASSWORD` | Required; dbt-redacted password |
| `CLICKHOUSE_DBT_SCHEMA` | `mobility_dbt` — future model destination |
| `CLICKHOUSE_SECURE` | `false`; set `true` for HTTPS and choose its port |

Set variables in your shell or secret manager. dbt does not load the root `.env`
automatically. To use the existing trusted local `.env` without persisting shell
changes, run dbt inside a subshell from the repository root:

```sh
(
  source .env
  export CLICKHOUSE_USER
  export DBT_ENV_SECRET_CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:?Missing CLICKHOUSE_PASSWORD}"
  .venv-dbt/bin/dbt parse --project-dir dbt --profiles-dir dbt --no-partial-parse
  .venv-dbt/bin/dbt test --project-dir dbt --profiles-dir dbt
)
```

Only source a file you trust as shell code. Environment-based host, port, schema
and TLS overrides must also be exported if supplied in that file. Existing shell
credentials may be exported directly instead of loading `.env`.

The secret-prefixed variable lets dbt redact the password from its logs.
Do not paste passwords into commands or shared logs. MinIO credentials are not
used by dbt. The profile uses HTTP, with TLS verification enabled when HTTPS is
selected. `CLICKHOUSE_URL` from M1.2 is not consumed by this profile; set host,
port and TLS separately.

For ClickHouse, dbt's `schema` denotes a ClickHouse database. The source definition
explicitly uses `schema: mobility`, independent of the future output database.
Models reference `{{ source('mobility', 'yellow_taxi_raw') }}`.
Model materializations are defined in SQL. No custom schema macros or creation
hooks are configured. Do not use the M1.2 raw database as the future model destination.

## Commands

Run from the repository root after exporting profile variables:

```sh
# Offline: render and validate configuration; no ClickHouse connection.
.venv-dbt/bin/dbt parse --project-dir dbt --profiles-dir dbt --no-partial-parse

# Offline: list the declared source; no data query.
.venv-dbt/bin/dbt ls --project-dir dbt --profiles-dir dbt --resource-type source
```

For completely offline checking, supply dummy user/password values rather than
real credentials. The parse still needs a renderable profile. Both commands
write ignored local artifacts, not database tables. Anonymous usage statistics
are disabled in `dbt_project.yml`.

An optional connection check against the existing `mobility` database:

```sh
CLICKHOUSE_DBT_SCHEMA=mobility .venv-dbt/bin/dbt debug --project-dir dbt --profiles-dir dbt
```

This temporary schema override avoids requiring the future `mobility_dbt`
database to exist; do not reuse it for transformations. Run debug only when you
intend to contact ClickHouse. The adapter can ensure the target database exists and create/exchange/drop
uniquely named scratch tables to probe EXCHANGE support. Consequently debug and
test are not strictly SELECT-only adapter operations. No grants are configured
by this project.
Successful parse/listing does not prove connectivity, permissions, source-table
existence, or live schema compatibility.

The full existing suite is:

```sh
.venv-dbt/bin/dbt test --project-dir dbt --profiles-dir dbt
```

It runs three schema tests and seven singular SQL tests against existing
relations; it does not refresh models. Source and Silver must already exist.
No hooks or persisted failure tables are configured. Global reconciliation requires
all upstream months in Silver. See the acceptance review
for all checks and their coverage limits.

`dbt run` and `dbt build` with the same project/profile arguments execute model
materializations and can replace views/tables. Use them only as a separately
authorized build operation coordinated with M1.2 publication. `dbt seed` and
`dbt snapshot` also write data. None was run for the documentation/acceptance
review. `dbt deps` is unnecessary until packages are introduced.

## References

- [ClickHouse adapter installation](https://github.com/ClickHouse/dbt-clickhouse#installation)
- [ClickHouse profile configuration and schema mapping](https://clickhouse.com/docs/integrations/dbt/features-and-configurations)
- [dbt environment variables and secret redaction](https://docs.getdbt.com/reference/dbt-jinja-functions/env_var)
