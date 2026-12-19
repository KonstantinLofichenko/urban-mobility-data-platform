# M2.0 — ClickHouse performance optimization

**English** · [Русский](clickhouse-optimization.ru.md)

**Decision:** keep the existing Gold aggregates for dashboard queries. The
pickup-zone projection worked on an isolated May table, but it is **not deployed
to production Silver**. It is a candidate for frequent selective trip-level queries,
subject to evidence from a real workload.

## Evidence and scope

The operator supplied the completed, manually verified DBeaver/ClickHouse results
below. This documentation task does not rerun those benchmarks or execute DDL,
data writes, materialization or cleanup. Source column metadata was checked through
the existing read-only MCP. The repository's ClickHouse image is pinned to
`26.8.36.3`; the original machine, cache state, exact session settings and individual
timings are not recorded in the supplied summary. Do not infer them from CI or
from the current environment.

The SQL files are reproducible examples reconstructed from the current schema,
not an archived transcript of the historical sessions:

- [Read-only inspection, query pairs, plans, metrics and reconciliation](../sql/m2.0-clickhouse-readonly.sql)
- [Separate experimental DDL/data writes and commented optional cleanup](../sql/m2.0-clickhouse-experiment.sql)

Both files have English and Russian comments and are shared by both report
versions. Execute individual statements only. System diagnostics may require an
already authorized account; permission failures do not justify switching to an
administrator or changing grants. No account or permission changes are included.

## Silver versus Gold

| Workload | Silver median | Gold median | Speedup |
| --- | ---: | ---: | ---: |
| May 2024 aggregation | 11 ms | 3 ms | 3.7× |
| Full-year 2024 aggregation | 28 ms | 3 ms | 9.3× |
| May 2024 JFK pickup analysis | 12 ms | 2 ms | 6.0× |

Speedup is Silver median / Gold median: `11/3`, `28/3`, `12/2`.
Gold already stores business-eligible counts and summed trip amounts at daily,
hourly and pickup-zone grains. It avoids repeatedly filtering and aggregating
millions of Silver rows. A `source_month` filter permits monthly partition pruning;
the full-year query still benefits from pre-aggregation across all 12 months.

The examples use the actual columns: Silver `PULocationID` and `total_amount`;
zone Gold `pickup_location_id`, `trip_count`, `total_revenue`. Gold's
`total_revenue` is summed source trip amount, not profit. Query pairs Q2–Q4 use
the same business population. This is separate from changing the physical layout
of trip-level Silver data with a projection.

## Why a pickup-zone skipping index would help little

| May 2024 Silver measurement | Result |
| --- | ---: |
| Total records | 3,723,833 |
| JFK pickup zone | `PULocationID = 132` |
| All JFK pickup records | 167,546 |
| JFK share | 4.5% |
| Distinct pickup zones | 258 |
| Granules investigated | 456 |
| Granules containing JFK records | 456 (100%) |

`167,546 / 3,723,833 × 100 = 4.4993%`, rounded to 4.5%.
Low row selectivity does not guarantee effective skipping. In the investigated
layout every granule contains JFK rows, so a conventional granule-level skipping
index cannot rule any of them out for this predicate. A Bloom filter's absence
test would not help when the value is genuinely present everywhere; a min/max
range would also retain those granules. This is workload-specific evidence, not
a rejection of skipping indexes in general.

Q6 maps `_part_offset` to actual `mergeTreeIndex` mark boundaries using explicit
subquery aliases and an ASOF join. It handles adaptive granularity rather than
assuming every granule has 8,192 rows. Investigate an idle table: merges change
part identities and granule counts, so a later run need not reproduce 456.
See the [primary-index guide](https://clickhouse.com/docs/guides/clickhouse/data-modelling/sparse-primary-indexes)
and [mergeTreeIndex reference](https://clickhouse.com/docs/sql-reference/table-functions/mergeTreeIndex).

## Isolated projection experiment

The full May copy, `mobility_dbt.m20_silver_may_experiment`, contains **3,723,833**
records. The original Silver sorting key is:

```sql
ORDER BY (source_month, trip_row_id)
```

The materialized `prj_pickup_zone` projection uses:

```sql
ORDER BY (source_month, PULocationID)
```

It stores `source_month`, `PULocationID`, `total_amount` and the seven business
quality flags required by this query. It does not duplicate unrelated trip columns.
ClickHouse automatically selected it without changing the table named in the query.
The supplied `EXPLAIN indexes = 1` excerpt was:

```text
ReadFromMergeTree (prj_pickup_zone)

PrimaryKey:
  source_month
  PULocationID

Granules: 26/456
```

This changes locality: records for a pickup zone are grouped together, allowing
the primary index to select a small range. The full projection definition is in
W2; Q7 checks its use rather than forcing it. Read the
[projection example](https://clickhouse.com/docs/get-started/quickstarts/create-your-first-projection)
and [EXPLAIN reference](https://clickhouse.com/docs/sql-reference/statements/explain).

## Before and after

The same isolated-table query ran three times before and three times after
projection creation/materialization. This is a separate baseline from the
12 ms production-Silver versus 2 ms Gold JFK comparison above.

| Metric | Before | After |
| --- | ---: | ---: |
| Query duration, median | 17 ms | 6 ms |
| Rows read | 3,723,833 | 212,992 |
| Data read | 50.33 MiB | 2.87 MiB |
| Peak memory, median | 12.25 MiB | 6.42 MiB |
| Selected granules | 456 | 26 |

| Calculation | Result |
| --- | ---: |
| Speedup: `17 / 6` | **2.83×** |
| Fewer rows: `(1 - 212992 / 3723833) × 100` | **94.3%** |
| Fewer granules: `(1 - 26 / 456) × 100` | **94.3%** |
| Lower median peak memory: `(1 - 6.42 / 12.25) × 100` | **47.6%** |

Selected rows exceed matching JFK rows because reads occur at granule boundaries
and the business predicate excludes further trips. `read_bytes` measures query
data read, not compressed disk footprint. MiB means 1,048,576 bytes.

Three local executions are not a rigorous production benchmark. Millisecond
timings vary with caches, scheduling, threads and background work. There is no
claim of statistical significance or production latency. The reduced rows/granules
and selected projection are stronger mechanism evidence than a single timing.

For a future approved reproduction: create/populate the copy once (W1), verify
count/unique IDs/month, record Q7 and three Q8 executions, then add/materialize
W2–W3, inspect Q7 again and run Q9 three times. Use labels `-1`, `-2`, `-3` and a
fresh session prefix throughout Q8–Q10. The new templates disable the query result
cache and keep settings identical across phases; those settings are not claimed
for the historical run. Record server/session configuration and part layout.
Let logs flush normally; require exactly three successful, uniquely labelled
`QueryFinish` entries per phase before calculating medians. Preserve raw metrics;
do not mix repetitions of separate sessions.

## Storage and correctness

| Component | Size |
| --- | ---: |
| Base experimental table | 199.48 MiB |
| Projection | 13.34 MiB |
| Total | 212.82 MiB |
| Additional storage / base | **6.69%** |

`199.48 + 13.34 = 212.82`; `13.34 / 199.48 × 100 = 6.6874%`, rounded to 6.69%.
Q11 reads active parts only. Parent `system.parts.bytes_on_disk` already includes
projection files: subtract summed `system.projection_parts.bytes_on_disk` to
recover the base size, rather than adding the projection twice. The reported
overhead assumes this single projection; Q11 exposes projection names for review.
See the [storage example](https://clickhouse.com/docs/get-started/quickstarts/create-your-first-projection)
and [projection-parts reference](https://clickhouse.com/docs/operations/system-tables/projection_parts).

| Reconciliation | Original | Optimized | Check |
| --- | ---: | ---: | --- |
| Business-eligible JFK trips | 157,805 | 157,805 | PASS |
| Total trip amount | $13,105,197.18 | $13,105,197.18 | PASS |

**167,546** is every JFK pickup; **157,805** is the business-eligible subset.
The predicate excludes invalid duration, zero/extreme distance, suspicious speed,
negative fare/total and pickup outside the source month. Missing passenger count
alone is allowed. Strict quality validity includes that eighth condition and is
a different population. Q12 checks exact trip counts, the expected cent-rounded
amount and a difference below $0.01; Float64 aggregate order need not be bit-identical.

Projections add storage and work during insertion, materialization and merges.
Those write/merge costs were not measured here. Neither this 6.69% overhead nor
the 2.83× speedup should be extrapolated to all workloads or the full-year table.

## Architectural conclusion and operational boundary

The projection experiment succeeded. **Do not deploy it to production Silver yet.**
Gold already serves the dashboard efficiently, and the measured unoptimized Silver
queries are reasonably fast. Reconsider a production projection only if frequent
selective trip-level access justifies its write, merge and storage costs.

The experimental SQL creates and fills the table with one `CREATE TABLE ... AS
SELECT`. It deliberately omits `IF NOT EXISTS` and standalone append inserts:
rerunning it against an existing table fails instead of duplicating rows. If
creation fails partway, inspect the existing object before doing anything else;
do not automatically retry, append or drop it. Cleanup is commented out and needs
separate explicit approval. The existing experiment must not be overwritten.

This milestone changes documentation and SQL examples only. Production tables,
dbt models, coordination, Airflow and dashboards remain unchanged. The existing
[CI checks](../guides/m2.1-ci-cd.md) remain in place; no additional infrastructure,
dependency or benchmark framework is introduced.

## Documentation validation

The ClickHouse 26.8 native `clickhouse format --quiet --multiquery` parser accepted
both SQL files without executing them. The eight focused Gold/CI tests and the
existing two-model SQLFluff lint scope passed. SQLFluff 4.6.1 also parsed the
experimental DDL file, but could not parse ASOF JOIN and `EXPLAIN indexes = 1` in
the read-only examples. Those parser limitations remain reported; no lint rules
or errors were suppressed. Native syntax parsing does not prove execution rights,
resolve all live objects or reproduce historical performance.

Relative Markdown links, identical SQL/plan blocks and numeric tables across both
languages, and the benchmark calculations were checked. No experimental writes
were executed; no production or dbt model files were changed.
