# ADR 0001: Bronze Storage and ClickHouse Ingestion

## Status

**Proposed** for the ClickHouse design and ingestion workflow planned for M1.2. These components have not been implemented or benchmarked.

The existing Bronze workflow already stores the original Parquet file in MinIO and creates and verifies its provenance manifest. This ADR records that established storage choice and proposes the downstream design; it does not declare M1.2 complete.

## Context

The Urban Mobility Data Platform uses NYC TLC Yellow Taxi trip records. The January 2024 source file, `yellow_tripdata_2024-01.parquet`, contains **2,964,624 records and 19 source columns**.

The original Parquet file is stored unchanged in the `mobility-bronze` MinIO bucket at:

```text
nyc_tlc/yellow/year=2024/month=01/yellow_tripdata_2024-01.parquet
```

A JSON provenance manifest at the same prefix records the source URL, schema (including nullability), row count, file size, and SHA-256 checksum. The existing workflow compares the local and stored object checksums and verifies an existing manifest instead of silently replacing it.

MinIO is the authoritative Bronze storage. ClickHouse will hold a queryable replica of the source records with additional technical metadata. Here, “replica” means a derived copy of the dataset, not ClickHouse cluster replication. The platform must preserve source evidence, support reproducible ingestion, and distinguish identical source rows from accidental repeated ingestion.

Spark, Greenplum/Cloudberry, and Kafka are planned for later milestones. They do not change the authority of the original Bronze objects or require implementation in M1.2.

## Decision

### 1. Keep MinIO as the authoritative immutable Bronze layer

**Implemented storage choice; ongoing immutability requirement.** Preserve original Parquet bytes and their provenance manifests in `mobility-bronze`. Treat accepted source objects as immutable: do not clean, enrich, or overwrite them in place. A revised publisher file must be retained as a distinct source version with its own checksum and manifest.

ClickHouse data must be reconstructible from Bronze and must not become the only copy of source evidence. Immutability is an architectural contract; this ADR does not claim that MinIO Object Lock, retention policies, or overwrite prevention for Parquet uploads are already configured. The existing upload script alone does not enforce this contract.

**Proposed enforcement, pending implementation and testing:** Use create-only S3 writes with `If-None-Match: *` for both source objects and manifests, with distinct keys for revised publications. On an existing key, verify the stored checksum and manifest and accept an identical retry or reject a mismatch; never fall back to an unconditional overwrite. A separate existence check followed by an unconditional upload is not sufficient because another writer can intervene. Validate conditional-write support for the deployed MinIO version, SDK, and actual upload path, including multipart completion if used. The current manifest writer already requests a conditional create, but this is not a complete, tested Bronze protection policy and the Parquet uploader does not yet use it. See [MinIO conditional writes](https://www.min.io/blog/leading-the-way-minios-conditional-write-feature-for-modern-data-workloads).

Evaluate bucket versioning as complementary recovery protection. Versioning retains prior versions but permits a new current version, so it does not alone enforce create-only keys. If adopted, record and resolve exact object version IDs for both source and manifest, and restrict version deletion and lifecycle expiration. Evaluate Object Lock retention if protection from privileged deletion is required. Restrict ingestion credentials from unconditional replacement and deletion through tested access policies where supported. These safeguards, their permission model, and concurrent-write and deletion tests remain planned; versioning and Object Lock are not claimed to be enabled. See [MinIO versioning](https://github.com/minio/minio/blob/master/docs/bucket/versioning/README.md) and [object retention](https://min.io/docs/minio/linux/administration/object-management/object-retention.html).

### 2. Use ClickHouse MergeTree for raw trip ingestion

**Proposed for M1.2.** Use a plain `MergeTree` table for the queryable raw copy. Preserve one record for each original source row, including duplicate-looking business records, and append technical provenance columns.

`MergeTree` does not enforce row uniqueness. In particular, `ORDER BY` defines a sorting key, not a unique constraint; a primary key also does not guarantee uniqueness. Background merges do not remove duplicate rows in plain `MergeTree`. Deterministic IDs and the sorting key therefore cannot, by themselves, make repeated inserts idempotent. See the [official MergeTree documentation](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree).

### 3. Preserve all source values

**Implemented in unchanged Bronze storage; proposed for the M1.2 table.** Keep all 19 source columns with their original names and values, including nulls and anomalous values. Do not filter, impute, deduplicate, normalize, or reject rows based on business validity during raw ingestion.

Choose ClickHouse types through an explicit mapping from the manifest schema, including nullable types where required. Validate representability, timestamp precision, and numeric fidelity before accepting a load. Unsupported values or schema changes must fail validation visibly instead of being silently coerced or dropped. Data cleaning belongs in later derived layers.

### 4. Generate deterministic technical trip identifiers

**Proposed for M1.2.** Add `source_file_id`, `source_row_number`, and `trip_id`, together with the source object reference needed to locate the manifest.

- Use the full source-file SHA-256 checksum as `source_file_id`, tying identity to the exact original bytes rather than a mutable filename or URL.
- Define `source_row_number` as a zero-based ordinal in the original Parquet file: row groups in file order, then rows in each row group in order. Assign it before any sorting, filtering, or parallel processing that could change row order.
- Define `trip_id` as the full checksum, a colon, and the decimal row ordinal: `<source_file_id>:<source_row_number>`.

For zero-based row group index `g` and zero-based row position `r` within that group, calculate:

```text
source_row_number = sum(num_rows[i] for i in range(g)) + r
```

Use row-group counts from the original Parquet metadata. The position within a group must continue across reader batches; neither a batch boundary nor task completion order resets or determines the ordinal. Parallel readers must retain the original group index and within-group position.

The January 2024 file has three row groups:

| Row group index | Records | Starting offset | Inclusive source_row_number range |
| --- | ---: | ---: | --- |
| 0 | 1,048,576 | 0 | 0–1,048,575 |
| 1 | 1,048,576 | 1,048,576 | 1,048,576–2,097,151 |
| 2 | 867,472 | 2,097,152 | 2,097,152–2,964,623 |

For example, row position 42 in group 2 receives `source_row_number = 1,048,576 + 1,048,576 + 42 = 2,097,194`. The counts sum to 2,964,624, and the final ordinal is 2,964,623.

The same bytes and row position must produce the same ID across retries, batch sizes, and reader concurrency. Identical business rows at different positions retain different IDs. A revised or re-encoded file has a different file identity. These are technical record identifiers, not business trip identifiers or keys for matching trips across publications.

### 5. Start with a source-oriented sorting key

**Proposed for M1.2.** Use `ORDER BY (source_file_id, source_row_number)`. This expresses source provenance and makes per-file reconciliation straightforward. It is not a claim of optimal analytical query performance and does not guarantee query result order without a query-level `ORDER BY`.

Evaluate alternative sorting keys against representative workloads after correctness is established. No ingestion, compression, or query performance improvement is claimed without benchmarks.

### 6. Start without explicit partitioning

**Proposed for M1.2.** Omit `PARTITION BY` initially. This keeps the first ingestion design simple while workload, retention, and data-volume requirements are still being established. It means there is no month-level partition lifecycle or partition pruning strategy in the initial design. Revisit partitioning when measured workloads or operational requirements justify it; do not derive it from potentially anomalous trip timestamps by default.

### 7. Make ingestion idempotent and reconcile it with the manifest

**Proposed for M1.2; not yet implemented.** A successful retry of an already accepted source file must leave exactly one loaded record per original row position. A partially failed attempt must not cause duplicates on recovery.

Implement an explicit file-level ingestion protocol: verify the Bronze object against its manifest, coordinate attempts for the same file identity, load into isolated staging, validate, and publish only an accepted result. A validated completed file may be skipped on retry; partial or invalid attempts require controlled recovery before publication. The concrete coordination, publication, and recovery mechanism must be selected and tested during M1.2. A completion marker or a check-then-insert operation alone is insufficient when attempts overlap or fail between steps.

The following behaviors are required; the mechanisms described are implementation candidates, not completed guarantees:

1. **Staging:** Give each attempt a unique identity and an isolated staging destination with the proposed schema and sorting key. Load only from a verified Bronze object and retain its manifest identity. Partial batches must remain outside the published raw table or consumer access path. A dedicated staging table is a candidate; its lifecycle and cleanup still need implementation.
2. **Validation:** Finish all staging writes and establish that no writer can change the candidate during validation or publication. Verify schema, exact row count, ordinal coverage, ID uniqueness, and source-value fidelity before marking the attempt validated. Persist enough validation evidence to reconcile a restart. The evidence format and durable attempt-state store remain to be selected.
3. **Publication:** Consumers must see a complete validated dataset rather than an in-progress file load. For the initial single-file scope, evaluate building a complete replacement table and switching it into service with a supported atomic table-exchange operation. Confirm database-engine support and reader behavior on the deployed ClickHouse version. For a future multi-file table, a replacement candidate must preserve all previously accepted files and coordinate publication across the whole target. File-level locking alone cannot prevent two whole-table replacements from losing each other's changes. No partition-level replacement strategy is assumed because explicit partitioning is not selected.
4. **Concurrency control:** Permit only one attempt to publish a given source identity, and serialize operations that replace the same published target. Evaluate a single ingestion coordinator or a durable external lock/state store. A lease-based design must prevent an expired or superseded owner from publishing, for example through fencing enforced at the publication boundary. A ClickHouse MergeTree status table has no unique constraint and is not, by itself, a lock. Lock scope, ownership, and stale-owner rejection require tests.
5. **Recovery:** Persist attempt identity, source identity, staging destination, validation result, and publication intent/outcome. Treat a timeout or lost acknowledgment as an unknown outcome, inspect actual state, and reconcile it before retrying. A crash before publication may leave staging to discard or revalidate; a crash after publication but before recording completion must recognize the already published result. Never blindly append the file again. Cleanup must occur only after confirming that an attempt is inactive and that its data is no longer needed for recovery.

Ordinary ClickHouse inserts do not provide a transaction spanning batches, staging validation, table publication, and an external completion record. This design assumes no such transaction-level atomicity, even with one unpartitioned table. Any atomicity guarantee for a chosen operation must be verified for the deployed engine, version, settings, and write path. Copying staging rows into the target with ordinary inserts is not automatically an atomic publication mechanism. The publication protocol must address the gap between switching data and recording completion through reconciliation, rather than claiming those actions commit together.

Validation must compare the loaded copy with the manifest and the original source rows. Matching row counts alone is insufficient: duplicate and missing records can cancel each other out. Source-file SHA-256 verifies the original bytes; it is not a checksum of ClickHouse's internal storage representation.

## Alternatives Considered

| Alternative | Reason not selected initially |
| --- | --- |
| Make ClickHouse the authoritative Bronze store | Would make the queryable representation responsible for preserving original file evidence. MinIO already holds the unchanged source and manifest. |
| Query only Parquet in MinIO | Retains source authority but does not provide the planned persisted ClickHouse copy for SQL exploration and ingestion validation. |
| Use ReplacingMergeTree for ingestion deduplication | Would introduce replacement semantics and eventual reconciliation; it would not by itself establish a verified, failure-safe file ingestion protocol. |
| Generate random IDs or hash business columns | Random IDs change on retry; business-column hashes conflate identical rows at different original positions. |
| Sort by pickup time or location | May suit future analytical queries, but workload evidence and benchmarks are not yet available. |
| Partition by trip month immediately | Adds lifecycle and timestamp semantics before they are required or validated, including handling anomalous dates. |
| Clean or deduplicate before raw ingestion | Would alter source evidence and prevent exact reconciliation of the raw copy. |

## Consequences

- Bronze remains reproducible and independent of any one query engine. Future systems can read the same authoritative files and manifests.
- The ClickHouse copy consumes additional storage and requires explicit type mapping, provenance, reconciliation, and recovery logic.
- Raw queries expose nulls, anomalies, and legitimate duplicate-looking rows. Consumers must apply appropriate interpretation or use later curated layers.
- Source-based IDs remain stable for identical file bytes but do not identify a business trip across revised publications.
- Plain MergeTree permits accidental duplicate inserts. Correctness depends on the ingestion protocol and its validation, including concurrent and interrupted attempts.
- The initial sorting and partitioning choices may require revision as data volume and query patterns evolve. Their performance remains unmeasured.
- Storage immutability enforcement and source revision handling need operational safeguards beyond the current upload script.

## Validation Criteria

### M1.2 ingestion correctness acceptance

Existing Bronze verification is a prerequisite, not evidence that ClickHouse ingestion is implemented. M1.2 correctness is accepted only after the proposed workflow passes the following criteria:

1. **Bronze integrity:** Recompute the stored Parquet SHA-256 and file size and match them to the manifest. Confirm that its schema has 19 columns and its row count is 2,964,624 for January 2024. Verify that ingestion leaves the Bronze object and manifest unchanged.
2. **Schema and value fidelity:** Confirm all 19 source columns are present, with technical columns added separately. Compare every loaded source row to its original row by file identity and ordinal using an explicit, lossless type mapping. Check nulls and anomalous values as well as timestamp and numeric fidelity; reject silent conversion or row loss.
3. **Identity and completeness:** For this file, require 2,964,624 loaded rows, 2,964,624 distinct `(source_file_id, source_row_number)` pairs, and 2,964,624 distinct `trip_id` values. Require ordinals from 0 through 2,964,623 with no gaps, and confirm every ID follows the specified format and manifest checksum.
4. **Determinism:** Repeat ID generation with different batch sizes and reader concurrency and confirm identical row-to-ID mappings.
5. **Idempotency and recovery:** Repeat a successful load, interrupt staging and publication, lose a publication acknowledgment, and crash after publication but before completion recording. Run overlapping attempts for the same file and competing target replacements, including stale lock owners. Observe the consumer access path during publication. After recovery, require exactly one validated copy of each row, no exposed partial dataset, no loss of previously accepted files, and no false completion state.
6. **Failure detection:** Confirm checksum, manifest, schema, and loaded-value mismatches prevent acceptance. Confirm a revised source file receives a distinct identity and cannot silently replace the accepted Bronze version.
7. **Design inspection:** Confirm the deployed table uses plain `MergeTree`, `ORDER BY (source_file_id, source_row_number)`, and no explicit `PARTITION BY`. Document the implemented ingestion coordination and publication mechanism before marking this proposal accepted.
8. **Bronze immutability enforcement:** Test identical and conflicting retries and concurrent creates for source objects and manifests using the selected upload path. Confirm mismatches cannot overwrite accepted evidence and ingestion credentials cannot delete it. If versioning is adopted, verify exact-version retrieval and protection against version deletion or lifecycle loss. Document the tested safeguards and remaining privileged-administrator limitations; do not infer enforcement from checksum verification alone.

### M1 performance baseline measurements

Separately from M1.2 correctness acceptance, collect an initial M1 performance baseline once ingestion is available and correct. Record ingestion duration (with staging, validation, and publication boundaries identified), source and ClickHouse storage sizes, and representative query timings. Include dataset checksum and row count, hardware and resource limits, software versions, schema, settings, batch sizes, query text, cache conditions, and repeated-run variability so measurements can be reproduced.

These measurements characterize the initial implementation; they are not correctness checks, proof of improvement, or an M1.2 throughput or latency acceptance threshold. No performance target is established in this ADR. Use the baseline for later measured comparisons before claiming improvements or revising sorting and partitioning choices.

## Partition publication implementation update

Reporting-month identity is independent of physical SHA-256 file identity and
pickup timestamps. The v2 schema partitions by `toYYYYMM(source_month)` and keeps
original sorting keys and source types. Dataset manifests explicitly enumerate
files and original ordinal ranges; one approved integer version replaces a whole
month. See [implementation, recovery and remaining acceptance work](../guides/m1.2-publication.md).
This remains Proposed pending live validation and controlled migration review.

### Completed offline implementation follow-up

The shared lock and canonical SQLite journal now coordinate legacy/v2 ingestion
and publication. Explicit dataset ranges and a formal v1 schema replace implicit
file-to-month assumptions. The executable migration tool preserves both table
generations and validates before cutover. Lost acknowledgments reconcile only
when full destination values match the durable intent; uncertain mismatches block
further writes for operator investigation. See the operations document for exact
approval commands and limits. Live ClickHouse acceptance remains pending, so this
ADR does not assert verified atomicity or distributed exactly-once publication.
