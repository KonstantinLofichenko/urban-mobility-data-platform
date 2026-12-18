# Single-command monthly Yellow Taxi ingestion

Run from the repository root with the existing ingestion environment available:

```sh
uv run --no-project python -m src.load_yellow_taxi \
  --source-file yellow_tripdata_2024-02.parquet \
  --dry-run

# Execute only after reviewing and explicitly approving the displayed plan:
uv run --no-project python -m src.load_yellow_taxi \
  --source-file yellow_tripdata_2024-02.parquet
```

The source path is resolved relative to the current directory; substitute its
actual path if the Parquet file is stored elsewhere. `--no-project` runs without
project synchronization; it does not install requirements automatically. Use the
existing `.venv` with `requirements.txt` installed (activate it if needed). The
explicit equivalent is `.venv/bin/python -m src.load_yellow_taxi ...`.
Check the command safely with `uv run --no-project python -m
src.load_yellow_taxi --help`. Missing Python packages produce an actionable error
naming the dependency and requirements file; no data operation starts.

The February 2024 CLI load was previously reported successful. This final review
uses only disposable fixtures/mocks and does **not** repeat a live February load.
The command calculates all checksums, creates manifests and uploads using boto3;
it does not require `mc`, a supplied checksum, or separate staging/publication
commands. In an interactive terminal it displays the dataset digest and asks you
to type that digest to approve resetting shared staging and publishing exactly
the named reporting month. A changed file or `--force` requires a fresh approval.

For unattended operation, pass `--approve-manifest-sha256 DIGEST` using the
**automatically generated canonical dataset digest** shown by `--dry-run` after
reviewing that plan. This is an approval token, not a manually calculated file
checksum. It binds the reporting month, version, exact source SHA-256, full ordinal
ranges, expected row count and Bronze locations. A stale/wrong digest fails
before uploads or staging reset. Noninteractive execution without approval fails
closed. `--help` documents all options.

## Prerequisites and existing configuration

Use the existing `requirements.txt` environment. The existing MinIO bucket
`mobility-bronze`, partitioned Raw/Staging tables, application connection variables
(`MINIO_USER`, `MINIO_PASSWORD`, optional `MINIO_ENDPOINT_URL`, `CLICKHOUSE_USER`,
`CLICKHOUSE_PASSWORD`, optional `CLICKHOUSE_URL`) and initialized publication
coordinator must already be available. No new environment variables are added.
The MCP metadata reader is not an ingestion account and is never used to load data.

The command does not create buckets, migrate tables, grant permissions, initialize
or reset the ledger, or run dbt. Missing/incompatible coordinator identity or table
configuration fails closed. See the existing
[publication and recovery runbook](m1.2-publication.md) for separately approved
initial deployment and recovery; never initialize over existing publication state.

## Architecture and reuse

The standalone legacy upload/manifest scripts are fixed to January and have
import-time service actions, so the new command does not import or execute them.
It uses their existing boto3/Parquet manifest contract through the reusable
`ingest_yellow_taxi` validators instead. No ingestion or ledger implementation
is duplicated:

1. Validate `yellow_tripdata_YYYY-MM.parquet`, snapshot its bytes privately,
   calculate SHA-256 and decode every bounded Parquet batch. Require nonempty
   input, the existing 19 source columns and naive microsecond timestamps.
2. Infer reporting `source_month` only from the validated filename. All source
   ordinals belong to that month; pickup/dropoff timestamp anomalies are retained
   unchanged, including timestamps outside the reporting month.
3. Inspect the canonical, identity-bound SQLite ledger and plan a publication
   version. Hold the **same existing staging lock** from final planning/approval
   through upload, staging, Raw publication and completion verification.
4. Store the exact Parquet bytes under an immutable, checksum-specific path:
   `nyc_tlc/yellow/year=YYYY/month=MM/sha256=SHA/yellow_tripdata_YYYY-MM.parquet`.
   Use conditional Python S3 PUTs and re-download/hash the remote bytes with
   `download_verified`. Never overwrite an existing object or file manifest.
5. Generate the file manifest and versioned dataset manifest, selecting the entire
   file via original ordinal range `[0, row_count)`. Persist the dataset manifest
   durably under ignored `data/publication/datasets/YYYY-MM/`.
6. Reuse `publish_yellow_taxi.run_locked` for both staging and publication. This is
   an internal API requiring the caller to hold the lock, extracted from the existing publisher; the
   existing CLI still acquires the lock itself. Checksums, file manifests, exact
   schemas, timestamps, row counts, identifier uniqueness and every source field
   are verified before partition replacement.
7. Reuse the FULL-sync publication intent, stored server query ID and single-month
   REPLACE PARTITION. Revalidate Raw against Bronze before marking completion,
   then confirm the matching durable completion record.

The ledger intentionally records an **intent before** publication, as required
for crash recovery; only the successful completion status follows verified Raw
publication. SQLite and ClickHouse are not one atomic transaction.

## Idempotency, force and recovery

- Identical input matching the **currently active complete** single-file month
  manifest revalidates Bronze and Raw, then skips upload, staging and replacement.
  Existing manifests with the older Bronze path layout are reused unchanged.
- Changed bytes create a new immutable Bronze location and the next month-local
  version. `--force` requests another version for identical bytes, but does not
  approve replacement or bypass any integrity/recovery guard.
- When an unresolved intent matches the exact input, retry uses the recorded
  manifest and digest without restaging or resending REPLACE. Approval remains
  required. If Raw matches, completion is reconciled; if it does not match, stop
  for operator reconciliation. `--force` does not abandon or supersede an intent.
  An unrelated pending intent blocks loading before uploads.
- Upload or pre-publication staging failures leave Raw untouched. A retry can
  reuse verified immutable objects and rebuild staging after approval. A failed
  publication leaves the existing intent/query ID for investigation. Do not
  remove or reset the ledger to make a retry proceed.
- A checksum already active in another month is rejected for new publications
  to prevent a renamed file duplicating original row IDs across months. Use the
  existing explicitly reviewed multi-month workflow for cross-month corrections.
- February replaces partition `202402` only; January `202401` remains unchanged.
  Raw partitions containing data without a corresponding latest ledger entry are
  still classified as replacements and require explicit approval.

`--dry-run` performs local hashing/decoding and read-only ledger/ClickHouse checks;
it creates no snapshots, lock files, manifests, uploads or data writes. Its plan
is advisory while other writers run; real execution recomputes under the lock.

## Validation and limitations

```sh
.venv/bin/python -m unittest discover -s tests -p 'test_*.py'
```

The ingestion tests use real disposable Parquet/SQLite files and in-memory MinIO
and ClickHouse fixtures. They exercise February success, January preservation,
automatic hashes, invalid inputs, repeats, changed/forced input approval, upload
and manifest failures, corrupt objects, staging failure, publication failure,
lost acknowledgements, completion-write failure/recovery, lock coordination,
dry-run side effects, source mutation and conditional-upload races. No live
publication, ingestion service, production ledger or dbt model is changed.

The command treats one valid Parquet file as the complete intended reporting
month; it cannot prove that a structurally valid file contains every record TLC
intended, or discover additional omitted files. Use the existing explicit
multi-file dataset workflow for multi-file or split-range month definitions.
Conditional single-object upload currently supports files up to 5 GiB and requires
MinIO's S3 conditional PUT support. Real runs require scratch disk for snapshots
and repeated integrity downloads and can be slow because existing full readback
checks remain enabled. No new dependencies or distributed coordination are added.
The existing single-host cooperative-lock and uncertain/late-network-request
limitations still apply; consult the recovery runbook before retrying unknown
outcomes. This final review does not independently repeat the earlier reported
live February CLI run. Already-published verification can still touch the existing
completion row through the shared publisher; only `--dry-run` promises no ledger
writes. A dry run may return early for a pending/identical publication and is not
a full replacement for live schema/value verification on execution.


## Final repository review — 2026-11-23

The separate M1.2 commit scope is exactly README.md, src/load_yellow_taxi.py,
src/publish_yellow_taxi.py, this guide, and tests/test_load_yellow_taxi.py.
Existing M1.5 README content is preserved. No M1.5 source, model, dashboard,
Docker, permission or orchestration changes belong to this commit.

The publisher change extracts the existing body into an internal run_locked API;
the standalone publisher's run/_run entry points still acquire the shared lock.
An AST comparison confirmed that, apart from unwrapping the lock and adding the
internal API docstring, the publication algorithm is identical to committed HEAD.
The ingestion coordinator holds that same lock across final planning, approval,
upload, staging, replacement and completion verification, avoiding a nested lock
or an unlocked interval between phases.

Final offline validation: **83 tests passed** (27 CLI/loader tests and 56 existing
ingestion, publication, migration and transport regressions), no failures or skips.
Fixtures use temporary Parquet and identity-bound SQLite files plus in-memory
MinIO/ClickHouse; production connections were blocked during the guarded test run.
Production publication/lock file lists and content hashes were unchanged.
The documented uv launcher was checked with --help (exit 0) and a nonexistent
source path (exit 1 with a controlled message), without running the real load.
The no-site-packages subprocess test confirms missing dependencies produce an
installation hint without a traceback. PyArrow emitted sandbox CPU-probe warnings;
all tests still passed. An initial temporary review harness lacked the repository
import path; that harness setup was corrected before the successful full run.

The earlier successful live February CLI run is user-reported prior evidence;
this review intentionally does not rerun or independently reproduce it. Staging
this feature is not approval for any new production load or ledger recovery.
Commit and push remain pending explicit approval of the five-file staged scope.
