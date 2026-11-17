# ClickHouse metadata MCP

The custom Python server exposes exactly one tool,
`describe_clickhouse_table(database, table)`. Codex uses STDIO; ChatGPT desktop
uses Streamable HTTP at `http://127.0.0.1:8765/mcp`. Both use the same
parameterized `system.columns` SELECT and return column names, ClickHouse types,
positions, default kinds/expressions, and partition/sorting/primary-key membership.
Membership flags do not describe key-expression text or key ordering.
The server allows only `mobility` and `mobility_dbt`; actual visible tables are
further restricted by ClickHouse grants. It never selects taxi records and has no
arbitrary SQL or mutation tool.

## Installation

From the repository root, using Python 3.12 and uv:

```sh
uv venv --python 3.12 .venv-mcp
uv pip sync --python .venv-mcp/bin/python requirements-mcp.lock
```

`requirements-mcp.txt` declares direct dependencies; the lock is a pinned snapshot
of the working environment (MCP 2.3.0, clickhouse-connect 1.13.0). Tests use stdlib
unittest and the SDK's installed HTTP client, so no separate test package is needed.
Keep ingestion and dbt environments separate. The lock has not been validated on
other Python versions/platforms. Do not install the MCP 1.x FastMCP API into this
environment: this server imports `mcp.server.mcpserver.MCPServer` from SDK 2.x.

## Provisioning — approval required

Live version verified with read-only `SELECT version()` on 2026-11-17:
**26.8.36.3**. Following explicit approval, `mobility_mcp_reader` was created
and passed the live checks below. Its only explicit grants are:

```sql
CREATE USER mobility_mcp_reader
IDENTIFIED WITH sha256_hash BY {password_hash:String}
HOST IP {client_network:String}
SETTINGS readonly = 1;
GRANT SHOW COLUMNS ON mobility.yellow_taxi_raw TO mobility_mcp_reader;
GRANT SHOW COLUMNS ON mobility_dbt.fct_yellow_taxi_trips TO mobility_mcp_reader;
```

The version-controlled source is `sql/security/create_mcp_reader.sql`.
`SHOW COLUMNS` is a metadata privilege; no SELECT on taxi tables, broad database
access, roles, or modification grants are proposed. ClickHouse filters
`system.columns` by metadata visibility. This exact grant set passed live metadata and row-access checks on the target
version; see [acceptance results](clickhouse-mcp-acceptance.md). If the local server
requires additional system-table privileges, diagnose first; do not grant SELECT
on `mobility.*` or `mobility_dbt.*` as a workaround.
See ClickHouse's [GRANT reference](https://clickhouse.com/docs/reference/statements/grant)
and [CREATE USER reference](https://clickhouse.com/docs/reference/statements/create/user).

`HOST LOCAL` alone may reject a host process connecting through Docker Desktop's
published port, because ClickHouse can see a NAT gateway address instead of
loopback. The current live preflight observed `::ffff:172.24.0.1` (IPv4-mapped IPv6).
The proposed restriction is `::ffff:172.24.0.1/128`; recheck after Docker network
changes. Both target schemas exist (23 raw columns, 34 fact columns), and the
dedicated account was then created with this exact host restriction. An administrator should inspect the `address` of this client's current
request in `system.processes` (`WHERE query_id = currentQueryID()`) and choose that
exact IP, preferably /32 or /128. Do not guess a broad subnet or use HOST ANY.
The Docker ports must stay published to loopback only. The same Docker gateway
can represent multiple local processes; this restriction is not authentication.

After approval only, load existing administrator variables and a newly generated,
separate `CLICKHOUSE_MCP_PASSWORD` into the process environment. `.env` is trusted
shell syntax: source only your own file. Do not put secrets in command arguments
or shell history, and do not enable shell tracing.

```sh
set -a
source .env
set +a
# Recheck the observed IP if the deployment network has changed.
.venv-mcp/bin/python tools/provision_clickhouse_mcp.py --client-network ::ffff:172.24.0.1/128
# Only after explicit approval:
.venv-mcp/bin/python tools/provision_clickhouse_mcp.py --client-network ::ffff:172.24.0.1/128 --apply
```

Without `--apply`, provisioning prints the template without connecting. Applying
uses the existing `CLICKHOUSE_USER`/`CLICKHOUSE_PASSWORD` as administrator,
without changing that account. It binds a SHA256 digest of the MCP password as a
query parameter. ClickHouse 26.8 requires a literal in `HOST IP`, so the script
renders only the IP/CIDR validated and canonicalized by Python `ipaddress`.
The SQL file is a provisioning template; run it through the Python procedure. Password digests are sensitive
and should not be logged either. There is deliberately no `IF NOT EXISTS`,
automatic password reset, or rollback. User creation and grants are separate
statements: after partial failure inspect state securely before retrying. Provision
with an authorized access-management administrator if `mobility_user` cannot grant
privileges; never expand that application's permissions just for this procedure.

## Credentials and startup

Add to your ignored `.env`, replacing the password privately:

```dotenv
CLICKHOUSE_MCP_USER=mobility_mcp_reader
CLICKHOUSE_MCP_PASSWORD=replace_with_a_separate_strong_password
CLICKHOUSE_HOST=127.0.0.1
CLICKHOUSE_PORT=8123
```

Keep application and dbt variables unchanged. The server has no fallback to their
credentials and exits clearly if either MCP variable is missing. After approval, a new random MCP password and the dedicated username were
added to the ignored `.env` without changing existing credentials. The file is
restricted to its owner. The HTTP listener was restarted and verified at port
8765. Restart/reconnect any pre-existing Codex STDIO MCP session so it reloads
the new credentials; the launcher was verified in a fresh real session.

STDIO is the default; stdout is reserved for MCP protocol traffic:

```sh
bash tools/start_clickhouse_mcp.sh
```

Streamable HTTP (foreground; keep a terminal open):

```sh
bash tools/start_clickhouse_mcp.sh --transport streamable-http
```

The launcher resolves the repository relative to itself, loads `.env` if present,
and forwards transport arguments. No personal filesystem path is embedded.

## Codex and ChatGPT desktop

Preserve existing registrations. A Codex STDIO registration should invoke the
launcher with bash, using the actual checkout path locally:

```toml
[mcp_servers.urban-mobility-clickhouse]
command = "bash"
args = ["/absolute/path/to/checkout/tools/start_clickhouse_mcp.sh"]
```

Do not commit a local Codex configuration containing a real personal path or
credentials. Existing registrations pointing at this launcher need no transport
change. For ChatGPT desktop, start the HTTP server and keep the existing local
Streamable HTTP registration pointed at `http://127.0.0.1:8765/mcp`. No existing
registration is removed or replaced. Registration UI and local connector support
vary by client; if unavailable, confirm that the installed desktop build supports
local Streamable HTTP. The standalone smoke client is:

```sh
.venv-mcp/bin/python tools/test_clickhouse_mcp_http.py
```

## Tests and acceptance

Offline MCP tests use a fake driver, isolated subprocesses, and no `.env` or live
ClickHouse. HTTP testing briefly binds an ephemeral loopback port:

```sh
.venv-mcp/bin/python -m unittest discover -s tests/mcp -p 'test_*.py'
.venv/bin/python -m unittest discover -s tests -p 'test_*.py'
```

Coverage includes ordering/types/defaults/key flags, nonexistent or hidden objects,
permission/connection failures with secret suppression, missing credentials,
parameter injection, STDIO/HTTP discovery and execution, a single read-only tool,
and hostile Host/Origin rejection. The second command runs existing M1.2 tests
without adding MCP dependencies. No ingestion, publication, or dbt command is run.

After approved provisioning and exporting MCP environment variables:

```sh
.venv-mcp/bin/python tools/verify_clickhouse_mcp.py
```

This optional read-only check verifies both required schemas, denies
`SELECT * ... LIMIT 0` with ACCESS_DENIED (497), and checks the absence of SELECT,
INSERT, ALTER, DROP, TRUNCATE, CREATE TABLE, and OPTIMIZE grants using CHECK GRANT.
It never attempts modification statements or reads taxi rows. Also inspect
`SHOW GRANTS FOR mobility_mcp_reader` as administrator for unexpected roles or
grants. Account privileges and NAT restrictions cannot be validated by mocks.
Live metadata, row-access denial, write-grant absence and both production
transports passed after approval. Additional controlled probes denied actual
`SELECT ... LIMIT 1` and empty-input INSERT on both tables, and denied
`SET readonly=0`. See the acceptance report for scope and limitations.

## Local HTTP security and troubleshooting

The endpoint always binds `127.0.0.1:8765`. SDK 2.3.0 transport security is explicitly
enabled with Host allowlists `127.0.0.1:8765` and `localhost:8765`, and matching
HTTP Origins. Unexpected Host and Origin are rejected; absent Origin is supported
for native MCP clients. Do not disable DNS rebinding protection to fix a client.
Browser origins other than these require deliberate security review.

This endpoint has **no authentication or TLS**. Other local processes can call it,
and malicious software on the machine is outside this isolation boundary.
Host/Origin validation is not authentication. Do not expose it publicly, reverse
proxy it, bind `0.0.0.0`, or open a tunnel without proper authentication and
transport security. Column defaults may contain sensitive schema expressions:
only authorize schemas suitable for these clients.

For missing configuration, set both MCP variables; the old application variables
are intentionally not accepted. Empty metadata means an absent object or hidden
metadata; these are deliberately indistinguishable. Driver failures return a
sanitized message directing you to connectivity, credentials and SHOW COLUMNS
permissions. They do not include raw driver exceptions, passwords or connection
URLs. Check port publishing, exact case-sensitive table names and grants securely.
Do not enable verbose driver/protocol logging with real credentials.

For SDK import/signature failures, reinstall the pinned environment rather than
changing transport APIs. For HTTP 403/421, check the exact URL, Host and Origin;
for port conflicts, stop the duplicate process without replacing MCP registrations.
For test socket errors in a sandbox, allow local loopback networking; no database
connection is needed. Normal SDK diagnostics go to stderr in STDIO mode.
