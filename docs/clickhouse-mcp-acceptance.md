# ClickHouse MCP live acceptance — 2026-11-17

User-approved provisioning completed on ClickHouse **26.8.36.3**. No commit or
push was performed. Existing application users, passwords, tables, ingestion,
publication state, dbt connections and MCP registrations were preserved.

## Network preflight

Before provisioning, real STDIO and Streamable HTTP MCP requests inspected
`system.processes` through the existing administrative connection. All four
requests (two tables per transport) reached ClickHouse from
`::ffff:172.24.0.1`. ClickHouse's `isIPAddressInRange` confirmed that
`::ffff:172.24.0.1/128` matches. Docker's running ClickHouse ports were confirmed
as `127.0.0.1:8123` and `127.0.0.1:9009` only.

The account was restricted to that exact approved address. This is Docker NAT:
the MCP inbound transport does not change the outbound ClickHouse connection's
source address. Recheck after Docker networking changes; do not broaden the host
restriction automatically. The current `system.users.host_ip` value is the exact
single host `::ffff:172.24.0.1` (equivalent to the approved /128).

## Effective permissions

The dedicated user is `mobility_mcp_reader`. An administrator inspected
`system.grants`, `system.role_grants` and `system.users` after provisioning:

```sql
GRANT SHOW COLUMNS ON mobility.yellow_taxi_raw TO mobility_mcp_reader;
GRANT SHOW COLUMNS ON mobility_dbt.fct_yellow_taxi_trips TO mobility_mcp_reader;
```

Exactly these two explicit grants exist, both without GRANT OPTION. There are
no assigned roles. The effective `readonly` setting is **1**. No SELECT on
application data tables, INSERT, ALTER, CREATE, DROP, TRUNCATE or OPTIMIZE grant
was added. Built-in access to system metadata/session information is not an
application-data SELECT grant.

A new random password was stored privately in ignored `.env`, alongside
`CLICKHOUSE_MCP_USER=mobility_mcp_reader`. Existing credentials were unchanged;
`.env` is owner-only. Neither password nor its hash is included in this report.
A read-only audit of the last hour of the administrator's `system.query_log.query`
found **zero entries containing the new password digest**. The audit itself had
query logging disabled; this check does not claim to audit every external log sink.

## Results

| Check | Result |
|---|---|
| Raw table metadata | PASS: 23 columns, ordered positions and required metadata fields |
| Fact table metadata | PASS: 34 columns, ordered positions and required metadata fields |
| Actual STDIO launcher discovery and execution | PASS: exactly one tool; both schemas accessible |
| Actual HTTP endpoint `http://127.0.0.1:8765/mcp` | PASS: discovery and both schemas accessible |
| Fresh dedicated-account sessions on both transports | PASS |
| `SELECT * ... LIMIT 0` on both tables | DENIED: ACCESS_DENIED, code 497 |
| `SELECT * ... LIMIT 1` on both tables | DENIED: ACCESS_DENIED, code 497; no records returned |
| Empty-input INSERT on both tables | DENIED: ACCESS_DENIED, code 497 |
| SELECT / INSERT / ALTER UPDATE / ALTER DELETE / ALTER / CREATE TABLE / DROP TABLE / TRUNCATE / OPTIMIZE via CHECK GRANT | All absent on both tables |
| `SET readonly=0` | DENIED: READONLY, code 164 |
| Offline MCP tests | PASS: 12 tests |
| Existing offline regression suite | PASS: 56 tests |

The empty INSERT used `INSERT INTO <table> FORMAT JSONEachRow` with no input
records, so it could not insert taxi records even if unexpectedly accepted.
No UPDATE, DELETE, ALTER, DROP or other potentially destructive statement was
executed. Their grant absence was verified with CHECK GRANT, the exact grant
inventory, and refusal to disable readonly. Metadata key membership, defaults and
types were returned through both real transports; offline tests additionally
assert exact fixture values.

## Provisioning compatibility fix

The initial CREATE attempt failed before creating any account because ClickHouse
26.8 does not accept a query-parameter placeholder in `HOST IP` (syntax error 62).
The procedure now substitutes only a strictly validated, canonical IP literal
there, while keeping the password digest bound as a parameter. Retrying created
the account and exactly the two approved grants. No broader grants or different
network restriction were needed.

## Runtime and remaining review

The verified existing local HTTP server was restarted with the dedicated
credentials at the same loopback address and port. Its MCP registration was not
changed. The actual STDIO launcher was validated in a new session; pre-existing
Codex MCP sessions must reconnect/restart to load the new environment. No
registration was uninstalled or replaced.

The local HTTP endpoint remains unauthenticated and without TLS. Keep it on
loopback; Host/Origin checks do not authenticate local processes. Approval is
still required before committing or pushing any changes.
