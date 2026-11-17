-- Privileged setup: execute only with explicit approval as an administrator.
-- Parameters: password_hash = SHA256 hex digest of CLICKHOUSE_MCP_PASSWORD;
-- client_network = exact client IP/CIDR as observed by ClickHouse (Docker may NAT).
-- Run via tools/provision_clickhouse_mcp.py: HOST IP needs a validated literal on 26.8.
-- No IF NOT EXISTS: refuse to silently reuse an account with unknown grants.
CREATE USER mobility_mcp_reader
IDENTIFIED WITH sha256_hash BY {password_hash:String}
HOST IP {client_network:String}
SETTINGS readonly = 1;

GRANT SHOW COLUMNS ON mobility.yellow_taxi_raw TO mobility_mcp_reader;
GRANT SHOW COLUMNS ON mobility_dbt.fct_yellow_taxi_trips TO mobility_mcp_reader;
