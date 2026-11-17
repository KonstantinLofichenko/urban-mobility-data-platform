"""Read-only, parameterized ClickHouse metadata MCP server (MCP SDK 2.x)."""
import argparse
import os

import clickhouse_connect
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings

mcp = MCPServer("urban-mobility-clickhouse")
ALLOWED_DATABASES = frozenset({"mobility", "mobility_dbt"})
METADATA_SQL = """
SELECT name, type, position, default_kind, default_expression,
       is_in_partition_key, is_in_sorting_key, is_in_primary_key
FROM system.columns
WHERE database = {db:String} AND table = {tbl:String}
ORDER BY position
"""
HTTP_SECURITY = TransportSecuritySettings(
    enable_dns_rebinding_protection=True,
    allowed_hosts=["127.0.0.1:8765", "localhost:8765"],
    allowed_origins=["http://127.0.0.1:8765", "http://localhost:8765"],
)


def connection_config():
    missing = [key for key in ("CLICKHOUSE_MCP_USER", "CLICKHOUSE_MCP_PASSWORD")
               if not os.environ.get(key)]
    if missing:
        raise ValueError("Missing required environment variables: " + ", ".join(missing))
    try:
        port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError:
        raise ValueError("CLICKHOUSE_PORT must be an integer from 1 to 65535") from None
    return dict(host=os.getenv("CLICKHOUSE_HOST", "127.0.0.1"), port=port,
                username=os.environ["CLICKHOUSE_MCP_USER"],
                password=os.environ["CLICKHOUSE_MCP_PASSWORD"],
                database="default", connect_timeout=5, send_receive_timeout=15)


@mcp.tool()
def describe_clickhouse_table(database: str, table: str) -> list[dict]:
    """Return ordered column metadata only; never reads table records.

    Missing objects and metadata hidden by permissions return the same error.
    """
    if database not in ALLOWED_DATABASES:
        raise ToolError("Database not found or not accessible; only mobility and mobility_dbt are allowed")
    if not table or len(table) > 1024:
        raise ToolError("Table name must contain 1 to 1024 characters")
    try:
        config = connection_config()
    except ValueError as exc:
        raise ToolError(str(exc)) from None
    client = None
    try:
        client = clickhouse_connect.get_client(**config)
        result = client.query(METADATA_SQL, parameters={"db": database, "tbl": table})
        rows = [dict(zip(result.column_names, row)) for row in result.result_rows]
    except Exception:
        # Driver exceptions may include credentials, URLs, SQL or server internals.
        raise ToolError("ClickHouse metadata request failed: check connectivity, MCP credentials and SHOW COLUMNS permissions") from None
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
    if not rows:
        raise ToolError("Table not found or metadata access denied")
    return rows


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--transport", choices=["stdio", "streamable-http"], default="stdio")
    args = parser.parse_args()
    try:
        connection_config()
    except ValueError as exc:
        parser.exit(2, f"Configuration error: {exc}\n")
    if args.transport == "streamable-http":
        mcp.run(transport="streamable-http", host="127.0.0.1", port=8765,
                transport_security=HTTP_SECURITY)
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
