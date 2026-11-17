
import asyncio

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


async def main():
    url = "http://127.0.0.1:8765/mcp"

    async with streamable_http_client(url) as (
        read_stream,
        write_stream,
    ):

        async with ClientSession(
            read_stream,
            write_stream,
        ) as session:
            await session.initialize()

            tools = await session.list_tools()

            print("Available MCP tools:")
            for tool in tools.tools:
                print(f"  - {tool.name}")

            result = await session.call_tool(
                "describe_clickhouse_table",
                arguments={
                    "database": "mobility",
                    "table": "yellow_taxi_raw",
                },
            )

            if result.is_error:
                raise RuntimeError(
                    "MCP tool returned an error; check credentials, grants and server connectivity"
                )

            print("\nClickHouse table structure:")
            for item in result.content:
                if item.type == "text":
                    print(item.text)


if __name__ == "__main__":
    asyncio.run(main())
