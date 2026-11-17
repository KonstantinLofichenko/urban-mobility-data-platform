"""Transport-test subprocess; fake ClickHouse only, never loads .env."""
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools import mcp_clickhouse_schema as server

columns = ['name', 'type', 'position', 'default_kind', 'default_expression',
           'is_in_partition_key', 'is_in_sorting_key', 'is_in_primary_key']
client = Mock()
client.query.return_value = SimpleNamespace(column_names=columns, result_rows=[
    ('source_month', 'Date', 1, '', '', 1, 0, 0),
    ('id', 'UInt64', 2, '', '', 0, 1, 1)])
server.clickhouse_connect.get_client = Mock(return_value=client)
if sys.argv[1] == 'stdio':
    server.mcp.run(transport='stdio')
else:
    port = int(sys.argv[2])
    security = server.HTTP_SECURITY.model_copy(update={
        'allowed_hosts': [f'127.0.0.1:{port}'],
        'allowed_origins': [f'http://127.0.0.1:{port}']})
    server.mcp.run(transport='streamable-http', host='127.0.0.1', port=port,
                   transport_security=security)
