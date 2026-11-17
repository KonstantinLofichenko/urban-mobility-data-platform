"""Offline metadata and actual MCP transport tests using a fake ClickHouse client."""
import asyncio
import os
import contextlib
import io
from pathlib import Path
import socket
import subprocess
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from mcp.server.mcpserver.exceptions import ToolError
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.client.streamable_http import streamable_http_client
import httpx2
from tools import mcp_clickhouse_schema as server
from tools import provision_clickhouse_mcp as provision

ENV = {'CLICKHOUSE_MCP_USER': 'mobility_mcp_reader', 'CLICKHOUSE_MCP_PASSWORD': 'fake-test-secret'}
COLUMNS = ['name', 'type', 'position', 'default_kind', 'default_expression',
           'is_in_partition_key', 'is_in_sorting_key', 'is_in_primary_key']
ROWS = [('month', 'Date', 1, '', '', 1, 0, 0),
        ('id', 'Nullable(UInt64)', 2, 'DEFAULT', 'NULL', 0, 1, 1)]
FIXTURE = str(Path(__file__).parent.parent / 'fixtures' / 'mcp_server.py')


class MetadataTests(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, ENV, clear=True)
        self.env.start()
        self.addCleanup(self.env.stop)
        self.client = Mock()
        self.client.query.return_value = SimpleNamespace(column_names=COLUMNS, result_rows=ROWS)
        self.factory = patch.object(server.clickhouse_connect, 'get_client', return_value=self.client)
        self.factory.start()
        self.addCleanup(self.factory.stop)

    def test_order_types_defaults_keys(self):
        rows = server.describe_clickhouse_table('mobility', 'yellow_taxi_raw')
        self.assertEqual(rows, [dict(zip(COLUMNS, r)) for r in ROWS])
        self.assertIn('ORDER BY position', self.client.query.call_args.args[0])
        self.client.close.assert_called_once()
        self.assertEqual(server.connection_config()['username'], 'mobility_mcp_reader')

    def test_missing_credentials(self):
        for key in ENV:
            with self.subTest(key=key), patch.dict(os.environ, {key: ''}):
                with self.assertRaisesRegex(ToolError, key):
                    server.describe_clickhouse_table('mobility', 't')
        self.client.query.assert_not_called()

    def test_missing_database(self):
        with self.assertRaisesRegex(ToolError, 'Database not found or not accessible'):
            server.describe_clickhouse_table('absent', 't')
        self.client.query.assert_not_called()

    def test_missing_table_or_hidden_metadata(self):
        self.client.query.return_value.result_rows = []
        with self.assertRaisesRegex(ToolError, 'Table not found or metadata access denied'):
            server.describe_clickhouse_table('mobility', 'absent')

    def test_errors_do_not_leak_secrets(self):
        for stage in ('query', 'connect'):
            with self.subTest(stage=stage):
                target = self.client.query if stage == 'query' else server.clickhouse_connect.get_client
                target.side_effect = RuntimeError('password=fake-test-secret Authorization: secret Code: 497')
                with self.assertRaisesRegex(ToolError, 'SHOW COLUMNS') as ctx:
                    server.describe_clickhouse_table('mobility', 't')
                self.assertNotIn('fake-test-secret', str(ctx.exception))
                self.assertIsNone(ctx.exception.__cause__)
                target.side_effect = None

    def test_injection_is_bound_as_data(self):
        attack = "t'; DROP TABLE mobility.yellow_taxi_raw; --"
        server.describe_clickhouse_table('mobility', attack)
        args, kwargs = self.client.query.call_args
        self.assertNotIn(attack, args[0])
        self.assertEqual(kwargs['parameters'], {'db': 'mobility', 'tbl': attack})
        with self.assertRaises(ToolError):
            server.describe_clickhouse_table(attack, 't')
        self.assertEqual(self.client.query.call_count, 1)

    def test_host_port_and_port_validation(self):
        with patch.dict(os.environ, {'CLICKHOUSE_HOST': 'localhost', 'CLICKHOUSE_PORT': '9000'}):
            self.assertEqual(server.connection_config()['port'], 9000)
        with patch.dict(os.environ, {'CLICKHOUSE_PORT': 'secret-invalid'}):
            with self.assertRaisesRegex(ValueError, '^CLICKHOUSE_PORT must'):
                server.connection_config()


class ProvisionTests(unittest.TestCase):
    def test_dry_run_does_not_connect(self):
        with patch.object(sys, 'argv', ['provision', '--client-network', '::ffff:172.24.0.1/128']), \
             patch.object(provision.clickhouse_connect, 'get_client') as connect, \
             contextlib.redirect_stdout(io.StringIO()) as out:
            provision.main()
        connect.assert_not_called()
        self.assertIn('Dry run only', out.getvalue())

    def test_apply_uses_hash_and_explicit_grants(self):
        client = Mock()
        with patch.dict(os.environ, {**ENV, 'CLICKHOUSE_USER': 'admin', 'CLICKHOUSE_PASSWORD': 'fake-admin'}, clear=True), \
             patch.object(sys, 'argv', ['provision', '--client-network', '127.0.0.1', '--apply']), \
             patch.object(provision.clickhouse_connect, 'get_client', return_value=client), \
             contextlib.redirect_stdout(io.StringIO()):
            provision.main()
        self.assertEqual(client.command.call_count, 3)
        calls = client.command.call_args_list
        self.assertIn('CREATE USER mobility_mcp_reader', calls[0].args[0])
        self.assertIn("HOST IP '127.0.0.1/32'", calls[0].args[0])
        self.assertNotIn('{client_network:String}', calls[0].args[0])
        self.assertEqual(len(calls[0].kwargs['parameters']['password_hash']), 64)
        self.assertNotIn('fake-test-secret', str(calls))
        self.assertIn('GRANT SHOW COLUMNS ON mobility.yellow_taxi_raw', calls[1].args[0])
        self.assertIn('GRANT SHOW COLUMNS ON mobility_dbt.fct_yellow_taxi_trips', calls[2].args[0])
        client.close.assert_called_once()

    def test_reject_unrestricted_network(self):
        with patch.object(sys, 'argv', ['provision', '--client-network', '0.0.0.0/0']), \
             patch.object(provision.clickhouse_connect, 'get_client') as connect, \
             contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                provision.main()
        connect.assert_not_called()


class TransportTests(unittest.IsolatedAsyncioTestCase):
    async def check_session(self, read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            self.assertEqual([t.name for t in tools.tools], ['describe_clickhouse_table'])
            result = await session.call_tool('describe_clickhouse_table',
                {'database': 'mobility', 'table': 'yellow_taxi_raw'})
            self.assertFalse(result.is_error)
            self.assertIn('source_month', str(result.content))
            denied = await session.call_tool('describe_clickhouse_table',
                {'database': 'forbidden', 'table': 't'})
            self.assertTrue(denied.is_error)
            self.assertIn('Database not found or not accessible', str(denied.content))

    async def test_stdio_discovery_execution(self):
        params = StdioServerParameters(command=sys.executable, args=[FIXTURE, 'stdio'], env=ENV)
        async with stdio_client(params) as streams:
            await self.check_session(*streams)

    async def test_http_discovery_execution_security(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        proc = subprocess.Popen([sys.executable, FIXTURE, 'http', str(port)],
                                env={**os.environ, **ENV}, stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
        url = f'http://127.0.0.1:{port}/mcp'
        try:
            async with httpx2.AsyncClient() as client:
                for attempt in range(100):
                    try:
                        await client.get(url)
                        break
                    except httpx2.ConnectError:
                        if proc.poll() is not None:
                            self.fail('HTTP fixture exited before startup')
                        await asyncio.sleep(.05)
                else:
                    self.fail('HTTP fixture startup timed out')
                for headers in ({'host': 'attacker.example'}, {'origin': 'https://attacker.example'}):
                    response = await client.post(url, headers=headers, json={})
                    self.assertIn(response.status_code, (403, 421))
            async with streamable_http_client(url) as streams:
                await self.check_session(*streams)
        finally:
            proc.terminate()
            await asyncio.to_thread(proc.wait, timeout=10)


if __name__ == '__main__':
    unittest.main()
