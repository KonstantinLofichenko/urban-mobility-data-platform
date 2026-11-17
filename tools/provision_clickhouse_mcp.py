"""Privileged opt-in provisioning. Do not run --apply before explicit approval."""
import argparse
import hashlib
import ipaddress
import os
from pathlib import Path

import clickhouse_connect


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--client-network', required=True,
                        help='Exact IP/CIDR of MCP client as seen by ClickHouse, including Docker NAT')
    parser.add_argument('--apply', action='store_true', help='Execute only after explicit approval')
    args = parser.parse_args()
    network = str(ipaddress.ip_network(args.client_network, strict=False))
    if network in ('0.0.0.0/0', '::/0'):
        parser.error('Unrestricted networks are not allowed')
    script = (Path(__file__).resolve().parents[1] / 'sql/security/create_mcp_reader.sql').read_text()
    if not args.apply:
        print(script)
        print('Dry run only. No ClickHouse connection was made. Network:', network)
        return
    required = ('CLICKHOUSE_USER', 'CLICKHOUSE_PASSWORD', 'CLICKHOUSE_MCP_PASSWORD')
    if any(not os.getenv(key) for key in required):
        parser.error('Set CLICKHOUSE_USER, CLICKHOUSE_PASSWORD and CLICKHOUSE_MCP_PASSWORD')
    if os.environ['CLICKHOUSE_PASSWORD'] == os.environ['CLICKHOUSE_MCP_PASSWORD']:
        parser.error('MCP password must differ from the application password')
    statements = '\n'.join(line for line in script.splitlines()
                           if not line.lstrip().startswith('--')).split(';')
    client = None
    try:
        client = clickhouse_connect.get_client(
            host=os.getenv('CLICKHOUSE_HOST', '127.0.0.1'),
            port=int(os.getenv('CLICKHOUSE_PORT', '8123')),
            username=os.environ['CLICKHOUSE_USER'], password=os.environ['CLICKHOUSE_PASSWORD'],
            database='default')
        for statement in statements:
            if statement.strip():
                # ClickHouse 26.8 requires a literal in HOST IP. ip_network above
                # validates/canonicalizes the value; arbitrary SQL cannot enter here.
                statement = statement.replace('{client_network:String}', "'" + network + "'")
                client.command(statement, parameters={
                    'password_hash': hashlib.sha256(os.environ['CLICKHOUSE_MCP_PASSWORD'].encode()).hexdigest(),
                    })
    except Exception:
        parser.exit(1, 'Provisioning failed; inspect user/grant state securely before retrying. No automatic rollback.\n')
    finally:
        if client is not None:
            client.close()
    print('Created mobility_mcp_reader with two table-specific SHOW COLUMNS grants.')


if __name__ == '__main__':
    main()
