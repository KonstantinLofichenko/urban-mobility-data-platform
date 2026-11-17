"""Optional read-only acceptance checks. Never attempts modification statements."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import clickhouse_connect
from clickhouse_connect.driver.exceptions import DatabaseError
from tools.mcp_clickhouse_schema import connection_config, describe_clickhouse_table


def main():
    config = connection_config()
    if config['username'] != 'mobility_mcp_reader':
        raise RuntimeError('Acceptance checks require mobility_mcp_reader')
    client = clickhouse_connect.get_client(**config)
    try:
        print('ClickHouse version:', client.command('SELECT version()'))
        for db, table in [('mobility', 'yellow_taxi_raw'), ('mobility_dbt', 'fct_yellow_taxi_trips')]:
            rows = describe_clickhouse_table(db, table)
            if not rows:
                raise RuntimeError('Metadata unavailable')
            print(f'{db}.{table}: {len(rows)} columns')
            # LIMIT 0 checks SELECT authorization without fetching any taxi records.
            try:
                client.query(f'SELECT * FROM {db}.{table} LIMIT 0')
            except DatabaseError as exc:
                if 'Code: 497' not in str(exc):
                    raise RuntimeError('Row-access check failed for a reason other than ACCESS_DENIED') from None
            else:
                raise RuntimeError('Unexpected SELECT permission on taxi table')
            for privilege in ('SELECT', 'INSERT', 'ALTER', 'DROP TABLE',
                              'TRUNCATE', 'CREATE TABLE', 'OPTIMIZE'):
                if client.command(f'CHECK GRANT {privilege} ON {db}.{table}') != 0:
                    raise RuntimeError(f'Unexpected {privilege} grant on {db}.{table}')
        print('PASS: metadata accessible, row SELECT denied, checked write privileges absent.')
    finally:
        client.close()


if __name__ == '__main__':
    try:
        main()
    except Exception:
        sys.exit('Acceptance check failed. Review grants/connectivity securely; no secrets printed.')
