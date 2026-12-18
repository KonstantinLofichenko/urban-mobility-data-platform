"""Non-destructive configuration checks; no Docker daemon or containers needed."""
import json
from pathlib import Path
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[2]


class MetabaseComposeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        result = subprocess.run(
            ['docker', 'compose', '--env-file', '.env.example', 'config', '--no-path-resolution', '--format', 'json'],
            cwd=ROOT, capture_output=True, text=True, check=True,
        )
        cls.config = json.loads(result.stdout)

    def test_existing_services_preserved(self):
        original = subprocess.run(
            ['docker', 'compose', '--env-file', '.env.example', '-f',
             'tests/infra/fixtures/core-compose.yaml', 'config',
             '--no-path-resolution', '--format', 'json'],
            cwd=ROOT, capture_output=True, text=True, check=True,
        )
        expected = json.loads(original.stdout)
        for service in ('minio', 'clickhouse'):
            self.assertEqual(self.config['services'][service], expected['services'][service])
        self.assertIn('minio_data', self.config['volumes'])
        self.assertIn('clickhouse_data', self.config['volumes'])

    def test_localhost_ports_and_persistent_metadata_storage(self):
        services = self.config['services']
        port, = services['metabase']['ports']
        self.assertEqual((port['host_ip'], str(port['published']), port['target']), ('127.0.0.1', '3000', 3000))
        pg = services['metabase-postgres']
        pg_port, = pg['ports']
        self.assertEqual((pg_port['host_ip'], str(pg_port['published']), pg_port['target']),
                         ('127.0.0.1', '15432', 5432))
        mount, = pg['volumes']
        self.assertEqual((mount['type'], mount['source'], mount['target']),
                         ('volume', 'metabase_postgres_data', '/var/lib/postgresql/data'))
        self.assertEqual(services['metabase']['depends_on']['metabase-postgres']['condition'], 'service_healthy')
        for name in ('metabase', 'metabase-postgres'):
            self.assertIn('default', services[name]['networks'])
            self.assertIn('healthcheck', services[name])
            self.assertEqual(services[name]['restart'], 'unless-stopped')

    def test_missing_password_fails_closed(self):
        import os
        env = dict(os.environ, METABASE_DB_PASSWORD='')
        result = subprocess.run(
            ['docker', 'compose', '--env-file', '.env.example', 'config', '-q'],
            cwd=ROOT, env=env, capture_output=True, text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('METABASE_DB_PASSWORD', result.stderr)


if __name__ == '__main__':
    unittest.main()
