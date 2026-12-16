"""Host-side Compose/config/bootstrap checks; no Docker daemon or data access."""
import configparser
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


def config(profile=False):
    args = ['docker', 'compose', '--env-file', '.env.example']
    if profile:
        args += ['--profile', 'orchestration']
    result = subprocess.run(args+['config', '--no-path-resolution', '--format', 'json'], cwd=ROOT,
                            check=True, capture_output=True, text=True)
    return json.loads(result.stdout)


class AirflowConfigTests(unittest.TestCase):
    def test_disabled_profile_does_not_add_default_services(self):
        self.assertEqual(set(config()['services']), {'clickhouse', 'minio', 'metabase', 'metabase-postgres'})

    def test_all_existing_services_are_preserved(self):
        result = subprocess.run(
            ['docker', 'compose', '--env-file', '.env.example', '-f',
             'tests/airflow/fixtures/core-compose.yaml', 'config',
             '--no-path-resolution', '--format', 'json'],
            cwd=ROOT, check=True, capture_output=True, text=True,
        )
        expected = json.loads(result.stdout)
        current = config(True)
        for name, service in expected['services'].items():
            self.assertEqual(current['services'][name], service)
        for name, volume in expected['volumes'].items():
            # Project-name prefixes differ for the nested fixture; preserve declarations.
            self.assertIn(name, current['volumes'])

    def test_profile_is_local_and_no_automatic_restart(self):
        services = config(True)['services']
        airflow = {k: v for k, v in services.items() if k.startswith('airflow-')}
        self.assertEqual(set(airflow), {'airflow-init','airflow-api-server','airflow-scheduler','airflow-dag-processor'})
        for name, service in airflow.items():
            self.assertEqual(service['image'], 'apache/airflow:3.4.0-python3.12')
            self.assertEqual(service['restart'], 'no')
            self.assertEqual(service['profiles'], ['orchestration'])
            self.assertIn('default', service['networks'])
            env = service['environment']
            if name == 'airflow-scheduler':
                self.assertEqual(env['CLICKHOUSE_USER'], 'mobility_processing')
                self.assertEqual(env['MINIO_USER'], 'mobility_processing')
                self.assertEqual(env['PUBLICATION_DB_HOST'], 'metabase-postgres')
            else:
                self.assertNotIn('CLICKHOUSE_PASSWORD', env)
                self.assertNotIn('MINIO_PASSWORD', env)
            for key in ('AIRFLOW_GOLD_CLICKHOUSE_PASSWORD', 'AIRFLOW_GOLD_READ_PASSWORD'):
                self.assertEqual(key in env, name == 'airflow-scheduler')
            sockets = [v for v in service.get('volumes', []) if v['target']=='/var/run/docker.sock']
            self.assertEqual(bool(sockets), name == 'airflow-scheduler')
            self.assertNotIn('METABASE_DB_PASSWORD', env)
            if name != 'airflow-init':
                self.assertNotIn('AIRFLOW_ADMIN_PASSWORD', env)
            if name != 'airflow-init':
                self.assertIn('healthcheck', service)
                self.assertTrue(any(v['target']=='/opt/airflow/dags' and v['read_only'] for v in service['volumes']))
        port, = airflow['airflow-api-server']['ports']
        self.assertEqual(port['host_ip'], '127.0.0.1')
        self.assertEqual(str(port['published']), '8080')
        self.assertIn('airflow_logs', config(True)['volumes'])
        self.assertIn('airflow_auth', config(True)['volumes'])

    def test_local_executor_uses_current_airflow3_architecture(self):
        cfg = configparser.ConfigParser()
        cfg.read(ROOT/'infra/airflow/airflow.cfg')
        self.assertEqual(cfg['core']['executor'], 'LocalExecutor')
        self.assertEqual(cfg['core']['parallelism'], '2')
        self.assertEqual(config(True)['services']['airflow-api-server']['command'], ['api-server'])
        self.assertEqual(config(True)['services']['airflow-dag-processor']['command'], ['dag-processor'])
        self.assertFalse(any('redis' in name or 'worker' in name for name in config(True)['services']))

    def test_auth_initialization_preserves_existing_credentials(self):
        spec = importlib.util.spec_from_file_location('bootstrap', ROOT/'infra/airflow/initialize.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'auth.json'
            module.ensure_auth(path, 'test-only-not-a-real-password')
            first = path.read_bytes()
            module.ensure_auth(path, 'test-only-not-a-real-password')
            self.assertEqual(path.read_bytes(), first)
            with self.assertRaisesRegex(RuntimeError, 'instead of rotating'):
                module.ensure_auth(path, 'different-test-value')
            self.assertEqual(path.read_bytes(), first)


    def test_prepare_env_is_additive_and_idempotent(self):
        spec = importlib.util.spec_from_file_location('prepare', ROOT/'infra/airflow/prepare_env.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as tmp:
            module.ROOT = Path(tmp)
            path = module.ROOT / '.env'
            original = 'METABASE_DB_PASSWORD=test-existing-value\nAIRFLOW_JWT_SECRET=test-existing-jwt\n'
            path.write_text(original)
            with patch('builtins.print'):
                module.main()
                first = path.read_text()
                module.main()
            self.assertTrue(first.startswith(original))
            self.assertEqual(first, path.read_text())
            self.assertEqual(first.count('AIRFLOW_JWT_SECRET='), 1)
