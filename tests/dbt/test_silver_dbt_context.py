"""Offline regression using the real project/profile, ClickHouse adapter and dbt context."""
import json
import os
from pathlib import Path
import shutil
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from dbt.cli.main import dbtRunner
from dbt.clients.jinja import get_rendered, get_template
from dbt.config.runtime import RuntimeConfig
from dbt.context.providers import generate_runtime_model_context
from dbt.flags import get_flags
from dbt_common.exceptions import CompilationError

ROOT = Path(__file__).resolve().parents[2]


class ActualDbtContextRegression(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.directory = Path(cls.temp.name)
        # Use the actual ignored profile when available. The checked-in example
        # provides the same HTTP configuration in clean checkouts/CI.
        profiles = ROOT / 'dbt'
        if not (profiles / 'profiles.yml').exists():
            profiles = cls.directory / 'profiles'
            profiles.mkdir()
            shutil.copyfile(ROOT / 'dbt/profiles.yml.example', profiles / 'profiles.yml')
        cls.environment = patch.dict(os.environ, {
            'CLICKHOUSE_USER': 'offline', 'DBT_ENV_SECRET_CLICKHOUSE_PASSWORD': 'offline',
            'PUBLICATION_CLICKHOUSE_USER': 'offline',
            'DBT_ENV_SECRET_PUBLICATION_CLICKHOUSE_PASSWORD': 'offline',
            'CLICKHOUSE_DBT_SCHEMA': 'mobility_dbt',
            'M14_SILVER_PREFLIGHT': json.dumps(dict(month='2024-02-01', schema='mobility_dbt',
                                                  raw_digest='a'*64, nonce='b'*32,
                                                  issued_at=time.time())),
        })
        cls.environment.start()
        cls.addClassCleanup(cls.environment.stop)
        cls.network = patch('dbt.adapters.clickhouse.connections.get_db_client',
                            side_effect=AssertionError('Offline regression must not open ClickHouse'))
        cls.network_mock = cls.network.start()
        cls.addClassCleanup(cls.network.stop)
        # Parse only: never run/compile through an adapter task or materialization.
        result = dbtRunner().invoke([
            'parse', '--project-dir', str(ROOT / 'dbt'), '--profiles-dir', str(profiles),
            '--target', 'dev', '--no-partial-parse',
            '--target-path', str(cls.directory / 'target'),
            '--log-path', str(cls.directory / 'logs'),
            '--vars', '{"processing_month":"2024-02-01"}',
        ])
        if not result.success:
            raise AssertionError('Offline parse of actual project/profile failed')
        cls.config = RuntimeConfig.from_args(get_flags())
        cls.manifest = result.result

    def context(self):
        node = self.manifest.nodes['model.urban_mobility.fct_yellow_taxi_trips']
        return generate_runtime_model_context(node, self.config, self.manifest)

    def test_original_expression_reproduces_actual_compilation_failure(self):
        context = self.context()
        self.assertEqual(self.config.credentials.type, 'clickhouse')
        self.assertEqual(self.config.credentials.driver, 'http')
        self.assertEqual(self.config.target_name, 'dev')
        self.assertEqual(self.config.credentials.schema, 'mobility_dbt')
        self.assertNotIn('timezone', context['modules']['datetime'])
        self.assertIn('utc', context['modules']['pytz'])
        original = '{{ modules.datetime.datetime.now(modules.datetime.timezone.utc).timestamp() }}'
        with self.assertRaisesRegex(CompilationError, 'timezone'):
            get_rendered(original, context)
        self.network_mock.assert_not_called()

    def test_fixed_model_compiles_with_actual_dbt_context_without_database_io(self):
        context = self.context()
        query = Mock(return_value=SimpleNamespace(rows=[(5,)]))
        # Stub only the database query. Keep dbt modules, vars, flags, env_var,
        # this, config, ref and exception handling from the real runtime context.
        context['run_query'] = lambda sql: query(sql)
        macro = ROOT / 'dbt/macros/m14_require_silver_preflight.sql'
        module = get_template(macro.read_text(), context).make_module(context)
        context['m14_require_silver_preflight'] = module.dbt_macro__m14_require_silver_preflight
        node = self.manifest.nodes['model.urban_mobility.fct_yellow_taxi_trips']
        sql = get_rendered(node.raw_code, context, node)
        self.assertIn("WHERE source_month = toDate('2024-02-01')", sql)
        self.assertIn('int_yellow_taxi_quality', sql)
        self.assertFalse(node.config.full_refresh)
        self.assertEqual(node.config.on_schema_change, 'fail')
        self.assertEqual(node.config.incremental_strategy, 'insert_overwrite')
        query.assert_called_once()
        self.network_mock.assert_not_called()

    @unittest.skipUnless(hasattr(time, 'tzset'), 'Requires POSIX process timezone control')
    def test_exported_utc_clock_is_independent_of_local_timezone(self):
        context = self.context()
        original = os.environ.get('TZ')
        try:
            for timezone in ('UTC', 'Europe/Moscow', 'America/New_York'):
                with self.subTest(timezone=timezone):
                    os.environ['TZ'] = timezone
                    time.tzset()
                    before = time.time()
                    rendered = get_rendered(
                        '{{ modules.datetime.datetime.now(modules.pytz.utc).timestamp() }}', context)
                    after = time.time()
                    self.assertGreaterEqual(float(rendered), before - 1)
                    self.assertLessEqual(float(rendered), after + 1)
        finally:
            if original is None:
                os.environ.pop('TZ', None)
            else:
                os.environ['TZ'] = original
            time.tzset()
        self.network_mock.assert_not_called()
