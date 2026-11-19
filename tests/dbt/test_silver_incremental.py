"""Offline Jinja and installed-adapter tests; no ClickHouse connection or DDL."""
import copy
import json
import time
from pathlib import Path
import re
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from jinja2 import Environment
from dbt.clients.jinja import get_rendered, get_template
from dbt.context.base import get_context_modules
from dbt_common.exceptions import CompilationError as CompilerError
from dbt.adapters.clickhouse.column import ClickHouseColumnChanges
import dbt.include.clickhouse

ROOT = Path(__file__).resolve().parents[2]
MODEL = ROOT / 'dbt/models/silver/fct_yellow_taxi_trips.sql'
PREFLIGHT = ROOT / 'dbt/macros/m14_require_silver_preflight.sql'
ADAPTER_MACROS = Path(dbt.include.clickhouse.__file__).parent / 'macros/materializations/incremental/incremental.sql'


def reject(message):
    raise CompilerError(message)


def render_model(month=None, *, execute=True, full_refresh=False, rows=5,
                 marker=None, preflight=True, incremental=True):
    config = {}
    def configure(**kwargs):
        config.update(kwargs)
        return ''
    query = Mock(return_value=SimpleNamespace(rows=[(rows,)]))
    if marker is None and preflight:
        marker = dict(month=month, schema='mobility_dbt', raw_digest='a'*64,
                      nonce='b'*32, issued_at=time.time())
    encoded = marker if isinstance(marker, str) else json.dumps(marker or {})
    def fromjson(value, default=None):
        try:
            return json.loads(value)
        except (ValueError, TypeError):
            return default
    context = dict(
        config=configure, var=lambda name, default=None: month,
        execute=execute, flags=SimpleNamespace(FULL_REFRESH=full_refresh),
        modules=get_context_modules(), run_query=lambda sql: query(sql),
        ref=lambda name: '`mobility_dbt`.`' + name + '`',
        is_incremental=lambda: incremental, this=SimpleNamespace(schema='mobility_dbt'),
        env_var=lambda name, default=None: encoded, fromjson=fromjson,
        exceptions=SimpleNamespace(raise_compiler_error=reject))
    module = get_template(PREFLIGHT.read_text(), context).make_module(context)
    context['m14_require_silver_preflight'] = module.dbt_macro__m14_require_silver_preflight
    sql = get_rendered(MODEL.read_text(), context)
    return sql, config, query


def overwrite_macro(partitions):
    """Render the REAL installed insert_overwrite macro using offline adapter doubles."""
    sql = ADAPTER_MACROS.read_text().split('{% macro clickhouse__incremental_insert_overwrite', 1)[1]
    sql = '{% macro clickhouse__incremental_insert_overwrite' + sql.split('{% endmacro %}', 1)[0] + '{% endmacro %}'
    class Relation:
        identifier = 'fct_yellow_taxi_trips'
        schema = 'mobility_dbt'
        def incorporate(self, **kwargs):
            return self
        def __str__(self):
            return '`mobility_dbt`.`fct_yellow_taxi_trips`'
    adapter = Mock()
    adapter.get_clickhouse_local_suffix.return_value = '_local'
    adapter.get_clickhouse_local_db_prefix.return_value = ''
    adapter.is_at_or_after_version.return_value = True
    module = Environment(extensions=['jinja2.ext.do']).from_string(sql).make_module(dict(
        adapter=adapter, this=Relation(), invocation_id='offline', execute=True,
        sql="SELECT * FROM upstream WHERE source_month=toDate('2024-02-01')",
        drop_relation_if_exists=lambda relation: '',
        statement=lambda name, caller: caller(),
        get_create_table_as_sql=lambda *args: 'CREATE TEMPORARY_RESULT',
        run_query=lambda query: SimpleNamespace(rows=[dict(partition_id=p) for p in partitions])))
    return str(module.clickhouse__incremental_insert_overwrite(Relation(), 'toYYYYMM(source_month)'))


class SilverIncrementalTests(unittest.TestCase):
    def test_required_month_start_and_injection_guards(self):
        for month in (None, '', '2024-2-01', '2024-02-02', '2024-00-01', '2024-13-01',
                      '2024-02-30', '2024-02-01T00:00:00', '1969-12-01', '2149-07-01',
                      "2024-02-01'); DROP TABLE raw; --", 20240201, True):
            with self.subTest(month=month), self.assertRaisesRegex(CompilerError, 'processing_month'):
                render_model(month)

    def test_initial_creation_is_explicitly_one_month(self):
        sql, config, query = render_model('2024-02-01', incremental=False)
        self.assertIn("WHERE source_month = toDate('2024-02-01')", sql)
        self.assertEqual(config['materialized'], 'incremental')
        self.assertEqual(config['incremental_strategy'], 'insert_overwrite')
        self.assertEqual(config['engine'], 'MergeTree()')
        self.assertEqual(config['order_by'], ['source_month', 'trip_row_id'])
        self.assertEqual(config['partition_by'], 'toYYYYMM(source_month)')
        self.assertEqual(config['on_schema_change'], 'fail')
        query.assert_called_once()
        self.assertIn("toDate('2024-02-01')", query.call_args.args[0])
        self.assertNotIn('2024-01-01', sql)
        self.assertNotIn('is_incremental()', MODEL.read_text())

    def test_months_at_date_bounds_are_valid(self):
        for month in ('1970-01-01', '2024-01-01', '2024-02-01', '2149-06-01'):
            sql, _, _ = render_model(month)
            self.assertIn(f"toDate('{month}')", sql)

    def test_parse_needs_no_variables_or_connections(self):
        _, _, query = render_model(execute=False)
        query.assert_not_called()

    def test_empty_month_fails_instead_of_silent_noop(self):
        with self.assertRaisesRegex(CompilerError, 'empty'):
            render_model('2024-02-01', rows=0)

    def test_full_refresh_rejected(self):
        with self.assertRaisesRegex(CompilerError, 'Full refresh'):
            render_model('2024-02-01', full_refresh=True)
        self.assertFalse(render_model('2024-02-01')[1]['full_refresh'])

    def test_actual_adapter_macro_replaces_only_returned_partition(self):
        sql = overwrite_macro(['202402'])
        self.assertIn("replace partition id '202402'", sql)
        self.assertNotIn('202401', sql)
        self.assertNotIn('DELETE', sql.upper())
        self.assertNotIn('UPDATE', sql.upper())
        self.assertIn('allow_replace_partition_from_empty_source = 1', sql)

    def test_actual_adapter_macro_does_not_clear_empty_month(self):
        self.assertNotIn('replace partition id', overwrite_macro([]))

    def test_adapter_schema_fail_policy(self):
        self.assertFalse(ClickHouseColumnChanges(on_schema_change='fail').has_conflicting_changes)
        for change in ('columns_to_add', 'columns_to_drop', 'columns_to_modify'):
            self.assertTrue(ClickHouseColumnChanges(on_schema_change='fail', **{change: ['changed']}).has_conflicting_changes)

    def test_full_value_partition_replacement_and_idempotency_offline(self):
        # Semantics rehearsal, not evidence of live ClickHouse atomicity.
        january = [dict(month='2024-01-01', id=101, fare=10), dict(month='2024-01-01', id=102, fare=12)]
        initial = [dict(month='2024-02-01', id=i, fare=10+i*5) for i in range(1,6)]
        changed = [dict(month='2024-02-01', id=i, fare=f) for i,f in [(1,15),(2,120),(3,25),(5,35),(6,40)]]
        target = copy.deepcopy(january + initial)
        for attempt in range(2):
            rendered, _, _ = render_model('2024-02-01')
            selected = re.search(r"WHERE source_month = toDate\('([^']+)'\)", rendered)[1]
            target = [r for r in target if r['month'] != selected] + copy.deepcopy(changed)
            self.assertEqual(target, january + changed)
            self.assertEqual(len({r['id'] for r in target}), 7)


    def test_incremental_uses_same_explicit_month_predicate(self):
        initial, _, _ = render_model('2024-02-01', incremental=False)
        incremental, _, _ = render_model('2024-02-01', incremental=True)
        self.assertEqual(initial, incremental)

    def test_direct_dbt_run_without_marker_fails(self):
        with self.assertRaisesRegex(CompilerError, 'preflight marker'):
            render_model('2024-02-01', preflight=False)

    def test_malformed_mismatched_expired_markers_fail(self):
        valid = dict(month='2024-02-01', schema='mobility_dbt', raw_digest='a'*64,
                     nonce='b'*32, issued_at=time.time())
        for value in ('broken json', '[]', '{}'):
            with self.subTest(marker=value), self.assertRaises(CompilerError):
                render_model('2024-02-01', marker=value)
        for key, value in [('month','2024-01-01'), ('schema','mobility'),
                           ('raw_digest','wrong'), ('nonce','wrong'),
                           ('issued_at',True), ('issued_at',time.time()-301),
                           ('issued_at',time.time()+30), ('issued_at',float('nan'))]:
            with self.subTest(key=key, value=value):
                marker = {**valid, key:value}
                with self.assertRaises(CompilerError):
                    render_model('2024-02-01', marker=marker)


if __name__ == '__main__':
    unittest.main()
