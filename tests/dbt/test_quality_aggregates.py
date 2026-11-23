"""Offline checks of actual quality SQL and its pre-materialization guard."""
from pathlib import Path
from types import SimpleNamespace
import unittest
from dbt.clients.jinja import get_rendered, get_template
from dbt_common.exceptions import CompilationError

ROOT = Path(__file__).resolve().parents[2]
FLAGS = ['is_invalid_duration', 'is_zero_distance', 'is_extreme_distance',
         'is_suspicious_speed', 'is_missing_passenger_count', 'is_negative_fare',
         'is_negative_total', 'is_pickup_outside_source_month']


def module(rows=(3, 3, 3)):
    def reject(message):
        raise CompilationError(message)
    context = dict(m15_quality_flags=lambda: FLAGS,
                   m15_quality_excluded=lambda: '('+' OR '.join(FLAGS)+')',
                   ref=lambda name: 'mobility_dbt.'+name,
                   source=lambda db, name: db+'.'+name, execute=True,
                   run_query=lambda sql: SimpleNamespace(rows=[rows]),
                   exceptions=SimpleNamespace(raise_compiler_error=reject))
    return get_template((ROOT/'dbt/macros/m15_quality.sql').read_text(), context).make_module(context)


class QualityTests(unittest.TestCase):
    def test_daily_counts_or_once_and_preserves_original_date(self):
        sql = module().dbt_macro__m15_quality_daily_select('2024-01-01')
        self.assertIn('toDate32(tpep_pickup_datetime) AS pickup_date', sql)
        self.assertIn('count() AS total_trips', sql)
        self.assertIn('countIf(NOT ('+' OR '.join(FLAGS)+')) AS valid_trips', sql)
        self.assertIn('countIf(('+' OR '.join(FLAGS)+')) AS excluded_trips', sql)
        self.assertIn("WHERE source_month = toDate('2024-01-01')", sql)
        self.assertNotIn('WHERE pickup_date', sql)

    def test_reason_rows_include_zeros_and_monthly_denominators(self):
        sql = module().dbt_macro__m15_quality_reasons_select('2024-02-01')
        for flag in FLAGS:
            self.assertIn('countIf('+flag+') AS '+flag+'_count', sql)
            self.assertIn("tuple('"+flag+"', "+flag+'_count)', sql)
        self.assertIn('total_trips, valid_trips, excluded_trips', sql)
        self.assertNotIn('HAVING', sql)
        self.assertIn('ARRAY JOIN', sql)

    def test_guard_rejects_empty_duplicates_and_raw_mismatch(self):
        for row in [(0, 0, 0), (3, 2, 3), (3, 3, 4)]:
            with self.subTest(row=row), self.assertRaises(CompilationError):
                module(row).dbt_macro__m15_quality_require_source('2024-01-01')
        module().dbt_macro__m15_quality_require_source('2024-01-01')

    def test_initial_and_incremental_use_identical_month_scope(self):
        for kind, keys in [('daily', ['source_month','pickup_date']),
                           ('reasons', ['source_month','quality_reason'])]:
            config, guards = {}, []
            def configure(**kwargs):
                config.update(kwargs)
                return ''
            context = dict(config=configure, m15_processing_month=lambda:'2024-02-01',
                           m15_quality_require_source=lambda month:guards.append(month))
            context['m15_quality_'+kind+'_select'] = getattr(module(), 'dbt_macro__m15_quality_'+kind+'_select')
            sql = get_rendered((ROOT/'dbt/models/gold'/('agg_yellow_taxi_quality_'+kind+'.sql')).read_text(), context)
            self.assertEqual(guards, ['2024-02-01'])
            self.assertEqual(config['incremental_strategy'], 'insert_overwrite')
            self.assertEqual(config['partition_by'], 'toYYYYMM(source_month)')
            self.assertEqual(config['order_by'], keys)
            self.assertEqual(config['on_schema_change'], 'fail')
            self.assertFalse(config['full_refresh'])
            self.assertIn("source_month = toDate('2024-02-01')", sql)
