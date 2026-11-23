"""Offline SQL/grain/config checks and a partition-replacement rehearsal."""
import copy
from pathlib import Path
from types import SimpleNamespace
import unittest

from dbt.clients.jinja import get_rendered, get_template
from dbt.context.base import get_context_modules
from dbt_common.exceptions import CompilationError
from dbt_common.exceptions.macros import MacroReturn
import yaml

ROOT=Path(__file__).resolve().parents[2]
MACROS=ROOT/'dbt/macros/m15_gold.sql'
GRAINS={'daily':['source_month','pickup_date'], 'hourly':['source_month','pickup_date','pickup_hour'], 'zone':['source_month','pickup_location_id']}

def render(kind,month='2024-02-01',execute=True,full_refresh=False,incremental=True):
    config={}
    def configure(**kwargs):
        config.update(kwargs)
        return ''
    def return_value(value):
        raise MacroReturn(value)
    def reject(message):
        raise CompilationError(message)
    context=dict(config=configure,var=lambda name,default=None:month,execute=execute,
                 flags=SimpleNamespace(FULL_REFRESH=full_refresh),modules=get_context_modules(),
                 ref=lambda name:'`mobility_dbt`.`'+name+'`',is_incremental=lambda:incremental,
                 exceptions=SimpleNamespace(raise_compiler_error=reject),**{'return':return_value})
    module=get_template(MACROS.read_text(),context).make_module(context)
    def processing_month():
        try: return module.dbt_macro__m15_processing_month()
        except MacroReturn as result: return result.value
    context.update(m15_processing_month=processing_month,m15_trip_metrics=module.dbt_macro__m15_trip_metrics)
    return get_rendered((ROOT/'dbt/models/gold'/('agg_yellow_taxi_'+kind+'.sql')).read_text(),context),config

class GoldTests(unittest.TestCase):
    def test_config_grain_and_shared_source(self):
        for kind,grain in GRAINS.items():
            with self.subTest(kind=kind):
                sql,config=render(kind)
                self.assertEqual(config['materialized'],'incremental')
                self.assertEqual(config['incremental_strategy'],'insert_overwrite')
                self.assertEqual(config['partition_by'],'toYYYYMM(source_month)')
                self.assertEqual(config['engine'],'MergeTree()')
                self.assertEqual(config['order_by'],grain)
                self.assertEqual(config['on_schema_change'],'fail')
                self.assertFalse(config['full_refresh'])
                self.assertIn('GROUP BY '+', '.join(grain),sql)
                self.assertIn('`int_yellow_taxi_valid_trips`',sql)
                self.assertNotIn('is_invalid_duration',sql)

    def test_initial_and_incremental_scope_identical_complete_month(self):
        for kind in GRAINS:
            initial,_=render(kind,incremental=False)
            incremental,_=render(kind,incremental=True)
            self.assertEqual(initial,incremental)
            self.assertIn("source_month = toDate('2024-02-01')",initial)

    def test_missing_invalid_month_and_full_refresh_rejected(self):
        for month in (None,'','2024-2-01','2024-02-02','2024-13-01',20240201,"2024-02-01');DROP TABLE x;--"):
            with self.subTest(month=month),self.assertRaises(CompilationError): render('daily',month)
        with self.assertRaises(CompilationError): render('zone',full_refresh=True)

    def test_parse_without_month_is_offline(self):
        for kind in GRAINS: render(kind,month=None,execute=False)

    def test_metrics_are_shared_and_null_safe(self):
        for kind in GRAINS:
            sql,_=render(kind)
            for expression in ['count() AS trip_count','sum(total_amount) AS total_revenue',
                               'sum(fare_amount) AS total_fare_amount','avgOrNull(average_speed_mph)',
                               'avgOrNull(trip_duration_seconds)','count(average_speed_mph)']:
                self.assertIn(expression,sql)
            self.assertNotIn('/ trip_count',sql)

    def test_yaml_grain_reconciliation_and_relationships(self):
        models=yaml.safe_load((ROOT/'dbt/models/gold/yellow_taxi_aggregates.yml').read_text())['models']
        for kind,grain in GRAINS.items():
            model=next(m for m in models if m['name']=='agg_yellow_taxi_'+kind)
            self.assertIn('m15_trip_count_reconciliation',model['data_tests'])
            self.assertTrue(any(isinstance(test,dict) and 'm15_metric_reconciliation' in test for test in model['data_tests']))
            self.assertEqual(model['data_tests'][0]['m15_unique_grain']['arguments']['columns'],grain)
            for name in grain:
                self.assertIn('not_null',next(c for c in model['columns'] if c['name']==name)['data_tests'])
        zone=next(m for m in models if m['name']=='agg_yellow_taxi_zone')
        field=next(c for c in zone['columns'] if c['name']=='pickup_location_id')
        self.assertIn('relationships',str(field['data_tests']))

    def test_view_preserves_unmatched_ids_under_join_defaults(self):
        sql=(ROOT/'dbt/models/gold/vw_yellow_taxi_zone_analytics.sql').read_text()
        self.assertIn('LEFT JOIN',sql)
        for field in ['borough','zone_name','service_zone']:
            self.assertIn('toNullable('+field+')',sql)
        self.assertIn('coalesce(d.zone_match, 0)',sql)
        self.assertNotIn('WHERE',sql)

    def test_replacement_and_idempotency_for_all_grains(self):
        # Logical rehearsal only: live adapter behaviour is already covered by M1.4 tests.
        for kind,grain in GRAINS.items():
            january=dict(source_month='2024-01-01',pickup_date='2024-01-01',pickup_hour=1,pickup_location_id=1,trip_count=2)
            old=dict(source_month='2024-02-01',pickup_date='2024-02-01',pickup_hour=1,pickup_location_id=1,trip_count=3)
            changed=dict(source_month='2024-02-01',pickup_date='2024-02-02',pickup_hour=2,pickup_location_id=2,trip_count=5)
            data=[copy.deepcopy(january),old]
            for _ in range(2):
                render(kind)
                data=[row for row in data if row['source_month']!='2024-02-01']+[copy.deepcopy(changed)]
                self.assertEqual(data,[january,changed])
                self.assertEqual(len({tuple(row[k] for k in grain) for row in data}),2)
