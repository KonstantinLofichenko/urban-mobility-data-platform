"""Focused Gold selection/reconciliation checks, with no dbt or database execution."""
from contextlib import nullcontext
import os
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from src import gold_pipeline as gold
from src.ingest_yellow_taxi import IngestionError


def counts():
    return dict({flag + '_count':0 for flag in gold.QUALITY_FLAGS},
                total=10,business=9,valid=7,excluded=3,is_missing_passenger_count_count=2,is_negative_total_count=1)


class GoldPipelineTests(unittest.TestCase):
    def test_business_and_quality_totals_are_distinct(self):
        expected = counts()
        def rows(client, sql):
            if 'sum(trip_count)' in sql:
                return [{'n':9}]
            if 'sum(total_trips)' in sql:
                return [{'total':10,'valid':7,'excluded':3}]
            return [dict(quality_reason=f,issue_trip_count=expected[f + '_count'],total_trips=10,
                         valid_trips=7,excluded_trips=3) for f in gold.QUALITY_FLAGS]
        with patch.object(gold.run_silver,'rows',side_effect=rows):
            gold.verify_gold(Mock(),'2024-04-01',expected)

    def test_mismatch_blocks_acceptance(self):
        with patch.object(gold.run_silver,'rows',return_value=[{'n':7}]):
            with self.assertRaises(IngestionError):
                gold.verify_gold(Mock(),'2024-04-01',counts(),'gold_business')

    def test_flag_definitions_match_existing_models(self):
        root=Path(__file__).resolve().parents[1]
        sql=(root/'dbt/models/intermediate/int_yellow_taxi_valid_trips.sql').read_text()
        predicate=sql.split('WHERE NOT',1)[1]
        self.assertNotIn('is_missing_passenger_count',predicate)
        self.assertTrue(all(f in predicate for f in gold.BUSINESS_FLAGS))
        macro=(root/'dbt/macros/m15_quality.sql').read_text().split('{% endmacro %}',1)[0]
        self.assertTrue(all(f in macro for f in gold.QUALITY_FLAGS))

    def test_only_selected_models_with_month_and_separate_temp_paths(self):
        client=Mock();runtime=Mock(dsn='offline')
        reader=Mock(return_value=({'expected_rows':10},'a'*64))
        with patch.object(gold,'shared_source_locks',return_value=nullcontext(Mock())), \
             patch.object(gold,'ClickHouse',return_value=client), \
             patch.object(gold,'expected_counts',return_value=counts()), \
             patch.object(gold,'verify_gold'), \
             patch.object(gold.run_silver,'schema_columns',return_value=[{'name':'source_month'}]), \
             patch.object(gold.run_silver,'fingerprint',return_value=[]), \
             patch.object(gold.run_silver,'execute_dbt',return_value=0) as execute, \
             patch.dict(os.environ,{'CLICKHOUSE_HOST':'offline','CLICKHOUSE_PORT':'8123'}):
            gold.run('gold_business','2024-04-01',runtime,reader)
        command,env=execute.call_args.args
        a=command.index('--select')+1;b=command.index('--project-dir')
        self.assertEqual(command[a:b],gold.MODELS['gold_business'])
        self.assertIn('2024-04-01',command[-1])
        self.assertNotIn('--full-refresh',command)
        self.assertIn('gold_business-',env['DBT_TARGET_PATH'])

    def test_expected_count_aliases_do_not_shadow_silver_columns(self):
        row = dict(counts())
        row.pop('total')
        with patch.object(gold.run_silver, 'scoped_stats', return_value=(10, 10, 0)), patch.object(gold.run_silver, 'rows', return_value=[row]) as query:
            actual = gold.expected_counts(Mock(), '2024-04-01', 10)
        sql = query.call_args.args[1]
        for flag in gold.QUALITY_FLAGS:
            self.assertIn(f'countIf({flag}) AS {flag}_count', sql)
            self.assertNotRegex(sql, rf'AS {flag}(?:,| FROM)')
            self.assertEqual(actual[flag + '_count'], row[flag + '_count'])
        self.assertEqual(actual['total'], 10)
