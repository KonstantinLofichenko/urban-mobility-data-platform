"""Run inside the pinned Airflow image; no database, network, or service required."""
import copy
import importlib
import os
from pathlib import Path
import socket
import subprocess
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, '/opt/airflow/dags')
workflow = importlib.import_module('yellow_taxi_monthly_pipeline')


class MonthlyDagTests(unittest.TestCase):
    def test_dag_import_and_exact_task_graph(self):
        expected = {
            'check_source': {'bronze_to_raw'},
            'bronze_to_raw': {'raw_to_silver'},
            'raw_to_silver': {'gold_business', 'gold_quality'},
            'gold_business': {'validate_publication'},
            'gold_quality': {'validate_publication'},
            'validate_publication': set(),
        }
        self.assertEqual(workflow.dag.dag_id, 'yellow_taxi_monthly_pipeline')
        self.assertEqual(set(workflow.dag.task_dict), set(expected))
        for name, downstream in expected.items():
            self.assertEqual(workflow.dag.get_task(name).downstream_task_ids, downstream)

    def test_scheduler_discovery_has_no_import_errors(self):
        from airflow.dag_processing.dagbag import DagBag
        bag = DagBag(dag_folder='/opt/airflow/dags')
        self.assertEqual(bag.import_errors, {})
        self.assertEqual(set(bag.dags), {'yellow_taxi_monthly_pipeline'})

    def test_manual_only_and_nonoverlapping_configuration(self):
        self.assertIsNone(workflow.dag.schedule)
        self.assertFalse(workflow.dag.catchup)
        self.assertEqual(workflow.dag.max_active_runs, 1)
        self.assertEqual(workflow.dag.max_active_tasks, 2)
        self.assertTrue(workflow.dag.is_paused_upon_creation)
        for task in workflow.dag.tasks:
            self.assertEqual(task.retries, 0)

    def test_valid_months_are_returned_unchanged(self):
        for month in ['2024-01-01', '2024-02-01', '2024-12-01']:
            self.assertEqual(workflow.validate_processing_month(month), month)
            param = copy.deepcopy(workflow.dag.params.get_param('processing_month'))
            self.assertEqual(param.resolve(month), month)

    def test_invalid_and_missing_months_fail(self):
        for month in [None, '', '2024-2-01', '2024-02-02', '2024-02-30',
                      '2024-13-01', '0000-01-01', 20240201, True,
                      '2024-02-01T00:00:00', "2024-02-01'; select 1"]:
            with self.subTest(month=month), self.assertRaises(ValueError):
                workflow.validate_processing_month(month)
        with self.assertRaises(Exception):
            workflow.dag.params.validate()  # mandatory parameter has no default

    def test_all_placeholders_only_log_and_preserve_month(self):
        with patch.object(workflow, 'get_current_context', return_value={'params': {'processing_month': '2024-02-01'}}), \
             patch.object(subprocess, 'run', side_effect=AssertionError('no commands')), \
             patch.object(os, 'system', side_effect=AssertionError('no shell')), \
             patch.object(socket.socket, 'connect', side_effect=AssertionError('no network')), \
             self.assertLogs(workflow.LOG, level='INFO') as logs:
            month = workflow.dag.get_task('check_source').python_callable()
            raw = workflow.dag.get_task('bronze_to_raw').python_callable(month)
            silver = workflow.dag.get_task('raw_to_silver').python_callable(raw)
            business = workflow.dag.get_task('gold_business').python_callable(silver)
            quality = workflow.dag.get_task('gold_quality').python_callable(silver)
            result = workflow.dag.get_task('validate_publication').python_callable(business, quality)
        self.assertEqual(result, '2024-02-01')
        self.assertEqual(len(logs.output), 6)
        self.assertTrue(all('processing_month=2024-02-01' in line and 'successful placeholder completion' in line for line in logs.output))

    def test_branch_month_disagreement_fails(self):
        with self.assertRaisesRegex(ValueError, 'same processing_month'):
            workflow.dag.get_task('validate_publication').python_callable('2024-01-01', '2024-02-01')
