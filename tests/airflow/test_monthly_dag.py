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
            'download_source': {'check_source'},
            'check_source': {'require_processing', 'bronze_to_raw'},
            'require_processing': {'bronze_to_raw'},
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

    def test_dispatch_preserves_explicit_month_and_mode(self):
        from unittest.mock import Mock
        import docker
        result = dict(month='2024-02-01', digest='a'*64, mode='validation-only', status='existing-raw-verified', source_file='/workspace/data/input/yellow_tripdata_2024-02.parquet')
        child = Mock(status='exited')
        child.wait.return_value = {'StatusCode': 0}
        child.logs.return_value = ('PIPELINE_RESULT '+__import__('json').dumps(result)).encode()
        client = Mock()
        client.containers.run.return_value = child
        names = ['PUBLICATION_BACKEND','PUBLICATION_PROCESSING_ENABLED','PUBLICATION_MIGRATION_SHA256',
                 'PUBLICATION_DB_HOST','PUBLICATION_DB_PORT','PUBLICATION_DB_PASSWORD',
                 'CLICKHOUSE_URL','CLICKHOUSE_HOST','CLICKHOUSE_PORT','CLICKHOUSE_USER','CLICKHOUSE_PASSWORD',
                 'PUBLICATION_CLICKHOUSE_USER','DBT_ENV_SECRET_PUBLICATION_CLICKHOUSE_PASSWORD',
                 'DBT_ENV_SECRET_CLICKHOUSE_PASSWORD','CLICKHOUSE_DBT_SCHEMA','MINIO_ENDPOINT_URL','MINIO_USER','MINIO_PASSWORD',
                 'DBT_TARGET_PATH','DBT_LOG_PATH','PUBLICATION_HOST_PROJECT_DIR','PUBLICATION_RUNNER_IMAGE','PUBLICATION_RUNNER_NETWORK']
        env = {n:'offline' for n in names}
        env['PUBLICATION_HOST_PROJECT_DIR'] = '/repo'
        env.update(AIRFLOW_GOLD_CLICKHOUSE_USER='gold-build', AIRFLOW_GOLD_CLICKHOUSE_PASSWORD='gold-secret',
                   AIRFLOW_GOLD_READ_USER='gold-reader', AIRFLOW_GOLD_READ_PASSWORD='reader-secret')
        params = dict(processing_month='2024-02-01',execution_mode='validation-only')
        with patch.dict(os.environ,env), patch.object(workflow,'get_current_context',return_value={'params':params}), patch.object(docker,'from_env',return_value=client):
            self.assertEqual(workflow.dispatch('bronze_to_raw', result), result)
            args, kw = client.containers.run.call_args
            self.assertIn('2024-02-01', args[1])
            self.assertIn('validation-only', args[1])
            self.assertIn('--source-file', args[1])
            self.assertIn(result['source_file'], args[1])
            self.assertEqual(kw['volumes']['/repo/data']['mode'], 'ro')
            self.assertEqual(kw['entrypoint'], ['python','-m','src.airflow_pipeline'])
            # The cache is shared across child containers; only download writes it.
            downloaded = dict(result, status='source-downloaded')
            downloaded.pop('digest')
            child.logs.return_value = ('PIPELINE_RESULT '+__import__('json').dumps(downloaded)).encode()
            workflow.dispatch('download_source')
            _, download_kw = client.containers.run.call_args
            self.assertEqual(download_kw['volumes']['/repo/data/input'],
                             {'bind': '/workspace/data/input', 'mode': 'rw'})
            workflow.dispatch('check_source', downloaded)
            check_args, check_kw = client.containers.run.call_args
            self.assertIn(downloaded['source_file'], check_args[1])
            self.assertNotIn('--digest', check_args[1])
            self.assertEqual(check_kw['volumes']['/repo/data']['mode'], 'ro')
            workflow.dispatch('gold_business', result)
            _, gold_kw = client.containers.run.call_args
            self.assertEqual(gold_kw['environment']['PUBLICATION_CLICKHOUSE_USER'], 'gold-build')
            self.assertNotIn('GOLD_READ_PASSWORD', gold_kw['environment'])
            self.assertNotIn('gold-secret', kw['environment'].values())
            workflow.dispatch('validate_publication', result)
            _, final_kw = client.containers.run.call_args
            self.assertEqual(final_kw['environment']['GOLD_READ_USER'], 'gold-reader')
            self.assertNotIn('gold-secret', final_kw['environment'].values())
            child.wait.return_value = {'StatusCode': 1}
            with self.assertRaises(RuntimeError):
                workflow.dispatch('bronze_to_raw', result)
        child.remove.assert_called()
        for task in workflow.dag.tasks:
            self.assertEqual(task.trigger_rule.value, 'all_success')

    def test_preparation_gate_skips_warehouse_tasks(self):
        gate = workflow.dag.get_task('require_processing')
        self.assertFalse(gate.python_callable({'mode':'preparation'}))
        self.assertTrue(gate.python_callable({'mode':'processing'}))
        self.assertEqual(workflow.dag.params['execution_mode'], 'preparation')

    def test_processing_rejects_missing_approval_before_docker(self):
        with patch.object(workflow, 'get_current_context', return_value={'params':{
            'processing_month':'2024-04-01','execution_mode':'processing','approve_manifest_sha256':''}}):
            with self.assertRaisesRegex(ValueError, 'explicitly approved'):
                workflow.dispatch('download_source')
