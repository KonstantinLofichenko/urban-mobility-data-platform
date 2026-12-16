"""Focused runtime dispatch checks using existing unittest and synthetic state."""
import unittest
from unittest.mock import Mock, patch
from src import airflow_pipeline as pipeline
from src.ingest_yellow_taxi import IngestionError


class PipelineTests(unittest.TestCase):
    def test_silver_validation_uses_existing_dry_run(self):
        runtime = Mock()
        runtime.silver.return_value = dict(status='preflight-only', rows=7)
        with patch.object(pipeline, 'ProductionRuntime', return_value=runtime), patch.object(pipeline, 'publication', return_value=({}, 'a'*64)):
            result = pipeline.execute('raw_to_silver','2024-02-01',digest='a'*64)
        runtime.silver.assert_called_once_with('2024-02-01',expected_raw_digest='a'*64,dry_run=True)
        self.assertEqual(result['mode'],'validation-only')
        runtime.load.assert_not_called()

    def test_missing_digest_prevents_dispatch(self):
        with patch.object(pipeline,'ProductionRuntime') as runtime:
            with self.assertRaises(IngestionError):
                pipeline.execute('bronze_to_raw','2024-02-01')
            runtime.return_value.load.assert_not_called()

    def test_real_load_rejects_changed_plan(self):
        runtime = Mock()
        runtime.load.return_value = dict(digest='b'*64)
        with patch.object(pipeline,'ProductionRuntime',return_value=runtime), patch.object(pipeline,'source_path',return_value='/unused'):
            with self.assertRaisesRegex(IngestionError,'plan changed'):
                pipeline.execute('bronze_to_raw','2024-02-01',validation_only=False,digest='a'*64)
        runtime.load.assert_called_once_with('/unused',dry_run=True)

    def test_download_is_not_manifest_approval_or_processing(self):
        with patch.object(pipeline, 'download', return_value=dict(source_file='/input/file',source_sha256='a'*64,rows=2,status='source-downloaded')), patch.object(pipeline, 'ProductionRuntime') as runtime:
            result = pipeline.execute('download_source', '2024-04-01')
        runtime.assert_not_called()
        self.assertNotIn('digest', result)
        self.assertEqual(result['mode'], 'validation-only')

    def test_new_month_plan_requires_explicit_manifest_approval(self):
        runtime = Mock()
        runtime.load.return_value = dict(action='new', digest='b'*64)
        with patch.object(pipeline, 'ProductionRuntime', return_value=runtime), patch.object(pipeline, 'source_path', return_value='/unused'):
            with self.assertRaisesRegex(IngestionError, 'manifest approval required'):
                pipeline.execute('check_source', '2024-04-01', validation_only=False,
                                 source_file='/unused', approval='')
        runtime.load.assert_called_once_with('/unused', dry_run=True)

    def test_preparation_uses_only_readonly_loader_and_logs_digest(self):
        runtime = Mock()
        runtime.load.return_value = dict(action='new',digest='c'*64,dataset={'source_month':'2024-04-01'})
        with patch.object(pipeline, 'ProductionRuntime', return_value=runtime), patch.object(pipeline, 'source_path', return_value='/unused'), self.assertLogs(pipeline.LOG, level='INFO') as logs:
            result = pipeline.execute('check_source','2024-04-01',source_file='/unused',preparation=True)
        runtime.load.assert_called_once_with('/unused',dry_run=True)
        self.assertEqual(result['mode'],'preparation')
        self.assertIn('c'*64, ' '.join(logs.output))
        self.assertEqual(result['digest'],'c'*64)

    def test_preparation_cannot_execute_warehouse_steps(self):
        with self.assertRaises(IngestionError):
            pipeline.execute('gold_business','2024-04-01',preparation=True)
