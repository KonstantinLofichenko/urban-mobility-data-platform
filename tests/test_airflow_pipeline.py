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
