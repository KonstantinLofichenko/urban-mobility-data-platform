"""Offline downloader tests: tiny Parquet fixtures and mocked HTTP only."""
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from src import download_yellow_taxi as downloader
from src.ingest_yellow_taxi import IngestionError


class DownloadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        self.target = self.directory / 'yellow_tripdata_2024-04.parquet'
        sink = pa.BufferOutputStream()
        pq.write_table(pa.table({'id': [1, 2]}), sink)
        self.content = sink.getvalue().to_pybytes()

    def response(self, content=None, length=None):
        content = self.content if content is None else content
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.headers = {'Content-Length': str(len(content) if length is None else length)}
        response.iter_content.return_value = [content[:20], b'', content[20:]]
        return response

    def test_monthly_url_and_invalid_months(self):
        self.assertEqual(downloader.source_url('2024-04-01'),
                         'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-04.parquet')
        for month in ['2024-04', '2024-04-02', '2024-13-01', None]:
            with self.assertRaises(IngestionError):
                downloader.source_url(month)

    def test_download_then_reuse_in_shared_directory(self):
        with patch.object(downloader.requests, 'get', return_value=self.response()) as get:
            first = downloader.download('2024-04-01', self.directory)
        get.assert_called_once()
        self.assertEqual(first['source_file'], str(self.target.resolve()))
        self.assertEqual(first['rows'], 2)
        self.assertEqual(first['source_sha256'], hashlib.sha256(self.content).hexdigest())
        with patch.object(downloader.requests, 'get', side_effect=AssertionError('No HTTP on reuse')):
            reused = downloader.download('2024-04-01', self.directory)
        self.assertEqual(reused['status'], 'source-reused')
        self.assertEqual(list(self.directory.glob('*.part')), [])

    def test_invalid_or_empty_parquet_not_published(self):
        empty = pa.BufferOutputStream()
        pq.write_table(pa.table({'id': pa.array([], type=pa.int64())}), empty)
        for data in [b'<html>not a parquet file</html>', empty.getvalue().to_pybytes(), self.content[:-12]]:
            with self.subTest(data_length=len(data)), patch.object(downloader.requests, 'get', return_value=self.response(data)):
                with self.assertRaises(IngestionError):
                    downloader.download('2024-04-01', self.directory)
            self.assertFalse(self.target.exists())
            self.assertEqual(list(self.directory.glob('*.part')), [])

    def test_short_http_response_not_published(self):
        with patch.object(downloader.requests, 'get', return_value=self.response(length=len(self.content)+1)):
            with self.assertRaises(IngestionError):
                downloader.download('2024-04-01', self.directory)
        self.assertFalse(self.target.exists())
        self.assertEqual(list(self.directory.glob('*.part')), [])

    def test_interrupted_download_preserves_existing_invalid_file(self):
        self.target.write_bytes(b'old-invalid-input')
        response = self.response()
        response.iter_content.side_effect = requests.ConnectionError('interrupted')
        with patch.object(downloader.requests, 'get', return_value=response):
            with self.assertRaises(IngestionError):
                downloader.download('2024-04-01', self.directory)
        self.assertEqual(self.target.read_bytes(), b'old-invalid-input')
        self.assertEqual(list(self.directory.glob('*.part')), [])
