"""Offline checks for persisted HTTP identity and concurrent-reader probe checks."""
import threading
import unittest
from unittest.mock import Mock, patch
import requests
from src.ingest_yellow_taxi import ClickHouse, IngestionError
from tools.verify_clickhouse_partition import concurrent_readers


class TransportTests(unittest.TestCase):
    def test_exact_query_id_and_no_retry_after_connection_loss(self):
        ch=ClickHouse.__new__(ClickHouse)
        ch.url='http://offline.invalid'
        ch.session=Mock()
        ch.session.post.side_effect=requests.ConnectionError()
        with self.assertRaisesRegex(IngestionError,'persisted-id'):
            ch.execute('ALTER TABLE offline REPLACE PARTITION 1 FROM staging', query_id='persisted-id')
        ch.session.post.assert_called_once()
        self.assertEqual(ch.session.post.call_args.kwargs['params']['query_id'],'persisted-id')

    def test_probe_accepts_complete_snapshots_during_replacements(self):
        condition=threading.Condition()
        state={'reads':0,'value':b'feb\nold\n'}
        class Reader:
            def execute(self, sql):
                with condition:
                    state['reads']+=1
                    condition.notify_all()
                    return state['value']
        class Writer:
            def execute(self, sql):
                with condition:
                    before=state['reads']
                    state['value']=b'a\nb\nfeb\n'
                    self_outer.assertTrue(condition.wait_for(lambda: state['reads']>before, timeout=2))
        self_outer=self
        self.assertGreater(concurrent_readers(Writer(),'offline',Reader,rounds=2),0)

    def test_probe_rejects_partial_snapshot(self):
        reader=Mock()
        reader.execute.return_value=b'a\nfeb\n'
        with self.assertRaises(IngestionError):
            concurrent_readers(Mock(),'offline',lambda:reader,rounds=1)
