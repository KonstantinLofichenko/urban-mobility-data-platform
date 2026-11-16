"""Offline migration safety and SQL-generation tests."""
import tempfile
from pathlib import Path
import unittest
from unittest.mock import Mock, patch
from src import publication_state
from src.migrate_yellow_taxi import perform, selections, TABLES
from src.ingest_yellow_taxi import IngestionError

class MigrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        p=Path(self.tmp.name)
        patcher=patch.multiple(publication_state,STATE=p/'state',LOCK=p/'lock')
        patcher.start(); self.addCleanup(patcher.stop)
        self.d=[dict(source_month='2024-01-01',files=[dict(sha256='a'*64,ranges=[[0,3]])])]
        publication_state.initialize()
        from src.migrate_yellow_taxi import preflight
        self.real_preflight=preflight
        pre=patch('src.migrate_yellow_taxi.preflight')
        self.preflight=pre.start(); self.addCleanup(pre.stop)
        self.ch=Mock(); self.ch.execute.return_value=b'0\n'

    def test_overlapping_mapping_rejected_before_sql(self):
        self.d[0]['files'][0]['ranges'].append([2,4])
        with self.assertRaises(IngestionError): perform(self.ch,self.d,'copy')
        self.ch.execute.assert_not_called()

    def test_copy_refuses_nonempty_destination(self):
        self.ch.execute.side_effect=lambda sql: b'1\n' if 'FROM mobility.yellow_taxi_raw_v2 ' in sql else b'0\n'
        with self.assertRaises(IngestionError): perform(self.ch,self.d,'copy')
        self.assertFalse(any('INSERT' in c.args[0] for c in self.ch.execute.call_args_list))

    def test_copy_generates_explicit_mapping_then_validates(self):
        with patch('src.migrate_yellow_taxi.verify') as verify:
            perform(self.ch,self.d,'copy')
            verify.assert_called_once()
        inserts=[c.args[0] for c in self.ch.execute.call_args_list if c.args[0].startswith('INSERT')]
        self.assertEqual(len(inserts),2)
        self.assertTrue(all("toDate('2024-01-01')" in sql and 'source_row_number >= 0' in sql for sql in inserts))

    def test_cutover_requires_validation_and_retains_legacy(self):
        with patch('src.migrate_yellow_taxi.verify',side_effect=IngestionError('bad')):
            with self.assertRaises(IngestionError): perform(self.ch,self.d,'cutover')
        self.assertFalse(any('RENAME' in c.args[0] for c in self.ch.execute.call_args_list))
        with patch('src.migrate_yellow_taxi.verify'):
            perform(self.ch,self.d,'cutover')
        rename=[c.args[0] for c in self.ch.execute.call_args_list if c.args[0].startswith('RENAME')][-1]
        for t in TABLES:
            self.assertIn(f'{t} TO {t}_legacy',rename)
            self.assertIn(f'{t}_v2 TO {t}',rename)

    def test_rollback_retains_partitioned_generation(self):
        perform(self.ch,self.d,'rollback')
        rename=next(c.args[0] for c in self.ch.execute.call_args_list if c.args[0].startswith('RENAME'))
        self.assertIn(' TO mobility.yellow_taxi_raw_v2',rename)
        self.assertFalse(any('DROP' in c.args[0] or 'TRUNCATE' in c.args[0] for c in self.ch.execute.call_args_list))

    def test_partial_rename_blocks_every_action_and_publication(self):
        def execute(sql):
            if sql.startswith('RENAME'):
                raise IngestionError('connection lost after first rename')
            return b'0\n'
        self.ch.execute.side_effect=execute
        with patch('src.migrate_yellow_taxi.verify'):
            with self.assertRaises(IngestionError): perform(self.ch,self.d,'cutover')
        self.assertTrue((publication_state.STATE/'migration.intent').exists())
        for action in ('create','copy','verify','cutover','rollback'):
            with self.assertRaisesRegex(IngestionError,'migration intent'):
                perform(self.ch,self.d,action)
        with self.assertRaises(IngestionError): publication_state.assert_no_pending()
        # Operator has inspected and repaired table names under downtime.
        (publication_state.STATE/'migration.intent').unlink()
        self.ch.execute.side_effect=None
        with patch('src.migrate_yellow_taxi.verify'):
            perform(self.ch,self.d,'verify')

    def test_postflight_failure_keeps_durable_intent(self):
        self.preflight.side_effect=[None,IngestionError('partial names')]
        with patch('src.migrate_yellow_taxi.verify'):
            with self.assertRaises(IngestionError): perform(self.ch,self.d,'cutover')
        self.assertTrue((publication_state.STATE/'migration.intent').exists())

    def test_real_preflight_names_schema_and_partial_recovery(self):
        import json
        preflight=self.real_preflight
        from src.publish_yellow_taxi import COLUMNS, COLUMN_TYPES
        names=[t.split('.')[1]+suffix for t in TABLES for suffix in ('','_v2')]
        def execute(sql):
            if 'system.tables' in sql:
                return json.dumps({'data':[dict(name=n,engine='MergeTree',
                    partition_key='toYYYYMM(source_month)' if n.endswith('_v2') else '',
                    sorting_key='source_file_id, source_row_number') for n in names]}).encode()
            fields=list(zip(COLUMNS,COLUMN_TYPES))
            if '_v2' not in sql: fields=fields[:-1]
            return json.dumps({'data':[dict(name=n,type=t) for n,t in fields]}).encode()
        self.ch.execute.side_effect=execute
        preflight(self.ch,'cutover')
        saved=names[:]
        names[0]+='_legacy'
        with self.assertRaises(IngestionError): preflight(self.ch,'cutover')
        names[:]=saved
        preflight(self.ch,'cutover')
        original=execute
        self.ch.execute.side_effect=lambda sql: b'{"data":[]}' if sql.startswith('DESCRIBE') else original(sql)
        with self.assertRaises(IngestionError): preflight(self.ch,'cutover')

    def test_all_actions_log_success_and_counts(self):
        for action in ('create','copy','verify','cutover','rollback'):
            with self.subTest(action=action):
                with patch('src.migrate_yellow_taxi.verify'), self.assertLogs(
                        'src.migrate_yellow_taxi', level='INFO') as logs:
                    perform(self.ch,self.d,action)
                output='\n'.join(logs.output)
                self.assertIn(f'Migration started: action={action} start=',output)
                self.assertIn(f'Migration SUCCESS: action={action} end=',output)
                self.assertIn('elapsed=',output)
                self.assertIn('Row counts before:',output)
                self.assertIn('Row counts after:',output)
                self.assertIn(TABLES[0],output)
                if action=='rollback':
                    self.assertIn('operator reconciliation required',output)

    def test_failure_diagnostics_preserve_intent_and_hide_library_secrets(self):
        def execute(sql):
            if sql.startswith('RENAME'):
                raise RuntimeError('http://user:secret-password@server/ sensitive-token')
            return b'0\n'
        self.ch.execute.side_effect=execute
        with patch('src.migrate_yellow_taxi.verify'), self.assertLogs(
                'src.migrate_yellow_taxi', level='INFO') as logs:
            with self.assertRaises(RuntimeError): perform(self.ch,self.d,'cutover')
        output='\n'.join(logs.output)
        self.assertIn('Migration FAILED: action=cutover end=',output)
        self.assertIn('RuntimeError; inspect coordinator state and server query logs',output)
        self.assertNotIn('secret-password',output)
        self.assertNotIn('sensitive-token',output)
        self.assertNotIn('Migration SUCCESS',output)
        self.assertTrue((publication_state.STATE/'migration.intent').exists())

    def test_safe_failure_reason_is_reported(self):
        self.preflight.side_effect=IngestionError('Unexpected migration schema')
        with self.assertLogs('src.migrate_yellow_taxi', level='INFO') as logs:
            with self.assertRaises(IngestionError): perform(self.ch,self.d,'copy')
        self.assertIn('Unexpected migration schema','\n'.join(logs.output))
        self.assertFalse(any(c.args[0].startswith('INSERT') for c in self.ch.execute.call_args_list))

    def test_cli_returns_nonzero_without_logging_secrets(self):
        from src.migrate_yellow_taxi import main
        argv=['migration','copy','offline.json','--approve-live-migration']
        with patch('sys.argv',argv), patch('src.migrate_yellow_taxi.load_dotenv'), patch(
                'src.migrate_yellow_taxi.load_dataset',return_value=self.d[0]), patch(
                'src.migrate_yellow_taxi.ClickHouse',return_value=self.ch), patch(
                'src.migrate_yellow_taxi._perform',side_effect=IngestionError('Active coordinator queries; migration refused')):
            with self.assertLogs('src.migrate_yellow_taxi',level='INFO') as logs:
                self.assertEqual(main(),1)
        self.assertIn('Active coordinator queries','\n'.join(logs.output))
        with patch('sys.argv',argv), patch('src.migrate_yellow_taxi.load_dotenv',
                side_effect=OSError('secret-password')):
            with self.assertLogs('src.migrate_yellow_taxi',level='INFO') as logs:
                self.assertEqual(main(),1)
        self.assertNotIn('secret-password','\n'.join(logs.output))

    def test_cli_success_returns_zero(self):
        from src.migrate_yellow_taxi import main
        with patch('sys.argv',['migration','verify','offline.json','--approve-live-migration']), patch(
                'src.migrate_yellow_taxi.load_dotenv'), patch(
                'src.migrate_yellow_taxi.load_dataset',return_value=self.d[0]), patch(
                'src.migrate_yellow_taxi.ClickHouse',return_value=self.ch), patch(
                'src.migrate_yellow_taxi.verify'), self.assertLogs(
                'src.migrate_yellow_taxi',level='INFO') as logs:
            self.assertEqual(main(),0)
        self.assertIn('Migration SUCCESS: action=verify','\n'.join(logs.output))

    def test_validation_progress_is_periodic(self):
        import pyarrow as pa
        from src.migrate_yellow_taxi import verify
        table=pa.table({'x':[1,2,3]})
        sink=pa.BufferOutputStream()
        with pa.ipc.new_stream(sink,table.schema) as writer: writer.write_table(table)
        data=sink.getvalue().to_pybytes()
        self.d[0]['files'][0]['ranges']=[[0,3],[3,6],[6,9]]
        self.ch.execute.side_effect=lambda sql: data if 'ArrowStream' in sql else b'9\n'
        ticks=[0,10,20,40,40,50,60,80]
        with patch('src.migrate_yellow_taxi.time.monotonic',side_effect=ticks), self.assertLogs(
                'src.migrate_yellow_taxi',level='INFO') as logs:
            verify(self.ch,self.d)
        output='\n'.join(logs.output)
        self.assertEqual(output.count('Validation progress:'),2)
        self.assertEqual(output.count('Validation completed:'),2)
        self.assertIn('checked_rows=9',output)

    def test_validation_checks_values_and_total_coverage(self):
        import pyarrow as pa
        from src.migrate_yellow_taxi import verify
        original=pa.table({'x':pa.array([1.0,None,float('nan')])})
        def encoded(table):
            sink=pa.BufferOutputStream()
            with pa.ipc.new_stream(sink,table.schema) as writer: writer.write_table(table)
            return sink.getvalue().to_pybytes()
        for failure in (None,'values','unmapped'):
            def execute(sql):
                if 'FORMAT ArrowStream' in sql:
                    table=original
                    if failure=='values' and '_v2' in sql:
                        table=pa.table({'x':[2.0,None,float('nan')]})
                    return encoded(table)
                if failure=='unmapped' and '_v2' not in sql:
                    return b'4\n'
                return b'3\n'
            self.ch.execute.side_effect=execute
            if failure:
                with self.assertRaises(IngestionError): verify(self.ch,self.d)
            else:
                verify(self.ch,self.d)
