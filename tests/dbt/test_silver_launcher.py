"""Disposable SQLite, fake ClickHouse and fake dbt child; no live services."""
from contextlib import closing, redirect_stderr
import io
import json
from pathlib import Path
from types import SimpleNamespace
import signal
import sqlite3
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from src import publication_state, run_silver as launcher
from src.ingest_yellow_taxi import IngestionError, exclusive_attempt
from src.publish_yellow_taxi import identity


MONTH = '2024-02-01'
COLUMNS = [dict(name=name,type=kind,position=i+1,default_kind='',default_expression='')
           for i,(name,kind) in enumerate([('trip_row_id','String'),('source_month','Date'),('fare_amount','Float64')])]


class FakeClickHouse:
    def __init__(self):
        self.session = SimpleNamespace(close=Mock())
        self.queries = []
        self.raw_rows = self.source_rows = self.silver_rows = 2
        self.unique = 2
        self.exists = True
        self.engine = 'MergeTree'
        self.drift = self.raw_changed = self.other_changed = False
        self.differences = 0
        self.ran = False

    def execute(self, sql):
        self.queries.append(sql)
        if 'FROM system.columns' in sql:
            cols = [dict(c) for c in COLUMNS]
            if "table='fct_yellow_taxi_trips'" in sql:
                if not self.exists:
                    cols=[]
                elif self.drift:
                    cols[-1]['type']='String'
            data = cols
        elif 'FROM system.tables' in sql:
            data = [dict(engine=self.engine,partition_key='(toYYYYMM(source_month))',sorting_key='source_month, trip_row_id')]
        elif 'AS wrong_month' in sql:
            count = self.raw_rows if '`mobility`.`yellow_taxi_raw`' in sql else (self.source_rows if 'int_yellow_taxi_quality' in sql else self.silver_rows)
            data=[dict(n=count,u=self.unique if count else 0,wrong_month=0)]
        elif 'sum(cityHash64' in sql:
            changed = (self.raw_changed if '`mobility`.`yellow_taxi_raw`' in sql else self.other_changed) and self.ran
            data=[dict(source_month=MONTH if '`mobility`.`yellow_taxi_raw`' in sql else '2024-01-01',n=2,s=101 if changed else 100,x=10)]
        elif 'EXCEPT ALL' in sql:
            data=[dict(differences=self.differences)]
        else:
            raise AssertionError('Unexpected SQL: '+sql)
        return json.dumps({'data':data}).encode()


class LauncherTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.state=self.root/'publication'
        self.lock=self.root/'locks'/'staging.lock'
        self.patch=patch.multiple(publication_state, STATE=self.state, LOCK=self.lock)
        self.patch.start()
        self.addCleanup(self.patch.stop)
        publication_state.initialize()
        self.dataset=dict(schema_version=1,dataset_id='nyc_tlc.yellow',version=1,
                          source_month=MONTH,expected_rows=2,files=[dict(bucket='bronze',object_key='source',manifest_key='manifest',sha256='a'*64,row_count=2,ranges=[[0,2]])])
        with closing(publication_state.connect()) as db:
            db.execute('INSERT INTO publications VALUES (?,?,?,?,?,?)',
                       (MONTH,1,identity(self.dataset),'complete',json.dumps(self.dataset),'raw-query'))
            db.commit()
        self.ch=FakeClickHouse()
        self.executor=Mock(side_effect=self.execute)

    def execute(self, command, env):
        # Parent holds lock throughout child; no nested acquisition or blocking wait.
        with self.assertRaisesRegex(IngestionError,'Another local'):
            with exclusive_attempt(self.lock):
                pass
        marker=json.loads(env[launcher.MARKER])
        self.assertEqual(marker['month'],MONTH)
        self.assertEqual(marker['raw_digest'],identity(self.dataset))
        self.assertEqual(len(marker['nonce']),32)
        self.assertEqual(marker['schema'],'mobility_dbt')
        self.assertNotIn('--full-refresh',command)
        self.assertEqual(command[command.index('--select')+1], 'fct_yellow_taxi_trips')
        self.ch.ran=True
        self.ch.exists=True
        return 0

    def run_silver(self, **kwargs):
        return launcher.run(MONTH,client=self.ch,schema='mobility_dbt',executor=self.executor,**kwargs)

    def test_success_and_fresh_marker(self):
        with patch.dict('os.environ',{launcher.MARKER:'stale'}):
            result=self.run_silver()
            marker1=self.executor.call_args.args[1][launcher.MARKER]
            self.run_silver()
            marker2=self.executor.call_args.args[1][launcher.MARKER]
        self.assertEqual(result['status'],'verified')
        self.assertNotEqual(marker1,marker2)
        self.assertEqual(sum('EXCEPT ALL' in sql for sql in self.ch.queries),4)
        self.ch.session.close.assert_called()

    def test_dry_run_starts_no_dbt_and_does_not_change_ledger(self):
        before=(self.state/'publication.sqlite').read_bytes()
        self.assertEqual(self.run_silver(dry_run=True)['status'],'preflight-only')
        self.executor.assert_not_called()
        self.assertEqual((self.state/'publication.sqlite').read_bytes(),before)

    def test_invalid_months_do_not_contact_database_or_start_dbt(self):
        for value in (None,'','2024-02-02','2024-2-01',20240201,"2024-02-01');DROP TABLE raw;--"):
            with self.subTest(value=value), self.assertRaises(IngestionError):
                launcher.run(value,client=self.ch,schema='mobility_dbt',executor=self.executor)
        self.assertEqual(self.ch.queries,[])
        self.executor.assert_not_called()

    def test_unpublished_month_and_corrupt_manifest_are_rejected(self):
        with self.assertRaisesRegex(IngestionError,'completed Raw'):
            launcher.run('2024-03-01',client=self.ch,schema='mobility_dbt',executor=self.executor)
        with closing(publication_state.connect()) as db:
            db.execute("UPDATE publications SET digest='wrong'")
            db.commit()
        with self.assertRaisesRegex(IngestionError,'inconsistent'):
            self.run_silver()
        self.executor.assert_not_called()

    def test_pending_publication_blocks_silver(self):
        with closing(publication_state.connect()) as db:
            db.execute("UPDATE publications SET status='intent'")
            db.commit()
        with self.assertRaisesRegex(IngestionError,'Unresolved'):
            self.run_silver()
        self.executor.assert_not_called()

    def test_latest_incomplete_version_cannot_fall_back_to_old_complete(self):
        with closing(publication_state.connect()) as db:
            db.execute('INSERT INTO publications VALUES (?,?,?,?,?,?)',
                       (MONTH,2,'wrong','failed',json.dumps(self.dataset),'failed-query'))
            db.commit()
        with self.assertRaisesRegex(IngestionError,'completed Raw'):
            self.run_silver()
        self.executor.assert_not_called()

    def test_missing_or_replaced_ledger_is_not_initialized(self):
        (self.state/'publication.sqlite').unlink()
        with self.assertRaisesRegex(IngestionError,'ledger'):
            self.run_silver()
        self.assertFalse((self.state/'publication.sqlite').exists())
        self.executor.assert_not_called()

    def test_empty_raw_source_duplicate_and_count_mismatch_prevent_dbt(self):
        for attribute,value in [('raw_rows',0),('source_rows',0),('raw_rows',3),('unique',1)]:
            original=getattr(self.ch,attribute)
            with self.subTest(attribute=attribute), self.assertRaises(IngestionError):
                setattr(self.ch,attribute,value)
                self.run_silver()
            setattr(self.ch,attribute,original)
        self.executor.assert_not_called()

    def test_schema_drift_and_wrong_engine_prevent_dbt(self):
        self.ch.drift=True
        with self.assertRaisesRegex(IngestionError,'schema drift'):
            self.run_silver()
        self.ch.drift=False
        self.ch.engine='ReplacingMergeTree'
        with self.assertRaisesRegex(IngestionError,'incompatible'):
            self.run_silver()
        self.executor.assert_not_called()

    def test_initial_target_can_be_created_with_only_the_selected_month(self):
        self.ch.exists=False
        # A new table has no prior other-month fingerprint.
        original=self.ch.execute
        def query(sql):
            if self.ch.ran and 'sum(cityHash64' in sql and 'fct_yellow_taxi_trips' in sql:
                return b'{"data":[]}'
            return original(sql)
        self.ch.execute=query
        self.assertEqual(self.run_silver()['status'],'verified')

    def test_dbt_failure_never_reports_silver_success_or_retries(self):
        self.executor.side_effect=None
        self.executor.return_value=1
        with self.assertLogs(launcher.LOG,level='INFO') as output:
            with self.assertRaisesRegex(IngestionError,'dbt failed'):
                self.run_silver()
        self.assertNotIn('Silver SUCCESS','\n'.join(output.output))
        self.executor.assert_called_once()

    def test_post_validation_failures_never_report_success(self):
        for attribute,value in [('silver_rows',1),('differences',1),('raw_changed',True),('other_changed',True)]:
            original=getattr(self.ch,attribute)
            with self.subTest(attribute=attribute), self.assertLogs(launcher.LOG,level='INFO') as output:
                setattr(self.ch,attribute,value)
                with self.assertRaises(IngestionError):
                    self.run_silver()
                self.assertNotIn('Silver SUCCESS','\n'.join(output.output))
            setattr(self.ch,attribute,original)
            self.ch.ran=False

    def test_lock_contention_fails_without_starting_child(self):
        with exclusive_attempt(self.lock):
            with self.assertRaisesRegex(IngestionError,'Another local'):
                self.run_silver()
        self.executor.assert_not_called()

    def test_lock_released_after_child_exception(self):
        self.executor.side_effect=KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.run_silver()
        with exclusive_attempt(self.lock):
            pass
        self.ch.session.close.assert_called_once()

    def test_child_terminated_before_lock_scope_can_end(self):
        process=Mock()
        process.wait.side_effect=[KeyboardInterrupt(),subprocess.TimeoutExpired('dbt',10),0]
        process.poll.return_value=None
        process.pid=12345
        with patch.object(launcher.subprocess,'Popen') as popen, patch.object(launcher.os,'killpg') as kill:
            popen.return_value.__enter__.return_value=process
            with self.assertRaises(KeyboardInterrupt):
                launcher.execute_dbt(['dbt','run'],{})
        self.assertTrue(popen.call_args.kwargs['close_fds'])
        self.assertTrue(popen.call_args.kwargs['start_new_session'])
        self.assertEqual(kill.call_args_list[0].args,(12345,signal.SIGTERM))
        self.assertEqual(kill.call_args_list[1].args,(12345,signal.SIGKILL))
        self.assertEqual(process.wait.call_count,3)

    def test_cli_rejects_full_refresh_and_missing_month(self):
        for args in ([],['--processing-month',MONTH,'--full-refresh']):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                launcher.main(args)
            self.assertEqual(error.exception.code,2)

    def test_resolve_existing_dbt_profile_offline(self):
        profile=self.root/'profiles'
        profile.mkdir()
        (profile/'profiles.yml').write_text('''urban_mobility:
  target: dev
  outputs:
    dev:
      type: clickhouse
      driver: http
      host: 127.0.0.1
      port: 8123
      schema: mobility_dbt
      user: offline
      password: offline-test
      secure: false
      verify: true
''')
        with patch.object(launcher,'PROFILE_DIR',profile):
            schema,client=launcher.resolve_profile()
        self.addCleanup(client.session.close)
        self.assertEqual(schema,'mobility_dbt')
        self.assertEqual(client.url,'http://127.0.0.1:8123/')
        self.assertEqual(client.session.auth,('offline','offline-test'))

    def test_ledger_changed_during_dbt_rejects_success(self):
        def child(command, env):
            self.execute(command, env)
            with closing(publication_state.connect()) as db:
                db.execute("UPDATE publications SET status='intent'")
                db.commit()
            return 0
        self.executor.side_effect=child
        with self.assertLogs(launcher.LOG, level='INFO') as output:
            with self.assertRaisesRegex(IngestionError,'Unresolved'):
                self.run_silver()
        self.assertNotIn('Silver SUCCESS','\n'.join(output.output))

    def test_target_missing_or_schema_drift_after_dbt_rejects_success(self):
        for mode in ('missing','drift'):
            def child(command, env):
                self.execute(command, env)
                if mode=='missing':
                    self.ch.exists=False
                else:
                    self.ch.drift=True
                return 0
            self.executor.side_effect=child
            with self.subTest(mode=mode), self.assertRaises(IngestionError):
                self.run_silver()
            self.ch.exists=True
            self.ch.drift=False
            self.ch.ran=False

    def test_profile_failure_is_sanitized(self):
        with patch('dbt.config.profile.read_profile', side_effect=RuntimeError('password-secret')):
            with self.assertRaises(IngestionError) as error:
                launcher.resolve_profile()
        self.assertNotIn('password-secret',str(error.exception))

    def test_launcher_failure_diagnostic_has_no_secret_or_success(self):
        with patch.object(launcher,'run',side_effect=RuntimeError('password-secret')):
            with self.assertLogs(launcher.LOG,level='ERROR') as output:
                self.assertEqual(launcher.main(['--processing-month',MONTH]),1)
        self.assertNotIn('password-secret','\n'.join(output.output))
        self.assertNotIn('Silver SUCCESS','\n'.join(output.output))

    def test_child_termination_waits_without_kill_when_term_succeeds(self):
        process=Mock()
        process.wait.side_effect=[KeyboardInterrupt(),0]
        process.poll.return_value=None
        process.pid=12345
        with patch.object(launcher.subprocess,'Popen') as popen, patch.object(launcher.os,'killpg') as kill:
            popen.return_value.__enter__.return_value=process
            with self.assertRaises(KeyboardInterrupt):
                launcher.execute_dbt(['dbt','run'],{})
        kill.assert_called_once_with(12345,signal.SIGTERM)
        self.assertEqual(process.wait.call_count,2)

    def test_repeated_interrupt_cannot_release_lock_with_child_running(self):
        process=Mock()
        process.wait.side_effect=[KeyboardInterrupt(),KeyboardInterrupt(),0]
        process.poll.return_value=None
        process.pid=12345
        with patch.object(launcher.subprocess,'Popen') as popen, patch.object(launcher.os,'killpg') as kill:
            popen.return_value.__enter__.return_value=process
            with self.assertRaises(KeyboardInterrupt):
                launcher.execute_dbt(['dbt','run'],{})
        self.assertEqual(process.wait.call_count,3)
        kill.assert_called_once_with(12345,signal.SIGTERM)

    def test_inherited_full_refresh_request_prevents_dbt(self):
        for value in ('true','1','yes','invalid'):
            with patch.dict('os.environ',{'DBT_FULL_REFRESH':value}):
                with self.assertRaisesRegex(IngestionError,'Full refresh'):
                    self.run_silver()
        self.executor.assert_not_called()
        self.assertEqual(self.ch.queries,[])
