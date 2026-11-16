import json
from pathlib import Path
import tempfile
import unittest
import pyarrow as pa
import pyarrow.parquet as pq
from src.publish_yellow_taxi import load_dataset, batches
from src.ingest_yellow_taxi import IngestionError

class DatasetTests(unittest.TestCase):
    def test_explicit_ranges_preserve_ordinals_and_timestamps(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'p'
            pq.write_table(pa.table({'time': pa.array([-1,0,1,2],type=pa.timestamp('us'))}),path)
            with pq.ParquetFile(path) as p:
                f={'sha256':'a'*64,'ranges':[[1,3]]}
                result=pa.Table.from_batches(list(batches(p,f,'2024-01-01',2)))
                self.assertEqual(result['source_row_number'].to_pylist(),[1,2])
                self.assertEqual(result['time'].cast(pa.int64()).to_pylist(),[0,1])
                f['ranges']=[[0,1],[3,4]]
                other=pa.Table.from_batches(list(batches(p,f,'2024-02-01',3)))
                self.assertEqual(other['source_row_number'].to_pylist(),[0,3])

    def test_missing_mapping_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/'m'
            p.write_text(json.dumps({'schema_version':1,'dataset_id':'nyc_tlc.yellow','version':1,'source_month':'2024-01-01','files':[{'sha256':'a'*64,'row_count':4}]}))
            with self.assertRaises(IngestionError):
                load_dataset(p)

import copy
import io
import re
import sqlite3
from unittest.mock import Mock, patch
from src import publication_state
from src.publish_yellow_taxi import run, identity, validate_dataset, RAW, STAGING, COLUMNS, COLUMN_TYPES
from src.ingest_yellow_taxi import SOURCE_COLUMNS, transport_batch, exclusive_attempt, ingest
from test_ingest_yellow_taxi import manifest_for


class FakeClickHouse:
    def __init__(self, state):
        self.state=state
        self.tables={RAW:[],STAGING:[]}
        self.mode=None
        self.replacements=0
        self.on_replace=None

    def insert(self,b):
        self.tables[STAGING].extend(transport_batch(b).to_pylist())

    def execute(self,sql, *, query_id=None):
        if 'system.tables' in sql:
            return json.dumps({'data':[dict(name=n,engine='MergeTree',partition_key='toYYYYMM(source_month)',sorting_key='source_file_id, source_row_number') for n in ('yellow_taxi_raw','yellow_taxi_raw_staging')]}).encode()
        if sql.startswith('DESCRIBE'):
            return json.dumps({'data':[dict(name=n,type=t) for n,t in zip(COLUMNS,COLUMN_TYPES)]}).encode()
        if 'system.processes' in sql:
            return b'0\n'
        if sql.startswith('TRUNCATE'):
            self.tables[STAGING]=[]
            return b''
        if sql.startswith('ALTER'):
            with sqlite3.connect(self.state/'publication.sqlite') as db:
                assert db.execute("SELECT count() FROM publications WHERE status='intent'").fetchone()[0] == 1
                recorded = db.execute("SELECT query_id FROM publications WHERE status='intent'").fetchone()[0]
                assert query_id == recorded and query_id
            self.last_query_id = query_id
            if self.on_replace:
                self.on_replace()
            if self.mode == 'before':
                raise IngestionError('failure before replacement')
            month=re.search(r'PARTITION (\d+)',sql)[1]
            keep=lambda row: row['source_month'].strftime('%Y%m') != month
            self.tables[RAW]=[r for r in self.tables[RAW] if keep(r)]+copy.deepcopy([r for r in self.tables[STAGING] if not keep(r)])
            self.replacements+=1
            if self.mode == 'lost':
                raise IngestionError('lost acknowledgment')
            if self.mode == 'crash':
                raise KeyboardInterrupt('crash after replacement')
            if self.mode == 'corrupt':
                self.tables[RAW][0]['VendorID']=999
            return b''
        table=RAW if f'FROM {RAW} ' in sql else STAGING
        rows=self.tables[table]
        month=re.search(r"source_month = toDate\('([^']+)'\)",sql)
        if month:
            rows=[r for r in rows if r['source_month'].isoformat()==month[1]]
        partition=re.search(r'toYYYYMM\(source_month\) = (\d+)',sql)
        if partition:
            rows=[r for r in rows if r['source_month'].strftime('%Y%m')==partition[1]]
        if 'count() AS n' in sql:
            return json.dumps({'n':len(rows),'u':len({r['trip_row_id'] for r in rows})}).encode()
        source=re.search(r"source_file_id = '([^']+)'",sql)[1]
        lo,hi=map(int,re.search(r'source_row_number >= (\d+) AND source_row_number < (\d+)',sql).groups())
        rows=sorted([r for r in rows if r['source_file_id']==source and lo<=r['source_row_number']<hi],key=lambda r:r['source_row_number'])
        # Preserve source schema even for an empty response.
        schema=self.schema
        table=pa.Table.from_pylist(rows,schema=schema)
        sink=pa.BufferOutputStream()
        with pa.ipc.new_stream(sink,schema) as writer:
            writer.write_table(table)
        return sink.getvalue().to_pybytes()


class FakeS3:
    def __init__(self):
        self.objects={}
    def get_object(self,Bucket,Key):
        value=self.objects[(Bucket,Key)]
        class Body(io.BytesIO):
            def iter_chunks(self,chunk_size):
                while chunk := self.read(chunk_size):
                    yield chunk
        return {'Body':Body(value)}


class PublicationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.state=self.root/'state'
        self.lock=self.root/'lock'
        self.patches=patch.multiple(publication_state,STATE=self.state,LOCK=self.lock)
        self.patches.start()
        self.addCleanup(self.patches.stop)
        publication_state.initialize()
        self.s3=FakeS3()
        self.ch=FakeClickHouse(self.state)
        self.d=dict(schema_version=1,dataset_id='nyc_tlc.yellow',version=1,source_month='2024-01-01',expected_rows=3,files=[])
        self.add_file(0)

    def add_file(self,number):
        path=self.root/f'{number}.parquet'
        columns={}
        for name in SOURCE_COLUMNS:
            if name.endswith('datetime'):
                columns[name]=pa.array([-2114380800000000,0,1706745600000000],type=pa.timestamp('us'))
            elif name=='store_and_fwd_flag':
                columns[name]=pa.array(['N',None,'Y'])
            elif name in ('passenger_count','RatecodeID','congestion_surcharge','Airport_fee'):
                columns[name]=pa.array([None,1,2],type=pa.int64())
            else:
                columns[name]=pa.array([1+number,2,3],type=pa.int64())
        pq.write_table(pa.table(columns),path,row_group_size=2)
        m=manifest_for(path)
        f=dict(bucket='bronze',object_key=f'file{number}',manifest_key=f'manifest{number}',sha256=m['sha256'],row_count=3,ranges=[[0,3]])
        m['storage']={'bucket':f['bucket'],'object_key':f['object_key']}
        self.s3.objects[('bronze',f['object_key'])]=path.read_bytes()
        self.s3.objects[('bronze',f['manifest_key'])]=json.dumps(m).encode()
        self.d['files'].append(f)
        self.d['expected_rows']=sum(b-a for f in self.d['files'] for a,b in f['ranges'])
        with pq.ParquetFile(path) as p:
            b=next(batches(p,f,self.d['source_month'],2))
            self.ch.schema=transport_batch(b).schema

    def stage(self,d=None):
        run(d or self.d,self.s3,self.ch,self.state,stage=True,size=2)
    def publish(self,d=None):
        d=d or self.d
        run(d,self.s3,self.ch,self.state,approve=identity(d),size=2)
    def status(self):
        with sqlite3.connect(self.state/'publication.sqlite') as db:
            return db.execute('SELECT version,status FROM publications ORDER BY version').fetchall()

    def test_new_publication_logging(self):
        self.stage()
        with self.assertLogs('src.publish_yellow_taxi',level='INFO') as logs:
            self.publish()
        output='\n'.join(logs.output)
        messages=[
            'Publication started',
            f"dataset_id=nyc_tlc.yellow source_month=2024-01-01 version=1 canonical_manifest_digest={identity(self.d)}",
            'Publication ledger and identity validation successful',
            'No existing publication detected',
            'Source manifest and Parquet verification successful',
            f'Data validation started: table={STAGING}',
            'Publication intent durably committed:',
            'ClickHouse REPLACE PARTITION started:',
            'ClickHouse REPLACE PARTITION acknowledged:',
            f'Data validation started: table={RAW} month=',
            'Publication completion durably recorded:',
            'Publication SUCCESS: elapsed=',
        ]
        positions=[output.index(message) for message in messages]
        self.assertEqual(positions,sorted(positions))
        self.assertEqual(self.ch.replacements,1)
        self.assertEqual(self.status(),[(1,'complete')])

    def test_already_published_logging_without_replacement(self):
        self.stage(); self.publish()
        with publication_state.connect() as db:
            before=db.execute('SELECT * FROM publications').fetchall()
        with self.assertLogs('src.publish_yellow_taxi',level='INFO') as logs:
            self.publish()
        output='\n'.join(logs.output)
        self.assertIn('Already published — validation successful; no partition replacement performed.',output)
        self.assertIn('Existing publication detected: version=1',output)
        self.assertIn('Publication SUCCESS: elapsed=',output)
        self.assertNotIn('REPLACE PARTITION started',output)
        self.assertNotIn('Publication intent creation started',output)
        self.assertEqual(self.ch.replacements,1)
        with publication_state.connect() as db:
            self.assertEqual(before,db.execute('SELECT * FROM publications').fetchall())

    def test_lost_ack_logging_and_recovery(self):
        self.stage(); self.ch.mode='lost'
        with self.assertLogs('src.publish_yellow_taxi',level='INFO') as logs:
            with self.assertRaises(IngestionError): self.publish()
        output='\n'.join(logs.output)
        self.assertIn('Publication intent durably committed:',output)
        self.assertIn('Publication FAILED: elapsed=',output)
        self.assertNotIn('Publication SUCCESS',output)
        self.assertEqual(self.status(),[(1,'intent')])
        self.ch.mode=None
        with self.assertLogs('src.publish_yellow_taxi',level='INFO') as logs:
            self.publish()
        output='\n'.join(logs.output)
        self.assertIn('WARNING',output)
        self.assertIn('Pending publication recovered — raw validation successful; no partition replacement performed.',output)
        self.assertNotIn('Already published —',output)
        self.assertEqual(self.ch.replacements,1)

    def test_logging_failure_diagnostics_and_secret_suppression(self):
        self.stage()
        with self.assertLogs('src.publish_yellow_taxi',level='INFO') as logs:
            with self.assertRaises(IngestionError):
                run(self.d,self.s3,self.ch,self.state,approve='wrong')
        self.assertIn('Publication requires explicit approved manifest SHA-256','\n'.join(logs.output))
        original=self.ch.execute
        self.ch.execute=Mock(side_effect=RuntimeError('https://user:secret-password@server sensitive-token'))
        with self.assertLogs('src.publish_yellow_taxi',level='INFO') as logs:
            with self.assertRaises(RuntimeError): self.publish()
        output='\n'.join(logs.output)
        self.assertIn('RuntimeError; inspect coordinator state and server query logs',output)
        self.assertNotIn('secret-password',output)
        self.assertNotIn('sensitive-token',output)
        self.ch.execute=original
        self.assertEqual(self.ch.replacements,0)

    def test_cli_setup_failure_is_safe_and_nonzero(self):
        from src.publish_yellow_taxi import main
        with patch('sys.argv',['publication','offline.json']), patch(
                'dotenv.load_dotenv',side_effect=RuntimeError('secret-password')), self.assertLogs(
                'src.publish_yellow_taxi',level='INFO') as logs:
            self.assertEqual(main(),1)
        output='\n'.join(logs.output)
        self.assertIn('Publication setup FAILED: elapsed=',output)
        self.assertNotIn('secret-password',output)

    def test_initial_repeat_newer_and_stale(self):
        self.stage(); self.publish(); self.publish()
        self.assertEqual(self.ch.replacements,1)
        newer=copy.deepcopy(self.d); newer['version']=2
        self.stage(newer); self.publish(newer)
        self.assertEqual(self.ch.replacements,2)
        with self.assertRaises(IngestionError): self.publish()
        self.assertEqual(self.status(),[(1,'complete'),(2,'complete')])

    def test_ledger_loss_corruption_and_replacement_after_v2(self):
        self.stage(); self.publish()
        newer=copy.deepcopy(self.d); newer['version']=2
        self.stage(newer); self.publish(newer)
        ledger=self.state/'publication.sqlite'
        original=ledger.read_bytes()
        for damage in ('missing','corrupt','replacement'):
            with self.subTest(damage=damage):
                if damage=='missing':
                    ledger.unlink()
                elif damage=='corrupt':
                    ledger.write_bytes(b'not sqlite')
                else:
                    replacement=self.state/'other.sqlite'
                    replacement.write_bytes(original)
                    replacement.replace(ledger)
                before=copy.deepcopy(self.ch.tables)
                for d in (self.d,newer):
                    with self.assertRaises(IngestionError): self.publish(d)
                    with self.assertRaises(IngestionError): self.stage(d)
                with self.assertRaises(IngestionError): publication_state.initialize()
                with self.assertRaises(IngestionError): publication_state.assert_no_pending()
                self.assertEqual(self.ch.tables,before)
                ledger.write_bytes(original)
                info=ledger.stat()
                (self.state/'ledger.binding').write_text(json.dumps({'device':info.st_dev,'inode':info.st_ino}))

    def test_identity_mismatch_and_migration_intent_block_publication(self):
        self.stage()
        with publication_state.connect() as db:
            db.execute("UPDATE identity SET token='replacement'")
        with self.assertRaises(IngestionError): self.publish()
        self.assertEqual(self.ch.replacements,0)

    def test_migration_intent_blocks_stage_and_publish(self):
        (self.state/'migration.intent').write_text('{"action":"cutover"}')
        with self.assertRaises(IngestionError): self.stage()
        with self.assertRaises(IngestionError): self.publish()
        self.assertEqual(self.ch.replacements,0)

    def test_initialization_is_explicit(self):
        with self.assertRaises(IngestionError): publication_state.initialize()
        (self.state/'publication.sqlite').unlink()
        with self.assertRaises(IngestionError): self.stage()

    def test_multifile_and_other_month_preserved(self):
        self.add_file(1)
        self.stage(); self.publish()
        january=copy.deepcopy(self.ch.tables[RAW])
        feb=copy.deepcopy(self.d); feb['source_month']='2024-02-01'
        self.stage(feb); self.publish(feb)
        self.assertEqual(self.ch.tables[RAW][:6],january)
        self.assertEqual(len(self.ch.tables[RAW]),12)

    def test_incomplete_unexpected_duplicate_and_wrong_month(self):
        for kind in ('missing','unexpected','duplicate','month','values'):
            with self.subTest(kind=kind):
                self.stage()
                rows=self.ch.tables[STAGING]
                if kind=='missing': rows.pop()
                elif kind in ('unexpected','duplicate'): rows.append(copy.deepcopy(rows[0]))
                elif kind=='month': rows[0]['source_month']=__import__('datetime').date(2024,2,1)
                else: rows[0]['VendorID']=999
                with self.assertRaises(IngestionError): self.publish()
                self.assertEqual(self.ch.replacements,0)
                self.assertEqual(self.status(),[])

    def test_lost_ack_and_crash_reconcile_without_replacement(self):
        for mode in ('lost','crash'):
            with self.subTest(mode=mode):
                d=copy.deepcopy(self.d); d['version']=1 if mode=='lost' else 2
                self.stage(d); self.ch.mode=mode
                with self.assertRaises((IngestionError,KeyboardInterrupt)): self.publish(d)
                self.assertEqual(self.status()[-1],(d['version'],'intent'))
                with self.assertRaises(IngestionError): self.stage(d)
                with publication_state.connect() as db:
                    recorded = db.execute('SELECT query_id FROM publications WHERE version=?', (d['version'],)).fetchone()[0]
                self.assertEqual(recorded, self.ch.last_query_id)
                count=self.ch.replacements
                self.ch.mode=None; self.publish(d)
                self.assertEqual(self.ch.replacements,count)
                self.assertEqual(self.status()[-1],(d['version'],'complete'))

    def test_failure_before_replace_blocks_reset_and_requires_operator(self):
        self.stage(); self.ch.mode='before'
        with self.assertRaises(IngestionError): self.publish()
        self.ch.mode=None
        with self.assertRaises(IngestionError): self.publish()
        with self.assertRaises(IngestionError): self.stage()
        with self.assertRaises(IngestionError): publication_state.assert_no_pending()
        self.assertEqual(self.status(),[(1,'intent')])

    def test_destination_failure_never_records_success(self):
        self.stage(); self.ch.mode='corrupt'
        with self.assertRaises(IngestionError): self.publish()
        self.assertEqual(self.status(),[(1,'intent')])

    def test_concurrent_attempt_and_legacy_lock(self):
        self.stage()
        def second():
            with self.assertRaises(IngestionError): self.publish()
            with self.assertRaises(IngestionError):
                ingest(self.s3,self.ch,2,self.lock)
        self.ch.on_replace=second
        self.publish()
        self.assertEqual(self.ch.replacements,1)

    def test_bad_checksum_and_approval_leave_staging_unchanged(self):
        self.stage(); before=copy.deepcopy(self.ch.tables[STAGING])
        bad=copy.deepcopy(self.d); bad['files'][0]['sha256']='b'*64
        with self.assertRaises(IngestionError): self.stage(bad)
        with self.assertRaises(IngestionError):
            run(self.d,self.s3,self.ch,self.state,approve='wrong')
        self.assertEqual(self.ch.tables[STAGING],before)

    def test_changed_version_and_alternate_ledger_rejected(self):
        self.stage(); self.publish()
        changed=copy.deepcopy(self.d); changed['files'][0]['ranges']=[[0,2]]; changed['expected_rows']=2
        with self.assertRaises(IngestionError): self.publish(changed)
        with self.assertRaises(IngestionError): run(self.d,self.s3,self.ch,self.root/'other',stage=True)

    def test_manifest_relational_constraints(self):
        validate_dataset(self.d)
        for field,value in [('version',True),('source_month','2024-01-02'),('expected_rows',9),('schema_version',True)]:
            bad=copy.deepcopy(self.d); bad[field]=value
            with self.assertRaises(IngestionError): validate_dataset(bad)
        for ranges in ([[0,4]],[[0,2],[1,3]],[],[[2,1]]):
            bad=copy.deepcopy(self.d);bad['files'][0]['ranges']=ranges
            with self.assertRaises(IngestionError): validate_dataset(bad)

    def test_legacy_refuses_v2_after_verifying_source(self):
        # Exercise legacy path with its fixed Bronze identity mapped onto fixture.
        from src.ingest_yellow_taxi import BUCKET, OBJECT, PREFIX
        f=self.d['files'][0]
        m=json.loads(self.s3.objects[('bronze',f['manifest_key'])]);m['storage']={'bucket':BUCKET,'object_key':OBJECT}
        self.s3.objects[(BUCKET,OBJECT)]=self.s3.objects[('bronze',f['object_key'])]
        self.s3.objects[(BUCKET,f'{PREFIX}/manifest.json')]=json.dumps(m).encode()
        original=self.ch.execute
        self.ch.execute=lambda sql: b'{"data":[{"name":"source_month"}]}' if sql.startswith('DESCRIBE') else original(sql)
        with self.assertRaisesRegex(IngestionError,'Migrated staging'):
            ingest(self.s3,self.ch,2,self.lock)

    def test_incompatible_partition_and_schema_rejected_before_reset(self):
        original=self.ch.execute
        for kind in ('partition','schema'):
            def execute(sql):
                if kind=='partition' and 'system.tables' in sql:
                    return b'{"data":[]}'
                if kind=='schema' and sql.startswith('DESCRIBE'):
                    return b'{"data":[]}'
                return original(sql)
            self.ch.execute=execute
            with self.assertRaises(IngestionError): self.stage()
            self.assertEqual(self.ch.tables[STAGING],[])
        self.ch.execute=original

    def test_bronze_corruption_never_resets_staging(self):
        self.stage();before=copy.deepcopy(self.ch.tables[STAGING])
        f=self.d['files'][0]
        self.s3.objects[('bronze',f['object_key'])]=b'corrupt'
        with self.assertRaises(IngestionError): self.stage()
        self.assertEqual(self.ch.tables[STAGING],before)

    def test_legacy_pending_intent_refuses_reset(self):
        self.stage();self.ch.mode='before'
        with self.assertRaises(IngestionError): self.publish()
        from src.ingest_yellow_taxi import BUCKET,OBJECT,PREFIX
        f=self.d['files'][0]
        m=json.loads(self.s3.objects[('bronze',f['manifest_key'])]);m['storage']={'bucket':BUCKET,'object_key':OBJECT}
        self.s3.objects[(BUCKET,OBJECT)]=self.s3.objects[('bronze',f['object_key'])]
        self.s3.objects[(BUCKET,f'{PREFIX}/manifest.json')]=json.dumps(m).encode()
        before=copy.deepcopy(self.ch.tables[STAGING])
        with self.assertRaisesRegex(IngestionError,'Unresolved publication'):
            ingest(self.s3,self.ch,2,self.lock)
        self.assertEqual(self.ch.tables[STAGING],before)

    def test_reconciliation_rejects_extra_same_partition_day(self):
        self.stage();self.publish()
        extra=copy.deepcopy(self.ch.tables[RAW][0])
        extra['source_month']=__import__('datetime').date(2024,1,2)
        self.ch.tables[RAW].append(extra)
        with self.assertRaises(IngestionError): self.publish()

    def test_one_file_split_between_two_months_full_flow(self):
        january=copy.deepcopy(self.d)
        january['files'][0]['ranges']=[[0,2]];january['expected_rows']=2
        february=copy.deepcopy(self.d)
        february['source_month']='2024-02-01'
        february['files'][0]['ranges']=[[2,3]];february['expected_rows']=1
        self.stage(january);self.publish(january)
        self.stage(february);self.publish(february)
        rows=self.ch.tables[RAW]
        self.assertEqual([r['source_row_number'] for r in rows],[0,1,2])
        self.assertEqual([r['source_month'].month for r in rows],[1,1,2])
        self.assertEqual(len({r['trip_row_id'] for r in rows}),3)
