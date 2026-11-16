"""Explicitly approved live acceptance probe in a uniquely named scratch database."""
import argparse
from pathlib import Path
import sys
import uuid
import threading
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from dotenv import load_dotenv
from src.ingest_yellow_taxi import ClickHouse, ROOT, IngestionError


def concurrent_readers(ch, database, reader_factory=ClickHouse, rounds=20):
    """Each SELECT must see an entire old or new partition plus February."""
    stop = threading.Event()
    ready = threading.Event()
    errors = []
    samples = []
    query = f'SELECT source_file_id FROM {database}.raw ORDER BY source_file_id FORMAT TSV'
    allowed = (b'old\nfeb\n', b'a\nb\nfeb\n')
    # ORDER BY puts feb before old.
    allowed = (b'feb\nold\n', allowed[1])
    def reader():
        try:
            client = reader_factory()
            while not stop.is_set():
                value = client.execute(query)
                if value not in allowed:
                    raise IngestionError(f'Concurrent reader saw incomplete snapshot: {value!r}')
                samples.append(value)
                ready.set()
        except BaseException as exc:
            errors.append(exc)
            ready.set()
    thread = threading.Thread(target=reader, daemon=True)
    thread.start()
    try:
        if not ready.wait(30) or errors:
            raise IngestionError(f'Concurrent reader failed to start: {errors}')
        start = len(samples)
        for _ in range(rounds):
            ch.execute(f'ALTER TABLE {database}.raw REPLACE PARTITION 202401 FROM {database}.staging')
        if len(samples) <= start:
            raise IngestionError('No concurrent read completed during replacements')
    finally:
        stop.set()
        thread.join(timeout=610)
    if thread.is_alive() or errors:
        raise IngestionError(f'Concurrent reader failed: {errors}')
    return len(samples)


def probe(ch):
    version=ch.execute('SELECT version() FORMAT TSV').decode().strip()
    if not version.startswith('26.8.'):
        raise IngestionError('This acceptance probe requires ClickHouse 26.8')
    database='m12_acceptance_'+uuid.uuid4().hex
    ch.execute(f'CREATE DATABASE {database}')
    try:
        ch.execute(f"CREATE TABLE {database}.raw (source_month Date, source_file_id String, source_row_number UInt64, tpep_pickup_datetime DateTime64(6, 'UTC')) ENGINE=MergeTree PARTITION BY toYYYYMM(source_month) ORDER BY (source_file_id,source_row_number)")
        ch.execute(f'CREATE TABLE {database}.staging AS {database}.raw')
        ch.execute(f"INSERT INTO {database}.raw VALUES ('2024-01-01','old',0,'2024-01-01'),('2024-02-01','feb',0,'2024-02-01')")
        ch.execute(f"INSERT INTO {database}.staging VALUES ('2024-01-01','a',0,'2002-12-01'),('2024-01-01','b',0,'2024-02-01')")
        concurrent_readers(ch, database)
        for _ in range(2):
            ch.execute(f'ALTER TABLE {database}.raw REPLACE PARTITION 202401 FROM {database}.staging')
            actual=ch.execute(f'SELECT source_file_id FROM {database}.raw ORDER BY source_file_id FORMAT TSV')
            if actual != b'a\nb\nfeb\n':
                raise IngestionError('Partition replacement or other-month preservation failed')
        if ch.execute(f'SELECT count() FROM {database}.staging FORMAT TSV').strip() != b'2':
            raise IngestionError('Staging changed')
        print(f'ClickHouse {version}: isolated concurrent readers, repeated replacement and other-month retention passed')
    finally:
        # Explicit CLI approval covers deletion of this unique scratch database only.
        ch.execute(f'DROP DATABASE {database}')


if __name__ == '__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--approve-isolated-live-probe',action='store_true')
    args=p.parse_args()
    if not args.approve_isolated_live_probe:
        p.error('Explicit approval required to create and delete a scratch database')
    load_dotenv(ROOT/'.env')
    probe(ClickHouse())
