"""Download a monthly TLC Yellow Taxi source into the shared input directory."""

import argparse
import hashlib
import json
import logging
import os
from pathlib import Path
import tempfile

import pyarrow.parquet as pq
import requests

from src.ingest_yellow_taxi import IngestionError
from src.run_silver import validate_month

LOG = logging.getLogger(__name__)
INPUT = Path(__file__).resolve().parents[1] / 'data' / 'input'


def source_url(month):
    month = validate_month(month)
    return (
        'https://d37ci6vzurychx.cloudfront.net/trip-data/'
        f'yellow_tripdata_{month[:7]}.parquet'
    )


def inspect_file(path):
    """Decode every batch so a readable footer alone cannot accept a partial file."""
    with pq.ParquetFile(path) as parquet:
        expected = parquet.metadata.num_rows
        if expected <= 0:
            raise IngestionError('Downloaded Parquet must contain at least one row')
        rows = 0
        for batch in parquet.iter_batches(batch_size=65536):
            batch.validate(full=True)
            rows += batch.num_rows
        if rows != expected:
            raise IngestionError('Downloaded Parquet row count is incomplete')
    with path.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    return rows, digest


def download(month, output_dir=INPUT):
    """Reuse valid input; publish a new file only after complete validation."""
    url = source_url(month)  # Reject invalid months before filesystem/network work.
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f'yellow_tripdata_{month[:7]}.parquet'

    if target.is_file():
        try:
            rows, digest = inspect_file(target)
        except (OSError, ValueError, IngestionError):
            LOG.warning('Existing monthly input is invalid; downloading a replacement')
        else:
            LOG.info('Source reused: month=%s rows=%d sha256=%s', month, rows, digest)
            return dict(source_file=str(target.resolve()), source_sha256=digest,
                        rows=rows, status='source-reused')

    temporary = None
    try:
        # A same-directory temporary file makes the final rename atomic.
        with tempfile.NamedTemporaryFile(
            dir=directory, prefix=f'.{target.name}.', suffix='.part', delete=False
        ) as stream:
            temporary = Path(stream.name)
            with requests.get(url, stream=True, timeout=(10, 120),
                              headers={'Accept-Encoding': 'identity'}) as response:
                response.raise_for_status()
                written = 0
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        stream.write(chunk)
                        written += len(chunk)
                length = response.headers.get('Content-Length')
                if length is not None and written != int(length):
                    raise IngestionError('Downloaded HTTP response is incomplete')
            stream.flush()
            os.fsync(stream.fileno())

        rows, digest = inspect_file(temporary)
        os.replace(temporary, target)
        fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        LOG.info('Source downloaded: month=%s rows=%d sha256=%s', month, rows, digest)
        return dict(source_file=str(target.resolve()), source_sha256=digest,
                    rows=rows, status='source-downloaded')
    except (requests.RequestException, OSError, ValueError, IngestionError) as exc:
        # Library errors can include connection details; keep diagnostics controlled.
        raise IngestionError(f'Monthly source download failed ({type(exc).__name__})') from None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--processing-month', required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    try:
        print(json.dumps(download(args.processing_month), sort_keys=True))
        return 0
    except (IngestionError, OSError) as exc:
        LOG.error('Source download stopped (%s)', type(exc).__name__)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
