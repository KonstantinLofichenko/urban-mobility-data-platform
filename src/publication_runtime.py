"""Prepared production wiring; disabled without separately approved cutover state.

No initialization, migration, activation, or SQLite fallback occurs here.
"""
import argparse
import json
import logging
import os
import re

import boto3
from psycopg.conninfo import make_conninfo

from src import publication_state, postgres_launchers, run_silver
from src.ingest_yellow_taxi import BUCKET, ClickHouse, IngestionError, exclusive_attempt
from src.postgres_coordinator import Coordinator
from src.publish_yellow_taxi import diagnostic


class ProductionRuntime:
    database = 'mobility'
    silver_schema = 'mobility_dbt'

    def __init__(self):
        # Constructing configuration never opens connections or starts work.
        password = os.environ.get('PUBLICATION_DB_PASSWORD', '')
        if not re.fullmatch('[0-9a-f]{64}', password):
            raise IngestionError('Configure the separate publication application password')
        self.dsn = make_conninfo(
            host=os.getenv('PUBLICATION_DB_HOST', 'metabase-postgres'),
            port=os.getenv('PUBLICATION_DB_PORT', '5432'),
            dbname='mobility_publication', user='mobility_publication_app',
            password=password, connect_timeout=10, options='-c search_path=public,pg_catalog')

    def authorize(self, coordinator, database):
        digest = os.getenv('PUBLICATION_MIGRATION_SHA256', '')
        if (os.getenv('PUBLICATION_BACKEND') != 'postgresql'
                or os.getenv('PUBLICATION_PROCESSING_ENABLED', 'false') != 'true'
                or not re.fullmatch('[0-9a-f]{64}', digest)):
            raise IngestionError('PostgreSQL processing disabled pending approved migration and cutover')
        try:
            marker = json.loads((publication_state.STATE/'postgres.active').read_text())
            if marker != dict(backend='postgresql', database='mobility_publication', migration_sha256=digest):
                raise ValueError
            if not (publication_state.STATE/'migration.intent').is_file():
                raise ValueError
        except (OSError, ValueError, TypeError):
            raise IngestionError('Approved cutover marker and retained legacy-writer guard required') from None
        if coordinator.dsn != self.dsn or database != self.database:
            raise IngestionError('Production coordinator/target mismatch')
        return BUCKET

    def load(self, source_file, **kwargs):
        coordinator = Coordinator(self.dsn)
        # Gate precedes client construction and is checked again inside dispatch.
        self.authorize(coordinator, self.database)
        with exclusive_attempt(publication_state.LOCK):
            self.authorize(coordinator, self.database)
            ch = ClickHouse()
            try:
                s3 = boto3.client('s3', endpoint_url=os.getenv('MINIO_ENDPOINT_URL', 'http://minio:9000'),
                                  aws_access_key_id=os.environ['MINIO_USER'],
                                  aws_secret_access_key=os.environ['MINIO_PASSWORD'])
                return postgres_launchers.load(source_file, coordinator=coordinator,
                    database=self.database, s3=s3, ch=ch, _runtime=self, **kwargs)
            finally:
                ch.session.close()

    def reconcile(self, operation_id):
        coordinator = Coordinator(self.dsn)
        self.authorize(coordinator, self.database)
        with exclusive_attempt(publication_state.LOCK):
            self.authorize(coordinator, self.database)
            ch = ClickHouse()
            try:
                s3 = boto3.client('s3', endpoint_url=os.getenv('MINIO_ENDPOINT_URL', 'http://minio:9000'),
                                  aws_access_key_id=os.environ['MINIO_USER'],
                                  aws_secret_access_key=os.environ['MINIO_PASSWORD'])
                return postgres_launchers.reconcile_raw(operation_id, coordinator=coordinator,
                    database=self.database, s3=s3, ch=ch, _runtime=self)
            finally:
                ch.session.close()

    def silver(self, month, *, expected_raw_digest, **kwargs):
        coordinator = Coordinator(self.dsn)
        self.authorize(coordinator, self.database)
        with exclusive_attempt(publication_state.LOCK):
            self.authorize(coordinator, self.database)
            schema, client = run_silver.resolve_profile()
            if schema != self.silver_schema:
                client.session.close()
                raise IngestionError('Production dbt target must remain mobility_dbt')
            return postgres_launchers.run_silver(month, coordinator=coordinator,
                database=self.database, client=client, executor=run_silver.execute_dbt,
                expected_raw_digest=expected_raw_digest, _runtime=self, **kwargs)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('status')
    load = sub.add_parser('load')
    load.add_argument('--source-file', required=True)
    load.add_argument('--approve-manifest-sha256')
    load.add_argument('--dry-run', action='store_true')
    load.add_argument('--force', action='store_true')
    recovery = sub.add_parser('recover-raw')
    recovery.add_argument('--operation-id', required=True)
    silver = sub.add_parser('silver')
    silver.add_argument('--processing-month', required=True)
    silver.add_argument('--expected-raw-digest', required=True)
    silver.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    try:
        if args.command == 'status':
            print('Prepared PostgreSQL runtime; processing requires explicit enablement and approved cutover marker. No connections opened.')
            return 0
        runtime = ProductionRuntime()
        if args.command == 'load':
            runtime.load(args.source_file, approve=args.approve_manifest_sha256,
                         dry_run=args.dry_run, force=args.force)
        elif args.command == 'recover-raw':
            runtime.reconcile(args.operation_id)
        else:
            runtime.silver(args.processing_month, expected_raw_digest=args.expected_raw_digest,
                           dry_run=args.dry_run)
    except (Exception, KeyboardInterrupt) as exc:
        logging.error('Publication runtime stopped: %s', diagnostic(exc))
        return 130 if isinstance(exc, KeyboardInterrupt) else 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
