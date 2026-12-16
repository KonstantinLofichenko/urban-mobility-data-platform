"""Manual PostgreSQL-coordinated Bronze -> Raw -> Silver pipeline."""

from datetime import date, datetime, timezone
import json
import logging
import os
import re

from airflow.sdk import DAG, Param, get_current_context, task

LOG = logging.getLogger(__name__)


def validate_processing_month(value):
    """Require an explicit, valid first day of a reporting month."""
    if not isinstance(value, str) or not re.fullmatch(
        r'[0-9]{4}-(0[1-9]|1[0-2])-01', value
    ):
        raise ValueError('processing_month must be explicit YYYY-MM-01')

    date.fromisoformat(value)
    return value


def dispatch(step, previous=None):
    """Run one pipeline step in the accepted publication-runner image."""
    # Import the Docker SDK only when executing a task, not when parsing the DAG.
    import docker

    params = get_current_context()['params']
    month = validate_processing_month(params['processing_month'])
    validation = params['validation_only']

    if type(validation) is not bool:
        raise ValueError('validation_only must be boolean')

    # Each upstream XCom result carries the selected month, mode and Raw digest.
    if previous and (
        previous['month'] != month
        or previous['mode'] != ('validation-only' if validation else 'processing')
    ):
        raise ValueError('Upstream task parameters differ')

    # Pass arguments directly to Python; no shell command is constructed.
    command = [
        '--step', step,
        '--processing-month', month,
        '--mode', 'validation-only' if validation else 'processing',
    ]

    if previous:
        command += ['--digest', previous['digest']]

    if not validation:
        command += [
            '--source-file', params['source_file'],
            '--approve-manifest-sha256', params['approve_manifest_sha256'],
        ]

    # Forward only the runtime's processing configuration and credentials.
    # Airflow, Metabase and administrative credentials stay out of the runner.
    names = [
        'PUBLICATION_BACKEND',
        'PUBLICATION_PROCESSING_ENABLED',
        'PUBLICATION_MIGRATION_SHA256',
        'PUBLICATION_DB_HOST',
        'PUBLICATION_DB_PORT',
        'PUBLICATION_DB_PASSWORD',
        'CLICKHOUSE_URL',
        'CLICKHOUSE_HOST',
        'CLICKHOUSE_PORT',
        'CLICKHOUSE_USER',
        'CLICKHOUSE_PASSWORD',
        'PUBLICATION_CLICKHOUSE_USER',
        'DBT_ENV_SECRET_PUBLICATION_CLICKHOUSE_PASSWORD',
        'DBT_ENV_SECRET_CLICKHOUSE_PASSWORD',
        'CLICKHOUSE_DBT_SCHEMA',
        'MINIO_ENDPOINT_URL',
        'MINIO_USER',
        'MINIO_PASSWORD',
        'DBT_TARGET_PATH',
        'DBT_LOG_PATH',
    ]
    environment = {name: os.environ[name] for name in names}

    # Docker resolves bind-mount sources on the host, not inside Airflow.
    root = os.environ['PUBLICATION_HOST_PROJECT_DIR'].rstrip('/')
    volumes = {
        root + '/' + name: {'bind': '/workspace/' + name, 'mode': 'ro'}
        for name in ['src', 'tools', 'dbt', 'sql']
    }
    volumes[root + '/data'] = {
        'bind': '/workspace/data',
        'mode': 'ro' if validation else 'rw',
    }

    # Validation keeps data read-only; the existing lock helper needs write access
    # to the lock directory even though it does not change warehouse data.
    if validation:
        volumes[root + '/data/locks'] = {
            'bind': '/workspace/data/locks',
            'mode': 'rw',
        }

    client = docker.from_env()
    client.images.get(os.environ['PUBLICATION_RUNNER_IMAGE'])  # Fail without pulling.
    container = None

    try:
        container = client.containers.run(
            os.environ['PUBLICATION_RUNNER_IMAGE'],
            command,
            entrypoint=['python', '-m', 'src.airflow_pipeline'],
            detach=True,
            user=os.environ.get('PUBLICATION_RUNNER_USER', '1000:1000'),
            working_dir='/workspace',
            environment=environment,
            volumes=volumes,
            network=os.environ['PUBLICATION_RUNNER_NETWORK'],
            labels={
                'mobility.pipeline': 'yellow_taxi_monthly_pipeline',
                'mobility.step': step,
            },
            cap_drop=['ALL'],
            security_opt=['no-new-privileges:true'],
        )
        result = container.wait(timeout=3600)

        # Forward controlled runtime diagnostics, without dumping Docker config.
        logs = container.logs().decode('utf-8', errors='replace')
        for line in logs.splitlines():
            LOG.info('publication-runner %s', line)

        if result['StatusCode'] != 0:
            raise RuntimeError(
                'Publication runner failed; inspect task diagnostics and '
                'coordinator state; no automatic retry'
            )

        # Return the structured runtime result as the next task's XCom input.
        records = [
            json.loads(line[len('PIPELINE_RESULT '):])
            for line in logs.splitlines()
            if line.startswith('PIPELINE_RESULT ')
        ]
        if len(records) != 1 or records[0]['month'] != month:
            raise RuntimeError('Missing or inconsistent runtime result')

        return records[0]

    except docker.errors.DockerException:
        raise RuntimeError(
            'Docker runtime dispatch failed; reconcile any running child before resuming'
        ) from None

    finally:
        # Stop any remaining child before removing its container and closing Docker.
        if container is not None:
            container.reload()
            if container.status == 'running':
                container.stop(timeout=30)
            container.remove()

        client.close()


# Runs are manual, non-overlapping and have no automatic task retries.
# Validation is the default; real processing requires explicit source/approval inputs.
with DAG(
    dag_id='yellow_taxi_monthly_pipeline',
    description='Manual PostgreSQL Bronze -> Raw -> Silver; validation-only by default.',
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    is_paused_upon_creation=True,
    default_args={'owner': 'urban-mobility', 'retries': 0},
    params={
        'processing_month': Param(
            type='string',
            format='date',
            pattern=r'^[0-9]{4}-(0[1-9]|1[0-2])-01$',
            description='Required month, e.g. 2024-02-01',
        ),
        'validation_only': Param(True, type='boolean'),
        'source_file': Param(
            '',
            type='string',
            description=(
                'Processing only: '
                '/workspace/data/input/yellow_tripdata_YYYY-MM.parquet'
            ),
        ),
        'approve_manifest_sha256': Param(
            '',
            type='string',
            description='Processing only: approved planned manifest digest',
        ),
    },
    tags=['urban-mobility', 'monthly', 'postgresql'],
) as dag:

    @task
    def check_source():
        """Validate the selected source and publication prerequisites."""
        return dispatch('check_source')

    @task
    def bronze_to_raw(previous):
        """Validate existing Raw data or dispatch the approved Raw load."""
        return dispatch('bronze_to_raw', previous)

    @task
    def raw_to_silver(previous):
        """Run the guarded Silver preflight or approved dbt processing."""
        return dispatch('raw_to_silver', previous)

    @task
    def validate_publication(previous):
        """Verify publication status and consistency between Raw and Silver."""
        return dispatch('validate_publication', previous)

    # Passing each result to the next task establishes both order and data flow.
    source = check_source()
    raw = bronze_to_raw(source)
    silver = raw_to_silver(raw)
    validation = validate_publication(silver)
