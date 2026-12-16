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
    mode = params['execution_mode']
    if mode not in ('preparation', 'processing', 'validation-only'):
        raise ValueError('Unsupported execution_mode')
    validation = mode != 'processing'
    if mode == 'processing' and not re.fullmatch('[0-9a-f]{64}', params['approve_manifest_sha256']):
        raise ValueError('Processing requires an explicitly approved publication manifest digest')

    # XCom carries the month and mode; publication steps also carry the Raw digest.
    if previous and (
        previous['month'] != month
        or previous['mode'] != mode
    ):
        raise ValueError('Upstream task parameters differ')

    # Pass arguments directly to Python; no shell command is constructed.
    command = [
        '--step', step,
        '--processing-month', month,
        '--mode', mode,
    ]

    if previous and previous.get('digest'):
        command += ['--digest', previous['digest']]

    if previous and previous.get('source_file'):
        command += ['--source-file', previous['source_file']]

    if not validation:
        command += [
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
    # Reuse the authorized Gold build identity only in Gold containers.
    if step in ('gold_business', 'gold_quality'):
        environment['CLICKHOUSE_USER'] = os.environ['AIRFLOW_GOLD_CLICKHOUSE_USER']
        environment['PUBLICATION_CLICKHOUSE_USER'] = os.environ['AIRFLOW_GOLD_CLICKHOUSE_USER']
        for name in ('CLICKHOUSE_PASSWORD', 'DBT_ENV_SECRET_PUBLICATION_CLICKHOUSE_PASSWORD',
                     'DBT_ENV_SECRET_CLICKHOUSE_PASSWORD'):
            environment[name] = os.environ['AIRFLOW_GOLD_CLICKHOUSE_PASSWORD']
    elif step == 'validate_publication':
        environment['GOLD_READ_USER'] = os.environ['AIRFLOW_GOLD_READ_USER']
        environment['GOLD_READ_PASSWORD'] = os.environ['AIRFLOW_GOLD_READ_PASSWORD']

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

    # Only the download task can write the persistent input cache in validation mode.
    if step == 'download_source':
        volumes[root + '/data/input'] = {
            'bind': '/workspace/data/input',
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
# Preparation is the default; a separate processing run requires explicit approval.
with DAG(
    dag_id='yellow_taxi_monthly_pipeline',
    description='Manual TLC preparation or approved Bronze -> Raw -> Silver -> Gold processing.',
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
        'execution_mode': Param(
            'preparation', type='string',
            enum=['preparation', 'processing', 'validation-only'],
            description='Prepare an approval digest, process an approved plan, or validate an existing month.',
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
    def download_source():
        """Download or reuse the monthly TLC file in the shared input cache."""
        return dispatch('download_source')

    @task
    def check_source(previous):
        """Validate the selected source and publication prerequisites."""
        return dispatch('check_source', previous)

    @task
    def bronze_to_raw(previous):
        """Validate existing Raw data or dispatch the approved Raw load."""
        return dispatch('bronze_to_raw', previous)

    @task
    def raw_to_silver(previous):
        """Run the guarded Silver preflight or approved dbt processing."""
        return dispatch('raw_to_silver', previous)

    @task.short_circuit
    def require_processing(previous):
        """Preparation ends successfully here; no warehouse task is executed."""
        proceed = previous['mode'] != 'preparation'
        if not proceed:
            LOG.info('Preparation complete. Copy the manifest digest from check_source; processing tasks are skipped.')
        return proceed

    @task
    def gold_business(previous):
        """Build or validate only the three business aggregate models."""
        return dispatch('gold_business', previous)

    @task
    def gold_quality(previous):
        """Build or validate only the two strict quality aggregate models."""
        return dispatch('gold_quality', previous)

    @task
    def validate_publication(business, quality):
        """Reconcile completed Raw/Silver/Gold after both branches succeed."""
        for key in ('month', 'mode', 'digest'):
            if business[key] != quality[key]:
                raise ValueError('Gold branches disagree on publication parameters')
        return dispatch('validate_publication', business)

    downloaded = download_source()
    source = check_source(downloaded)
    processing_gate = require_processing(source)
    raw = bronze_to_raw(source)
    processing_gate >> raw
    silver = raw_to_silver(raw)
    business = gold_business(silver)
    quality = gold_quality(silver)
    validation = validate_publication(business, quality)
