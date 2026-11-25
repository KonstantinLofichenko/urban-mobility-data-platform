"""M1.6.1: manual, log-only monthly pipeline. No data processing is wired in."""
from datetime import date, datetime, timezone
import logging
import re

from airflow.sdk import DAG, Param, get_current_context, task

LOG = logging.getLogger(__name__)


def validate_processing_month(value):
    """Reject missing, malformed and non-first-of-month values without defaults."""
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])-01', value):
        raise ValueError('processing_month must be an explicit YYYY-MM-01 string')
    try:
        date.fromisoformat(value)
    except ValueError:
        raise ValueError('processing_month must be a real calendar date') from None
    return value


def log_placeholder(task_name, processing_month, stage):
    month = validate_processing_month(processing_month)
    LOG.info('PLACEHOLDER task=%s processing_month=%s intended_stage=%s; successful placeholder completion; no data operation',
             task_name, month, stage)
    return month


with DAG(
    dag_id='yellow_taxi_monthly_pipeline',
    description='Safe monthly skeleton: six log-only tasks; no ingestion or dbt commands.',
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    is_paused_upon_creation=True,
    default_args={'owner': 'urban-mobility', 'retries': 0},
    params={'processing_month': Param(
        type='string', format='date', pattern=r'^[0-9]{4}-(0[1-9]|1[0-2])-01$',
        title='Reporting month', description='Required first day of month, e.g. 2024-02-01. No inferred source file.',
    )},
    tags=['urban-mobility', 'monthly', 'placeholder-only'],
) as dag:

    @task
    def check_source():
        month = get_current_context()['params']['processing_month']
        return log_placeholder('check_source', month, 'validate selected reporting month only')

    @task
    def bronze_to_raw(processing_month):
        return log_placeholder('bronze_to_raw', processing_month, 'future approved ingestion CLI')

    @task
    def raw_to_silver(processing_month):
        return log_placeholder('raw_to_silver', processing_month, 'future guarded Silver CLI')

    @task
    def gold_business(processing_month):
        return log_placeholder('gold_business', processing_month, 'future explicit monthly business Gold selection')

    @task
    def gold_quality(processing_month):
        return log_placeholder('gold_quality', processing_month, 'future explicit monthly quality Gold selection')

    @task
    def validate_publication(processing_month, quality_month):
        if processing_month != quality_month:
            raise ValueError("Gold branches must preserve the same processing_month")
        return log_placeholder('validate_publication', processing_month, 'future read-only reconciliation; no publication performed')

    selected_month = check_source()
    raw = bronze_to_raw(selected_month)
    silver = raw_to_silver(raw)
    business = gold_business(silver)
    quality = gold_quality(silver)
    validated = validate_publication(business, quality)
    raw >> silver >> [business, quality]
    [business, quality] >> validated
