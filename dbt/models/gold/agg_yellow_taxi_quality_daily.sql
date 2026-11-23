{{ config(
    materialized='incremental', incremental_strategy='insert_overwrite',
    engine='MergeTree()', partition_by='toYYYYMM(source_month)',
    order_by=['source_month', 'pickup_date'], on_schema_change='fail', full_refresh=false
) }}
{% set month = m15_processing_month() %}
{% do m15_quality_require_source(month) %}
{{ m15_quality_daily_select(month) }}
