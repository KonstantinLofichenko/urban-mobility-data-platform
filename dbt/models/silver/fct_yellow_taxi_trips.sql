{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    engine='MergeTree()',
    order_by=['source_month', 'trip_row_id'],
    partition_by='toYYYYMM(source_month)',
    on_schema_change='fail',
    full_refresh=false
) }}

{% set processing_month = var('processing_month', none) %}
{% do m14_require_silver_preflight(processing_month) %}

SELECT
    *
FROM {{ ref('int_yellow_taxi_quality') }}
WHERE source_month = toDate('{{ processing_month }}')
