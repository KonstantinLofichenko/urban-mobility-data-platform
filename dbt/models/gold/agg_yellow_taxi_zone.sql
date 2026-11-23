{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    engine='MergeTree()',
    partition_by='toYYYYMM(source_month)',
    order_by=['source_month', 'pickup_location_id'],
    on_schema_change='fail',
    full_refresh=false
) }}

{% set processing_month = m15_processing_month() %}

SELECT
    source_month,
    PULocationID AS pickup_location_id,
    {{ m15_trip_metrics() }}
FROM {{ ref('int_yellow_taxi_valid_trips') }}
WHERE source_month = toDate('{{ processing_month }}')
GROUP BY source_month, pickup_location_id
