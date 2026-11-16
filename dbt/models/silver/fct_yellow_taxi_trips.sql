
{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by=['source_month', 'trip_row_id'],
    partition_by='toYYYYMM(source_month)'
) }}

SELECT
    *
FROM {{ ref('int_yellow_taxi_quality') }}
