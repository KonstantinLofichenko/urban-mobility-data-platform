{{ config(
    materialized='incremental',
    schema='incremental_manual_test',
    engine='MergeTree()',
    order_by=['source_month', 'trip_row_id'],
    partition_by='toYYYYMM(source_month)',
    incremental_strategy='insert_overwrite'
) }}

{% if is_incremental() %}
    {% set processing_month = var('processing_month', none) %}
    {# Limit this isolated experiment to its two nonempty synthetic months. #}
    {% if processing_month not in ['2024-01-01', '2024-02-01'] %}
        {{ exceptions.raise_compiler_error(
            "Incremental test runs require processing_month: '2024-01-01' or '2024-02-01'"
        ) }}
    {% endif %}
{% endif %}

SELECT
    row_id,
    source_month,
    fare_amount,
    trip_row_id
FROM {{ ref('yellow_taxi_incremental_source_test') }}
{% if is_incremental() %}
WHERE source_month = toDate('{{ processing_month }}')
{% endif %}
