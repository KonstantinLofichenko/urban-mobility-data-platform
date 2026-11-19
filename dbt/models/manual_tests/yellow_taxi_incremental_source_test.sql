{{ config(
    materialized='table',
    schema='incremental_manual_test',
    engine='MergeTree()',
    order_by=['source_month', 'trip_row_id'],
    partition_by='toYYYYMM(source_month)'
) }}

{% set test_phase = var('test_phase', 'initial') %}
{% if test_phase not in ['initial', 'changed'] %}
    {{ exceptions.raise_compiler_error("test_phase must be 'initial' or 'changed'") }}
{% endif %}

{# Synthetic identifiers only; these are not native NYC TLC trip IDs. #}
{% set january = [(101, '2024-01-01', 10), (102, '2024-01-01', 12)] %}
{% if test_phase == 'initial' %}
    {% set february = [
        (1, '2024-02-01', 15),
        (2, '2024-02-01', 20),
        (3, '2024-02-01', 25),
        (4, '2024-02-01', 30),
        (5, '2024-02-01', 35)
    ] %}
{% else %}
    {% set february = [
        (1, '2024-02-01', 15),
        (2, '2024-02-01', 120),
        (3, '2024-02-01', 25),
        (5, '2024-02-01', 35),
        (6, '2024-02-01', 40)
    ] %}
{% endif %}

SELECT
    toUInt32(test_record.1) AS row_id,
    toDate(test_record.2) AS source_month,
    toFloat64(test_record.3) AS fare_amount,
    concat('synthetic:', toString(test_record.1)) AS trip_row_id
FROM (
    SELECT arrayJoin([
        {% for row in january + february %}
        ({{ row[0] }}, '{{ row[1] }}', {{ row[2] }}){{ ',' if not loop.last }}
        {% endfor %}
    ]) AS test_record
)
