{% macro m15_quality_flags() %}
{{ return(['is_invalid_duration', 'is_zero_distance', 'is_extreme_distance',
           'is_suspicious_speed', 'is_missing_passenger_count', 'is_negative_fare',
           'is_negative_total', 'is_pickup_outside_source_month']) }}
{% endmacro %}

{% macro m15_quality_excluded() %}
({{ m15_quality_flags() | join(' OR ') }})
{% endmacro %}

{% macro m15_quality_require_source(month) %}
{% if execute %}
    {% set check_sql %}
        SELECT count() AS trips, uniqExact(trip_row_id) AS unique_trips,
               (SELECT count() FROM {{ source('mobility', 'yellow_taxi_raw') }}
                WHERE source_month = toDate('{{ month }}')) AS raw_trips
        FROM {{ ref('fct_yellow_taxi_trips') }}
        WHERE source_month = toDate('{{ month }}')
    {% endset %}
    {% set result = run_query(check_sql) %}
    {% if result.rows[0][0] == 0 or result.rows[0][0] != result.rows[0][1]
          or result.rows[0][0] != result.rows[0][2] %}
        {{ exceptions.raise_compiler_error('Quality Gold requires nonempty, unique Silver trips matching the Raw month count') }}
    {% endif %}
{% endif %}
{% endmacro %}

{% macro m15_quality_daily_select(month) %}
SELECT source_month, toDate32(tpep_pickup_datetime) AS pickup_date,
       count() AS total_trips,
       countIf(NOT {{ m15_quality_excluded() }}) AS valid_trips,
       countIf({{ m15_quality_excluded() }}) AS excluded_trips
FROM {{ ref('fct_yellow_taxi_trips') }}
WHERE source_month = toDate('{{ month }}')
GROUP BY source_month, pickup_date
{% endmacro %}

{% macro m15_quality_reasons_select(month) %}
WITH monthly AS (
    SELECT source_month, count() AS total_trips,
           countIf(NOT {{ m15_quality_excluded() }}) AS valid_trips,
           countIf({{ m15_quality_excluded() }}) AS excluded_trips,
           {% for flag in m15_quality_flags() %}
           countIf({{ flag }}) AS {{ flag }}_count{{ ',' if not loop.last }}
           {% endfor %}
    FROM {{ ref('fct_yellow_taxi_trips') }}
    WHERE source_month = toDate('{{ month }}')
    GROUP BY source_month
)
SELECT source_month, tupleElement(reason, 1) AS quality_reason,
       tupleElement(reason, 2) AS issue_trip_count,
       total_trips, valid_trips, excluded_trips
FROM monthly
ARRAY JOIN [
    {% for flag in m15_quality_flags() %}
    tuple('{{ flag }}', {{ flag }}_count){{ ',' if not loop.last }}
    {% endfor %}
] AS reason
{% endmacro %}

{% test m15_quality_identity(model) %}
SELECT * FROM {{ model }}
WHERE total_trips != valid_trips + excluded_trips OR total_trips = 0
   OR valid_trips < 0 OR excluded_trips < 0
{% endtest %}

{% test m15_quality_reconciliation(model, kind) %}
{% set month = m15_processing_month() %}
WITH expected AS (
    {% if kind == 'daily' %}{{ m15_quality_daily_select(month) }}
    {% else %}{{ m15_quality_reasons_select(month) }}{% endif %}
), e AS (SELECT *, 1 AS present FROM expected),
a AS (SELECT *, 1 AS present FROM {{ model }} WHERE source_month = toDate('{{ month }}'))
SELECT 1 AS mismatch FROM e FULL OUTER JOIN a
 ON e.source_month = a.source_month
 AND {% if kind == 'daily' %}e.pickup_date = a.pickup_date{% else %}e.quality_reason = a.quality_reason{% endif %}
WHERE coalesce(e.present, 0) != 1 OR coalesce(a.present, 0) != 1
   OR e.total_trips != a.total_trips OR e.valid_trips != a.valid_trips
   OR e.excluded_trips != a.excluded_trips
   {% if kind != 'daily' %}OR e.issue_trip_count != a.issue_trip_count{% endif %}
{% endtest %}
