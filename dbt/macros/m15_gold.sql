{% macro m15_processing_month() %}
    {% set month = var('processing_month', none) %}
    {% if execute %}
        {% if month is not string or not modules.re.fullmatch('[0-9]{4}-(0[1-9]|1[0-2])-01', month)
              or month < '1970-01-01' or month > '2149-06-01' %}
            {{ exceptions.raise_compiler_error('Gold requires processing_month as a quoted YYYY-MM-01 within ClickHouse Date bounds') }}
        {% endif %}
        {% if flags.FULL_REFRESH %}
            {{ exceptions.raise_compiler_error('Gold full refresh is disabled; backfill complete months individually') }}
        {% endif %}
    {% endif %}
    {{ return(month) }}
{% endmacro %}

{% macro m15_trip_metrics() %}
    count() AS trip_count,
    sum(fare_amount) AS total_fare_amount,
    sum(total_amount) AS total_revenue,
    sum(trip_distance) AS total_trip_distance,
    avgOrNull(fare_amount) AS avg_fare_amount,
    avgOrNull(trip_distance) AS avg_trip_distance,
    avgOrNull(trip_duration_seconds) AS avg_trip_duration_seconds,
    avgOrNull(average_speed_mph) AS avg_speed_mph,
    count(average_speed_mph) AS speed_sample_count
{% endmacro %}

{% test m15_unique_grain(model, columns) %}
    SELECT {{ columns | join(', ') }}, count() AS copies
    FROM {{ model }}
    GROUP BY {{ columns | join(', ') }}
    HAVING copies > 1
{% endtest %}

{% test m15_nonnegative(model, column_name) %}
    SELECT {{ column_name }} FROM {{ model }} WHERE {{ column_name }} < 0
{% endtest %}

{% test m15_trip_count_reconciliation(model) %}
    {% set month = m15_processing_month() %}
    SELECT toDate('{{ month }}') AS source_month, e.valid_trips, a.aggregate_trips
    FROM (
        SELECT count() AS valid_trips
        FROM {{ ref('int_yellow_taxi_valid_trips') }}
        WHERE source_month = toDate('{{ month }}')
    ) AS e
    CROSS JOIN (
        SELECT coalesce(sum(trip_count), 0) AS aggregate_trips
        FROM {{ model }}
        WHERE source_month = toDate('{{ month }}')
    ) AS a
    WHERE e.valid_trips = 0 OR e.valid_trips != a.aggregate_trips
{% endtest %}

{% test m15_metric_reconciliation(model, grain, expressions) %}
    {% set month = m15_processing_month() %}
    WITH expected AS (
        SELECT
            {% for column in grain %}
            {{ expressions[column] }} AS {{ column }},
            {% endfor %}
            {{ m15_trip_metrics() }},
            toUInt8(1) AS expected_present
        FROM {{ ref('int_yellow_taxi_valid_trips') }}
        WHERE source_month = toDate('{{ month }}')
        GROUP BY {{ grain | join(', ') }}
    ), actual AS (
        SELECT *, toUInt8(1) AS actual_present FROM {{ model }}
        WHERE source_month = toDate('{{ month }}')
    )
    SELECT 1 AS mismatch
    FROM expected AS e
    FULL OUTER JOIN actual AS a ON
        {% for column in grain %}
        e.{{ column }} = a.{{ column }}{{ ' AND' if not loop.last }}
        {% endfor %}
    WHERE coalesce(e.expected_present, 0) != 1
       OR coalesce(a.actual_present, 0) != 1
       OR e.trip_count != a.trip_count
       OR e.speed_sample_count != a.speed_sample_count
       {% for metric in ['total_fare_amount', 'total_revenue', 'total_trip_distance',
                         'avg_fare_amount', 'avg_trip_distance',
                         'avg_trip_duration_seconds', 'avg_speed_mph'] %}
       OR isNull(e.{{ metric }}) != isNull(a.{{ metric }})
       OR abs(ifNull(e.{{ metric }}, 0) - ifNull(a.{{ metric }}, 0))
          > greatest(0.0001, abs(ifNull(e.{{ metric }}, 0)) * 1e-12)
       {% endfor %}
{% endtest %}
