
{{ config(materialized='view') }}

WITH trips AS (
    SELECT
        *,
        dateDiff(
            'microsecond',
            tpep_pickup_datetime,
            tpep_dropoff_datetime
        ) / 1000000.0 AS trip_duration_seconds
    FROM {{ ref('stg_yellow_taxi') }}
),

metrics AS (
    SELECT
        *,
        if(
            trip_duration_seconds > 0
            AND trip_distance > 0,
            round(
                trip_distance * 3600.0
                / trip_duration_seconds,
                2
            ),
            CAST(NULL AS Nullable(Float64))
        ) AS average_speed_mph
    FROM trips
)

SELECT
    *,

    trip_duration_seconds <= 0 AS is_invalid_duration,
    trip_distance = 0 AS is_zero_distance,
    trip_distance > 100 AS is_extreme_distance,
    ifNull(average_speed_mph > 100, 0) AS is_suspicious_speed,

    isNull(passenger_count) AS is_missing_passenger_count,
    fare_amount < 0 AS is_negative_fare,
    total_amount < 0 AS is_negative_total,

    toYYYYMM(tpep_pickup_datetime) != toYYYYMM(source_month)
        AS is_pickup_outside_source_month,

    if(
        trip_distance > 0,
        round(fare_amount / trip_distance, 2),
        CAST(NULL AS Nullable(Float64))
    ) AS fare_per_mile

FROM metrics