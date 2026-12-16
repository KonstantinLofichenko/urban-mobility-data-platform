{{ config(materialized='ephemeral') }}

-- Business-eligible trips may have missing passenger counts.
-- All other quality checks must pass.

SELECT *  -- noqa: AM04
FROM {{ ref('fct_yellow_taxi_trips') }}
WHERE NOT (
    is_invalid_duration
    OR is_zero_distance
    OR is_extreme_distance
    OR is_suspicious_speed
    OR is_negative_fare
    OR is_negative_total
    OR is_pickup_outside_source_month
)
