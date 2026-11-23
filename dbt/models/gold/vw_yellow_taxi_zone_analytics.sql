{{ config(materialized='view') }}

SELECT
    a.source_month,
    a.pickup_location_id,
    d.borough,
    d.zone_name,
    d.service_zone,
    coalesce(d.zone_match, 0) = 1 AS is_zone_matched,
    a.trip_count,
    a.total_fare_amount,
    a.total_revenue,
    a.total_trip_distance,
    a.avg_fare_amount,
    a.avg_trip_distance,
    a.avg_trip_duration_seconds,
    a.avg_speed_mph,
    a.speed_sample_count
FROM {{ ref('agg_yellow_taxi_zone') }} AS a
LEFT JOIN (
    SELECT
        location_id,
        toNullable(borough) AS borough,
        toNullable(zone_name) AS zone_name,
        toNullable(service_zone) AS service_zone,
        toUInt8(1) AS zone_match
    FROM {{ ref('dim_taxi_zone') }}
) AS d ON a.pickup_location_id = d.location_id
