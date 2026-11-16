
SELECT
    trip_row_id,
    average_speed_mph,
    expected_speed
FROM (
    SELECT
        trip_row_id,
        average_speed_mph,
        round(
            trip_distance * 3600.0
            / trip_duration_seconds,
            2
        ) AS expected_speed
    FROM {{ ref('fct_yellow_taxi_trips') }}
    WHERE trip_duration_seconds > 0
      AND trip_distance > 0
)
WHERE isNull(average_speed_mph)
   OR abs(average_speed_mph - expected_speed) > 0.001
