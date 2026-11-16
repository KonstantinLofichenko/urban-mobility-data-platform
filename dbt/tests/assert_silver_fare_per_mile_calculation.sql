
SELECT
    trip_row_id,
    fare_per_mile,
    expected_fare_per_mile
FROM (
    SELECT
        trip_row_id,
        fare_per_mile,
        round(
            fare_amount / trip_distance,
            2
        ) AS expected_fare_per_mile
    FROM {{ ref('fct_yellow_taxi_trips') }}
    WHERE trip_distance > 0
)
WHERE isNull(fare_per_mile)
   OR abs(fare_per_mile - expected_fare_per_mile) > 0.001
