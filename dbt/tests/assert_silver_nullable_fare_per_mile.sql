
SELECT trip_row_id
FROM {{ ref('fct_yellow_taxi_trips') }}
WHERE isNull(fare_per_mile) != (trip_distance <= 0)
