
SELECT trip_row_id
FROM {{ ref('fct_yellow_taxi_trips') }}
WHERE isNull(average_speed_mph) !=
      NOT (
          trip_duration_seconds > 0
          AND trip_distance > 0
      )
