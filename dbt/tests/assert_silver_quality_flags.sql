
SELECT trip_row_id
FROM {{ ref('fct_yellow_taxi_trips') }}
WHERE
       is_invalid_duration != (trip_duration_seconds <= 0)
    OR is_zero_distance != (trip_distance = 0)
    OR is_extreme_distance != (trip_distance > 100)
    OR is_suspicious_speed !=
        ifNull(average_speed_mph > 100, 0)
    OR is_missing_passenger_count != isNull(passenger_count)
    OR is_negative_fare != (fare_amount < 0)
    OR is_negative_total != (total_amount < 0)
    OR is_pickup_outside_source_month !=
        (toYYYYMM(tpep_pickup_datetime) != toYYYYMM(source_month))
