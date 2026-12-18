-- Executed read-only evidence for docs/guides/m1.7-analytics-review.md; 2026-12-17.
-- Q1-Q3/Q5-Q12: existing BI reader. Q4: existing processing reader.

-- Q1_monthly_kpis
WITH business AS (
 SELECT source_month,sum(trip_count) AS eligible_trips,sum(total_revenue) AS revenue,
 sum(total_fare_amount)/sum(trip_count) AS average_fare,
 sum(total_trip_distance)/sum(trip_count) AS average_distance,
 uniqExact(pickup_date) AS days
 FROM mobility_dbt.agg_yellow_taxi_daily WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month
), quality AS (
 SELECT source_month,sum(total_trips) AS source_trips,sum(valid_trips) AS strict_valid,
 sum(excluded_trips) AS strict_excluded
 FROM mobility_dbt.agg_yellow_taxi_quality_daily WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month
)
SELECT b.*,q.source_trips,q.strict_valid,q.strict_excluded,
 b.revenue/b.eligible_trips AS revenue_per_eligible_trip,
 b.eligible_trips/b.days AS eligible_trips_per_day,
 100.0*q.strict_excluded/q.source_trips AS strict_exclusion_pct
FROM business b INNER JOIN quality q USING(source_month) ORDER BY source_month;

-- Q2_silver_reference
SELECT source_month,count() AS source_trips,uniqExact(trip_row_id) AS unique_trips,
 countIf(NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month)) AS eligible_trips,countIf(NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_missing_passenger_count OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month)) AS strict_valid,
 countIf(is_missing_passenger_count AND NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month)) AS eligible_missing_passengers,
 sumIf(total_amount,NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month)) AS revenue,
 sumIf(fare_amount,NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month))/countIf(NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month)) AS average_fare,
 sumIf(trip_distance,NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month))/countIf(NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month)) AS average_distance
FROM mobility_dbt.fct_yellow_taxi_trips WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month ORDER BY source_month;

-- Q3_all_business_gold
SELECT 'agg_yellow_taxi_daily' AS model,source_month,sum(trip_count) AS trips,sum(total_revenue) AS revenue FROM mobility_dbt.agg_yellow_taxi_daily WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month
UNION ALL
SELECT 'agg_yellow_taxi_hourly' AS model,source_month,sum(trip_count) AS trips,sum(total_revenue) AS revenue FROM mobility_dbt.agg_yellow_taxi_hourly WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month
UNION ALL
SELECT 'agg_yellow_taxi_zone' AS model,source_month,sum(trip_count) AS trips,sum(total_revenue) AS revenue FROM mobility_dbt.agg_yellow_taxi_zone WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month;

-- Q4_raw_counts
SELECT source_month,count() AS trips,uniqExact(trip_row_id) AS unique_trips
FROM mobility.yellow_taxi_raw WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month ORDER BY source_month;

-- Q5_weekday
SELECT toDayOfWeek(pickup_date) AS weekday,
 sum(trip_count) AS trips,uniqExact(pickup_date) AS days,sum(trip_count)/uniqExact(pickup_date) AS trips_per_day
FROM mobility_dbt.agg_yellow_taxi_daily WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY weekday ORDER BY weekday;

-- Q6_weekend_monthly
SELECT source_month,if(toDayOfWeek(pickup_date)>=6,'weekend','weekday') AS day_type,
 sum(trip_count) AS trips,uniqExact(pickup_date) AS days,sum(trip_count)/uniqExact(pickup_date) AS trips_per_day
FROM mobility_dbt.agg_yellow_taxi_daily WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month,day_type ORDER BY source_month,day_type;

-- Q7_hourly
SELECT source_month,pickup_hour,sum(trip_count) AS trips
FROM mobility_dbt.agg_yellow_taxi_hourly WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month,pickup_hour ORDER BY source_month,pickup_hour;

-- Q8_pickup_zones
SELECT pickup_location_id,zone_name,borough,sum(trip_count) AS trips,
 sum(total_revenue) AS revenue,sum(total_revenue)/sum(trip_count) AS revenue_per_trip
FROM mobility_dbt.vw_yellow_taxi_zone_analytics WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01')
GROUP BY pickup_location_id,zone_name,borough ORDER BY trips DESC LIMIT 10;

-- Q9_dropoff_zones
SELECT s.DOLocationID AS dropoff_id,d.zone_name,d.borough,count() AS trips
FROM mobility_dbt.fct_yellow_taxi_trips s LEFT JOIN mobility_dbt.dim_taxi_zone d ON s.DOLocationID=d.location_id
WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') AND NOT (is_invalid_duration OR is_zero_distance OR is_extreme_distance OR is_suspicious_speed OR is_negative_fare OR is_negative_total OR is_pickup_outside_source_month) GROUP BY dropoff_id,d.zone_name,d.borough ORDER BY trips DESC LIMIT 10;

-- Q10_quality_reasons
SELECT source_month,quality_reason,issue_trip_count,total_trips,valid_trips,excluded_trips,
 100.0*issue_trip_count/total_trips AS source_pct
FROM mobility_dbt.agg_yellow_taxi_quality_reasons WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') ORDER BY source_month,issue_trip_count DESC;

-- Q11_quality_calendar
SELECT source_month,sumIf(total_trips,pickup_date<source_month OR pickup_date>=addMonths(source_month,1)) AS outside_pickup_month,
 min(pickup_date) AS earliest_pickup,max(pickup_date) AS latest_pickup
FROM mobility_dbt.agg_yellow_taxi_quality_daily WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2024-06-01') GROUP BY source_month ORDER BY source_month;

-- Q12_dimension_uniqueness
SELECT count() AS rows,uniqExact(location_id) AS unique_ids FROM mobility_dbt.dim_taxi_zone;
