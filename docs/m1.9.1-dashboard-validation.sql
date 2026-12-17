-- Executed read-only against the existing ClickHouse BI account on 2026-12-17.
-- Independent references for Query Builder questions 62 and 63.

-- calendar_demand
SELECT source_month, sum(trip_count) AS business_trips,
 dateDiff('day', source_month, addMonths(source_month, 1)) AS calendar_days,
 sum(trip_count) / calendar_days AS average_daily_trips
FROM mobility_dbt.agg_yellow_taxi_daily
WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2025-01-01')
GROUP BY source_month ORDER BY source_month;

-- exclusion_rates
WITH business AS (
 SELECT source_month, sum(trip_count) AS business_trips
 FROM mobility_dbt.agg_yellow_taxi_daily
 WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2025-01-01')
 GROUP BY source_month
), quality AS (
 SELECT source_month, sum(total_trips) AS source_trips,
 sum(excluded_trips) AS strict_excluded_trips
 FROM mobility_dbt.agg_yellow_taxi_quality_daily
 WHERE source_month >= toDate('2024-01-01') AND source_month < toDate('2025-01-01')
 GROUP BY source_month
)
SELECT q.source_month, q.source_trips, b.business_trips, q.strict_excluded_trips,
 100.0 * q.strict_excluded_trips / q.source_trips AS strict_exclusion_rate,
 100.0 * (q.source_trips - b.business_trips) / q.source_trips AS business_exclusion_rate
FROM quality AS q INNER JOIN business AS b USING (source_month)
ORDER BY source_month;
