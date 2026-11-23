-- REVIEW ONLY: do not run without explicit approval for user/grant changes.
-- Replace the placeholder privately; never commit an executable secret.
-- readonly=2 permits session settings used by JDBC, while disallowing writes.
CREATE USER mobility_bi_reader
IDENTIFIED WITH sha256_password BY 'REPLACE_PRIVATELY_BEFORE_EXECUTION'
SETTINGS readonly = 2;

GRANT SELECT ON mobility_dbt.agg_yellow_taxi_daily TO mobility_bi_reader;
GRANT SELECT ON mobility_dbt.agg_yellow_taxi_hourly TO mobility_bi_reader;
GRANT SELECT ON mobility_dbt.agg_yellow_taxi_zone TO mobility_bi_reader;
GRANT SELECT ON mobility_dbt.dim_taxi_zone TO mobility_bi_reader;
GRANT SELECT ON mobility_dbt.vw_yellow_taxi_zone_analytics TO mobility_bi_reader;
-- No raw/silver access, writes, grant option, or access-management privileges.
