-- REVIEW ONLY. Do not execute before approval and secure account creation.
-- Proposed user: mobility_processing, independent secret supplied privately,
-- sha256_password authentication; no access management or grant option.
-- Permit the existing Docker processing network only (confirm its CIDR at apply).
-- Existing mobility_user and mobility_mcp_reader remain unchanged.
GRANT SELECT, INSERT, ALTER DELETE ON mobility.yellow_taxi_raw TO mobility_processing;
GRANT SELECT, INSERT, TRUNCATE ON mobility.yellow_taxi_raw_staging TO mobility_processing;
GRANT SELECT ON mobility_dbt.stg_yellow_taxi TO mobility_processing;
GRANT SELECT ON mobility_dbt.int_yellow_taxi_quality TO mobility_processing;
GRANT SELECT, INSERT, ALTER DELETE ON mobility_dbt.fct_yellow_taxi_trips TO mobility_processing;
-- dbt 1.10.4 invocation-specific new_data, tmp and backup helper relations.
GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON mobility_dbt.fct_yellow_taxi_trips__dbt* TO mobility_processing;
-- Initial target creation (current target exists; useful if absent on a fresh setup).
GRANT CREATE TABLE ON mobility_dbt.fct_yellow_taxi_trips TO mobility_processing;
GRANT SELECT ON system.columns TO mobility_processing;
GRANT SELECT ON system.tables TO mobility_processing;
GRANT SELECT ON system.databases TO mobility_processing;
GRANT SELECT ON system.processes TO mobility_processing;
-- No Gold, shadow database, schema migration, CREATE DATABASE/VIEW, broad ALTER,
-- KILL QUERY, user administration, or GRANT OPTION.
