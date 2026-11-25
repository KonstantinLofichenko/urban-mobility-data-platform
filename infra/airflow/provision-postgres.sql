-- REVIEW ONLY: explicit approval required before executing these user/DB changes.
-- Target the existing PostgreSQL instance's postgres maintenance database.
-- Supply AIRFLOW_DB_PASSWORD privately via environment, never -v password=... argv.
-- Execute ONCE with psql -v ON_ERROR_STOP=1; an existing name fails closed.
\getenv airflow_db_password AIRFLOW_DB_PASSWORD
\if :{?airflow_db_password}
SELECT :'airflow_db_password' ~ '^[0-9a-f]{64}$' AS airflow_password_valid \gset
\if :airflow_password_valid
CREATE ROLE mobility_airflow LOGIN PASSWORD :'airflow_db_password'
  NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
CREATE DATABASE mobility_airflow OWNER mobility_airflow;
\else
\echo 'Expected the 64-hex-character password from prepare_env.py; no provisioning performed.'
\quit 1
\endif
\else
\echo 'Missing AIRFLOW_DB_PASSWORD; no provisioning performed.'
\quit 1
\endif
-- No changes to metabase database, tables, users or existing grants.
-- Runtime airflow-init repeats only airflow db migrate, not this provisioning.
