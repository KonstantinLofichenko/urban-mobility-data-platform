-- REVIEW ONLY. Run once after explicit approval, against postgres maintenance DB.
-- Uses only new role/database names; no ALTER of existing credentials/databases.
\set ON_ERROR_STOP on
SELECT current_database() = 'postgres' AND current_setting('server_version_num')::int / 10000 = 16 AS correct_target \gset
\if :correct_target
\else
\echo 'Expected PostgreSQL 16 postgres maintenance database; stopped.'
\quit 1
\endif
\getenv publication_password PUBLICATION_DB_PASSWORD
\if :{?publication_password}
SELECT :'publication_password' ~ '^[0-9a-f]{64}$' AS valid_password \gset
\else
\echo 'Missing PUBLICATION_DB_PASSWORD; stopped.'
\quit 1
\endif
\if :valid_password
\else
\echo 'Expected a separate 64-hex-character application password; stopped.'
\quit 1
\endif
-- Existing names fail closed. No idempotent role/password modification.
BEGIN;
CREATE ROLE mobility_publication_owner NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
CREATE ROLE mobility_publication_app LOGIN PASSWORD :'publication_password'
  NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;
COMMIT;
CREATE DATABASE mobility_publication OWNER mobility_publication_owner;
\connect mobility_publication
BEGIN;
REVOKE ALL ON DATABASE mobility_publication FROM PUBLIC;
GRANT CONNECT ON DATABASE mobility_publication TO mobility_publication_app;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
ALTER SCHEMA public OWNER TO mobility_publication_owner;
SET LOCAL ROLE mobility_publication_owner;
\ir ../../sql/postgres/publication_coordinator.sql
GRANT USAGE ON SCHEMA public TO mobility_publication_app;
GRANT SELECT, INSERT ON publications, operations TO mobility_publication_app;
GRANT UPDATE (status) ON publications, operations TO mobility_publication_app;
COMMIT;
-- No membership in owner role, DELETE, TRUNCATE, CREATE or trigger management.
-- Owner/admin credentials are used only for the separately approved one-time import.
