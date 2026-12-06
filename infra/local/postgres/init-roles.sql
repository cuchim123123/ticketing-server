-- Local disposable database and role isolation bootstrap (DB-001 / DB-002 / P01).
-- Never use the admin superuser at service runtime.

REVOKE CREATE ON SCHEMA public FROM PUBLIC;

-- Runtime roles (non-superuser, cannot create DBs or roles)
CREATE ROLE identity_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-identity-pass';
CREATE ROLE catalog_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-catalog-pass';
CREATE ROLE campaign_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-campaign-pass';
CREATE ROLE admission_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-admission-pass';
CREATE ROLE booking_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-booking-pass';
CREATE ROLE payment_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-payment-pass';
CREATE ROLE ticketing_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-ticketing-pass';
CREATE ROLE probe_a_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-probe-a-pass';
CREATE ROLE probe_b_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-probe-b-pass';
CREATE ROLE debezium_cdc LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'local-debezium-pass';

-- Seven dedicated logical databases per bounded context (+ 2 isolation probes)
CREATE DATABASE identity_db OWNER identity_app;
CREATE DATABASE catalog_db OWNER catalog_app;
CREATE DATABASE campaign_db OWNER campaign_app;
CREATE DATABASE admission_db OWNER admission_app;
CREATE DATABASE booking_db OWNER booking_app;
CREATE DATABASE payment_db OWNER payment_app;
CREATE DATABASE ticketing_db OWNER ticketing_app;
CREATE DATABASE probe_a_db OWNER probe_a_app;
CREATE DATABASE probe_b_db OWNER probe_b_app;

-- Revoke default PUBLIC connect so roles cannot connect to sibling databases
REVOKE ALL ON DATABASE identity_db FROM PUBLIC;
REVOKE ALL ON DATABASE catalog_db FROM PUBLIC;
REVOKE ALL ON DATABASE campaign_db FROM PUBLIC;
REVOKE ALL ON DATABASE admission_db FROM PUBLIC;
REVOKE ALL ON DATABASE booking_db FROM PUBLIC;
REVOKE ALL ON DATABASE payment_db FROM PUBLIC;
REVOKE ALL ON DATABASE ticketing_db FROM PUBLIC;
REVOKE ALL ON DATABASE probe_a_db FROM PUBLIC;
REVOKE ALL ON DATABASE probe_b_db FROM PUBLIC;

GRANT CONNECT, TEMP ON DATABASE identity_db TO identity_app, debezium_cdc;
GRANT CONNECT, TEMP ON DATABASE catalog_db TO catalog_app, debezium_cdc;
GRANT CONNECT, TEMP ON DATABASE campaign_db TO campaign_app, debezium_cdc;
GRANT CONNECT, TEMP ON DATABASE admission_db TO admission_app, debezium_cdc;
GRANT CONNECT, TEMP ON DATABASE booking_db TO booking_app, debezium_cdc;
GRANT CONNECT, TEMP ON DATABASE payment_db TO payment_app, debezium_cdc;
GRANT CONNECT, TEMP ON DATABASE ticketing_db TO ticketing_app, debezium_cdc;
GRANT CONNECT, TEMP ON DATABASE probe_a_db TO probe_a_app;
GRANT CONNECT, TEMP ON DATABASE probe_b_db TO probe_b_app;

-- Enable btree_gist on catalog_db for venue non-overlap exclusion constraints (BP-049)
\connect catalog_db
CREATE EXTENSION IF NOT EXISTS btree_gist;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO catalog_app;
GRANT USAGE ON SCHEMA public TO debezium_cdc;
ALTER DEFAULT PRIVILEGES FOR ROLE catalog_app IN SCHEMA public GRANT SELECT ON TABLES TO debezium_cdc;

\connect identity_db
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO identity_app;
GRANT USAGE ON SCHEMA public TO debezium_cdc;
ALTER DEFAULT PRIVILEGES FOR ROLE identity_app IN SCHEMA public GRANT SELECT ON TABLES TO debezium_cdc;

\connect campaign_db
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO campaign_app;
GRANT USAGE ON SCHEMA public TO debezium_cdc;
ALTER DEFAULT PRIVILEGES FOR ROLE campaign_app IN SCHEMA public GRANT SELECT ON TABLES TO debezium_cdc;

\connect admission_db
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO admission_app;
GRANT USAGE ON SCHEMA public TO debezium_cdc;
ALTER DEFAULT PRIVILEGES FOR ROLE admission_app IN SCHEMA public GRANT SELECT ON TABLES TO debezium_cdc;

\connect booking_db
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO booking_app;
GRANT USAGE ON SCHEMA public TO debezium_cdc;
ALTER DEFAULT PRIVILEGES FOR ROLE booking_app IN SCHEMA public GRANT SELECT ON TABLES TO debezium_cdc;

\connect payment_db
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO payment_app;
GRANT USAGE ON SCHEMA public TO debezium_cdc;
ALTER DEFAULT PRIVILEGES FOR ROLE payment_app IN SCHEMA public GRANT SELECT ON TABLES TO debezium_cdc;

\connect ticketing_db
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO ticketing_app;
GRANT USAGE ON SCHEMA public TO debezium_cdc;
ALTER DEFAULT PRIVILEGES FOR ROLE ticketing_app IN SCHEMA public GRANT SELECT ON TABLES TO debezium_cdc;

\connect probe_a_db
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO probe_a_app;

\connect probe_b_db
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO probe_b_app;
