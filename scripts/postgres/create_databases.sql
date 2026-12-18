-- Databases and roles for the orchestration and observability services, in the project's PostgreSQL.
-- Run by the create-databases one-shot service (docker-compose.yml) on every `up`; safe to rerun.
--   airflow         Airflow's metadata database (DAG runs, task instances, XComs, connections)
--   marquez         Marquez's lineage store (jobs, datasets, runs, OpenLineage events)
--   grafana_reader  read-only login for Grafana's dashboards (pg_read_all_data: SELECT on every table)
--   dashboard_reader read-only login for the Streamlit dashboard; also read-only per session, so even a mistaken
--                   UPDATE from the app fails (default_transaction_read_only)
-- Passwords arrive as psql variables from environment variables; none are written here.

SELECT format('CREATE ROLE airflow LOGIN PASSWORD %L', :'airflow_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'airflow') \gexec
SELECT 'CREATE DATABASE airflow OWNER airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow') \gexec

SELECT format('CREATE ROLE marquez LOGIN PASSWORD %L', :'marquez_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'marquez') \gexec
SELECT 'CREATE DATABASE marquez OWNER marquez'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'marquez') \gexec

SELECT format('CREATE ROLE grafana_reader LOGIN PASSWORD %L', :'grafana_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_reader') \gexec
GRANT pg_read_all_data TO grafana_reader;

SELECT format('CREATE ROLE dashboard_reader LOGIN PASSWORD %L', :'dashboard_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dashboard_reader') \gexec
GRANT pg_read_all_data TO dashboard_reader;
ALTER ROLE dashboard_reader SET default_transaction_read_only = on;
