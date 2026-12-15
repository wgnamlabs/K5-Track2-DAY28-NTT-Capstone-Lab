\set ON_ERROR_STOP on
\getenv cdc_password CDC_PASSWORD
\getenv ingest_password INGEST_DB_PASSWORD
\getenv app_password APP_DB_PASSWORD
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv litellm_password LITELLM_DB_PASSWORD
\getenv langfuse_password LANGFUSE_DB_PASSWORD
\getenv agent_password AGENT_DB_PASSWORD

CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS crm;
CREATE SCHEMA IF NOT EXISTS erp;
CREATE SCHEMA IF NOT EXISTS serving;

CREATE ROLE cdc LOGIN REPLICATION PASSWORD :'cdc_password';
CREATE ROLE ingest LOGIN PASSWORD :'ingest_password';
CREATE ROLE agent_app LOGIN PASSWORD :'app_password';
CREATE ROLE airflow LOGIN PASSWORD :'airflow_password';
CREATE ROLE litellm LOGIN PASSWORD :'litellm_password';
CREATE ROLE langfuse LOGIN PASSWORD :'langfuse_password';
CREATE ROLE agent_state LOGIN PASSWORD :'agent_password';

CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE litellm OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent OWNER agent_state;

GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT USAGE ON SCHEMA serving TO ingest;

-- These defaults apply to tables created by the postgres migration owner.
ALTER DEFAULT PRIVILEGES IN SCHEMA crm, erp GRANT SELECT ON TABLES TO cdc;
ALTER DEFAULT PRIVILEGES IN SCHEMA crm, erp, serving GRANT SELECT ON TABLES TO agent_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO ingest;

-- The data migration grants agent_app INSERT on erp.credit_requests only,
-- after creating the source tables and publication.
