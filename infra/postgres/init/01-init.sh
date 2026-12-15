#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  -- Roles
  CREATE ROLE cdc WITH LOGIN REPLICATION PASSWORD '${CDC_PASSWORD}';
  CREATE ROLE ingest WITH LOGIN PASSWORD '${INGEST_DB_PASSWORD}';
  CREATE ROLE agent_app WITH LOGIN PASSWORD '${APP_DB_PASSWORD}';
  CREATE ROLE airflow WITH LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
  CREATE ROLE litellm WITH LOGIN PASSWORD '${LITELLM_DB_PASSWORD}';
  CREATE ROLE langfuse WITH LOGIN PASSWORD '${LANGFUSE_DB_PASSWORD}';
  CREATE ROLE agent_state WITH LOGIN PASSWORD '${AGENT_DB_PASSWORD}';

  -- Databases
  CREATE DATABASE capstone;
  CREATE DATABASE airflow OWNER airflow;
  CREATE DATABASE litellm OWNER litellm;
  CREATE DATABASE langfuse OWNER langfuse;
  CREATE DATABASE agent OWNER agent_state;
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "capstone" <<-EOSQL
  CREATE EXTENSION IF NOT EXISTS vector;

  CREATE SCHEMA IF NOT EXISTS crm;
  CREATE SCHEMA IF NOT EXISTS erp;
  CREATE SCHEMA IF NOT EXISTS serving;

  CREATE TABLE crm.accounts (
    id text PRIMARY KEY,
    display_name text NOT NULL,
    region text NOT NULL,
    segment text NOT NULL CHECK (segment IN ('sme', 'mid', 'enterprise')),
    status text NOT NULL CHECK (status IN ('active', 'paused', 'pending')),
    credit_vnd bigint NOT NULL CHECK (credit_vnd >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
  );

  CREATE TABLE erp.orders (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    amount_vnd bigint NOT NULL CHECK (amount_vnd >= 0),
    status text NOT NULL CHECK (status IN ('draft', 'confirmed', 'paid')),
    updated_at timestamptz NOT NULL DEFAULT now()
  );

  CREATE TABLE erp.credit_requests (
    id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
    requested_vnd bigint NOT NULL CHECK (requested_vnd > 0),
    reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('submitted', 'approved', 'rejected')),
    idempotency_key text UNIQUE NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
  );

  CREATE TABLE serving.account_features (
    account_id text PRIMARY KEY,
    display_name text NOT NULL,
    region text NOT NULL,
    segment text NOT NULL,
    status text NOT NULL,
    credit_vnd bigint NOT NULL,
    confirmed_orders_count bigint NOT NULL,
    confirmed_total_vnd bigint NOT NULL,
    open_credit_requests_count bigint NOT NULL,
    gold_version bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
  );

  ALTER TABLE crm.accounts REPLICA IDENTITY FULL;
  ALTER TABLE erp.orders REPLICA IDENTITY FULL;
  ALTER TABLE erp.credit_requests REPLICA IDENTITY FULL;

  CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;

  -- Permissions for cdc (Debezium)
  GRANT USAGE ON SCHEMA crm, erp TO cdc;
  GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc;

  -- Permissions for ingest (pipeline publish)
  GRANT USAGE ON SCHEMA serving TO ingest;
  GRANT SELECT, INSERT, UPDATE, DELETE ON serving.account_features TO ingest;

  -- Permissions for agent_app (MCP data & actions)
  GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
  GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests, serving.account_features TO agent_app;
  GRANT INSERT ON erp.credit_requests TO agent_app;
EOSQL
