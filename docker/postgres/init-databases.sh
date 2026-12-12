#!/usr/bin/env bash
set -euo pipefail

psql -v ON_ERROR_STOP=1 \
  -v airflow_pass="$AIRFLOW_DB_PASSWORD" \
  -v metabase_pass="$METABASE_DB_PASSWORD" \
  -v warehouse_pass="$WAREHOUSE_DB_PASSWORD" \
  --username "$POSTGRES_USER" --dbname postgres <<'SQL'
CREATE ROLE airflow_user LOGIN PASSWORD :'airflow_pass';
CREATE ROLE metabase_user LOGIN PASSWORD :'metabase_pass';
CREATE ROLE warehouse_user LOGIN PASSWORD :'warehouse_pass';

CREATE DATABASE airflow_meta OWNER airflow_user;
CREATE DATABASE metabase_app OWNER metabase_user;
CREATE DATABASE warehouse OWNER warehouse_user;
SQL
