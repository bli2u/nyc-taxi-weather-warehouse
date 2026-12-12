#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
month="${1:?Usage: bash scripts/fetch-month.sh YYYY-MM}"
docker compose run --rm --entrypoint python toolbox /opt/airflow/src/ingest/taxi_month.py "$month"
