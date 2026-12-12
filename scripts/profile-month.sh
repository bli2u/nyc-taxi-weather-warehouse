#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
month="${1:?Usage: bash scripts/profile-month.sh YYYY-MM}"
docker compose run --rm --entrypoint python toolbox /opt/airflow/src/ingest/profile_month.py "$month"
