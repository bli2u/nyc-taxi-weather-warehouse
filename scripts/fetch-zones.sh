#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose run --rm --entrypoint python toolbox /opt/airflow/src/ingest/zones.py
