#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ "${1:-}" == "--ci" ]]; then
  exec bash scripts/smoke.sh --bootstrap-only
fi

if [[ ! -f .env ]]; then
  cp .env.example .env
  python - <<'PY'
from pathlib import Path
import secrets

path = Path(".env")
text = path.read_text()
for key in (
    "POSTGRES_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "METABASE_DB_PASSWORD",
    "WAREHOUSE_DB_PASSWORD",
    "AIRFLOW_API_SECRET",
    "AIRFLOW_JWT_SECRET",
    "MB_SESSION_SECRET_KEY",
):
    lines = text.splitlines()
    lines = [
        f"{key}={secrets.token_hex(32)}" if line.startswith(f"{key}=") else line
        for line in lines
    ]
    text = "\n".join(lines) + "\n"
path.write_text(text.replace("AIRFLOW_UID=50000", "AIRFLOW_UID=50000"))
PY
  echo "Created .env with generated credentials"
fi

mkdir -p .runtime/lake .runtime/logs .runtime/maps .runtime/geo-deps
if [[ ! -f .runtime/maps/zones.geojson ]]; then
  printf '{"type":"FeatureCollection","features":[]}\n' > .runtime/maps/zones.geojson
fi

# The staging tablespace lives on the Codespace's separate /tmp disk.
# Restore its directory before PostgreSQL starts after a restart.
sudo install -d -o 999 -g 999 -m 700 /tmp/nyctaxi-stage

docker compose config --quiet
if ! docker image inspect nyc-taxi-airflow:3.1.5 >/dev/null 2>&1; then
  docker compose build airflow-init
fi

docker compose up -d postgres maps
for attempt in $(seq 1 30); do
  if docker compose exec -T postgres pg_isready -U postgres -d postgres >/dev/null 2>&1; then
    break
  fi
  if [[ "$attempt" -eq 30 ]]; then
    echo 'Postgres did not become ready' >&2
    exit 1
  fi
  sleep 2
done
if [[ -z "$(docker compose exec -T postgres psql -U postgres -d postgres -Atc "SELECT 1 FROM pg_tablespace WHERE spcname='taxi_temp'")" ]]; then
  docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -d postgres -c "CREATE TABLESPACE taxi_temp OWNER warehouse_user LOCATION '/pg-temp';"
else
  # /tmp may have been cleared while the persistent PostgreSQL volume remained.
  sudo install -d -o 999 -g 999 -m 700 /tmp/nyctaxi-stage/PG_16_202307071
fi
if [[ ! -f .runtime/geo-deps/shapefile.py ]]; then
  bash scripts/install-geo-deps.sh
fi
docker compose run --rm --user 0:0 --entrypoint bash toolbox \
  -c 'chown 50000:0 /opt/airflow/auth && chmod 770 /opt/airflow/auth'
docker compose up airflow-init
docker compose up -d airflow-api airflow-scheduler airflow-dag-processor metabase
docker compose exec -T airflow-scheduler airflow pools set spark_local 1 "One local Spark job at a time"

for attempt in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:8080/api/v2/version >/dev/null \
     && curl -fsS http://127.0.0.1:3000/api/health >/dev/null \
     && curl -fsS http://127.0.0.1:8090/zones.geojson >/dev/null; then
    echo "Bootstrap ready: Airflow, Metabase, maps"
    docker compose ps
    exit 0
  fi
  sleep 5
done

echo "Bootstrap timed out; inspect docker compose logs" >&2
docker compose ps
exit 1
