#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project="${SMOKE_PROJECT_NAME:-nyctaxi_smoke}"
case "$project" in
  nyctaxi_smoke*) ;;
  *) echo 'SMOKE_PROJECT_NAME must start with nyctaxi_smoke' >&2; exit 2 ;;
esac
chmod -R a+rX src tests
compose=(docker compose -p "$project" -f compose.smoke.yaml)
"${compose[@]}" up -d --wait postgres
"${compose[@]}" exec -T --user postgres postgres mkdir -p /tmp/smoke-tablespace
"${compose[@]}" exec -T postgres psql -U warehouse_user -d warehouse_recovery -v ON_ERROR_STOP=1 -Atc "SELECT 'CREATE TABLESPACE taxi_temp OWNER warehouse_user LOCATION ''/tmp/smoke-tablespace'';' WHERE NOT EXISTS (SELECT 1 FROM pg_tablespace WHERE spcname='taxi_temp')" | "${compose[@]}" exec -T postgres psql -U warehouse_user -d warehouse_recovery -v ON_ERROR_STOP=1
for file in sql/migrations/*.sql; do
  "${compose[@]}" exec -T postgres psql -U warehouse_user -d warehouse_recovery -v ON_ERROR_STOP=1 < "$file" >/dev/null
done
if [[ "${1:-}" == '--bootstrap-only' ]]; then
  echo 'CI_BOOTSTRAP=PASS'
  exit 0
fi
"${compose[@]}" run --rm runner -ec 'airflow db migrate && python /opt/airflow/smoke-dags/warehouse_smoke.py'
echo 'SMOKE=PASS'
