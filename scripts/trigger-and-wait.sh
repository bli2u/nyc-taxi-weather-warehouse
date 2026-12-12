#!/usr/bin/env bash
set -euo pipefail

dag_id="${1:?DAG ID required}"
conf="${2-}"
[[ -n "$conf" ]] || conf='{}'
case "$dag_id" in
  taxi_zone_reference|taxi_weather_monthly|taxi_warehouse_audit) ;;
  *) echo "Unsupported DAG: $dag_id" >&2; exit 2 ;;
esac

run_id="cli__$(date -u +%Y%m%dT%H%M%S%N)"
docker compose exec -T airflow-scheduler airflow dags trigger \
  -r "$run_id" -c "$conf" "$dag_id"
echo "RUN_ID=$run_id"

for attempt in $(seq 1 120); do
  state="$(docker compose exec -T postgres psql -U postgres \
    -d airflow_meta -Atc \
    "SELECT state FROM dag_run WHERE dag_id='$dag_id' AND run_id='$run_id'")"
  case "$state" in
    success) echo "DAG_SUCCESS=$dag_id RUN_ID=$run_id"; exit 0 ;;
    failed) echo "DAG_FAILED=$dag_id RUN_ID=$run_id" >&2; exit 1 ;;
    queued|running|"") sleep 5 ;;
    *) echo "Unexpected state: $state" >&2; exit 1 ;;
  esac
done

echo "DAG_TIMEOUT=$dag_id RUN_ID=$run_id" >&2
exit 1
