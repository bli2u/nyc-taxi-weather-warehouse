#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

case "${1:-}" in
  unit)
    python -m unittest discover -s tests -p 'test_*.py' -v
    ;;
  recovery)
    db=warehouse_recovery
    fixture_dir=/tmp/nyctaxi-recovery
    if docker compose exec -T postgres psql -U postgres -d postgres -Atc "SELECT 1 FROM pg_database WHERE datname='$db'" | grep -qx 1; then
      echo "Refusing to overwrite existing $db; remove it manually after inspection" >&2
      exit 1
    fi
    mkdir -p "$fixture_dir"
    chmod 777 "$fixture_dir"
    docker compose exec -T postgres createdb -U postgres -O warehouse_user "$db"
    for file in sql/migrations/[0-9][0-9][0-9]_*.sql; do
      docker compose exec -T postgres bash -c   'PGPASSWORD="$WAREHOUSE_DB_PASSWORD" psql -h 127.0.0.1 -U warehouse_user -d warehouse_recovery -v ON_ERROR_STOP=1'   < "$file" >/dev/null
    done
    docker compose run --rm -v "$fixture_dir:/recovery" -v "$PWD/tests:/opt/airflow/tests:ro" --entrypoint python toolbox /opt/airflow/tests/recovery.py
    echo "RECOVERY=PASS"
    echo "Fixture database: $db; fixture files: $fixture_dir"
    ;;
  *)
    echo "Usage: bash scripts/test.sh unit|recovery" >&2
    exit 2
    ;;
esac
