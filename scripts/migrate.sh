#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

for file in sql/migrations/[0-9][0-9][0-9]_*.sql; do
  echo "APPLYING=$file"
  docker compose exec -T postgres bash -c \
    'PGPASSWORD="$WAREHOUSE_DB_PASSWORD" psql -h 127.0.0.1 -U warehouse_user -d warehouse -v ON_ERROR_STOP=1' \
    < "$file"
done

echo "MIGRATIONS=PASS"
