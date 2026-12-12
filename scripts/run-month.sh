#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
month="${1:?Usage: run-month.sh YYYY-MM}"
[[ "$month" =~ ^2024-0[1-3]$ ]] || {
  echo "Month outside supported range" >&2
  exit 2
}
hash="$(docker compose exec -T postgres psql -U postgres -d warehouse -Atc \
  "SELECT weather_source_hash FROM ops.published_month WHERE source_month=DATE '$month-01'")"
[[ "$hash" =~ ^[a-f0-9]{64}$ ]] || {
  echo "No pinned weather hash for $month; ingest and approve source first" >&2
  exit 2
}
bash scripts/trigger-and-wait.sh taxi_weather_monthly \
  "{\"target_month\":\"$month\",\"weather_sha256\":\"$hash\"}"
