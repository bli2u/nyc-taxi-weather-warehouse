#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose run --rm --entrypoint python geo-toolbox /src/ingest/zone_geojson.py
