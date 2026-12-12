#!/usr/bin/env bash
set -euo pipefail
mkdir -p .runtime/geo-deps .runtime/maps
docker compose run --rm --user 0:0 --entrypoint python toolbox \
  -m pip install --no-cache-dir --target /opt/airflow/geo-deps \
  pyshp==2.3.1 pyproj==3.7.2
docker compose run --rm --entrypoint python toolbox \
  -c 'import shapefile, pyproj; print("GEO_DEPS_READY")'
