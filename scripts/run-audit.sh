#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/trigger-and-wait.sh taxi_warehouse_audit '{}'
