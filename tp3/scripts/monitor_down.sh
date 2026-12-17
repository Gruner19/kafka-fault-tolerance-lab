#!/usr/bin/env bash
# Derruba o monitoramento local do TP3.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
MON="$ROOT/tp3/monitoring"
if [[ -f "$MON/data/store_exporter.pid" ]]; then
  pid="$(cat "$MON/data/store_exporter.pid")"
  if kill -0 "$pid" 2>/dev/null; then kill "$pid" || true; fi
  rm -f "$MON/data/store_exporter.pid"
fi
docker compose -f "$MON/docker-compose.monitoring.yml" down
