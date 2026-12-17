#!/usr/bin/env bash
# Sobe Prometheus + Grafana + exporters MongoDB e o exporter da aplicação.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TP3="$ROOT/tp3"
MON="$TP3/monitoring"
PY="$ROOT/.venv/bin/python"
mkdir -p "$MON/data" "$MON/data/prometheus" "$MON/data/grafana"

docker compose -f "$MON/docker-compose.monitoring.yml" up -d

if [[ -f "$MON/data/store_exporter.pid" ]] && kill -0 "$(cat "$MON/data/store_exporter.pid")" 2>/dev/null; then
  echo "exporter da aplicação já está rodando"
else
  PYTHONPATH="$TP3/src" nohup "$PY" -m monitoring.store_exporter \
    --port 9219 \
    >"$MON/data/store_exporter.log" 2>&1 &
  echo $! >"$MON/data/store_exporter.pid"
  echo "exporter da aplicação iniciado (pid $(cat "$MON/data/store_exporter.pid"))"
fi

for url in http://127.0.0.1:9090/-/ready http://127.0.0.1:3000/api/health http://127.0.0.1:9219/metrics; do
  for _ in $(seq 1 40); do
    if curl -fsS "$url" >/dev/null 2>&1; then break; fi
    sleep 0.5
  done
done

echo "Prometheus: http://localhost:9090"
echo "Grafana:    http://localhost:3000 (admin/admin)"
echo "Exporter:   http://localhost:9219/metrics"
