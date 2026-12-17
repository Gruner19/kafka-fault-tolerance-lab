#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
docker compose -f docker/docker-compose.mongo.yml up -d
echo "aguardando healthchecks..."
for i in $(seq 1 60); do
  if docker inspect -f '{{.State.Health.Status}}' tp3-mongo1 2>/dev/null | grep -q healthy \
     && docker inspect -f '{{.State.Health.Status}}' tp3-mongo2 2>/dev/null | grep -q healthy \
     && docker inspect -f '{{.State.Health.Status}}' tp3-mongo3 2>/dev/null | grep -q healthy; then
    echo "mongod prontos"
    exit 0
  fi
  sleep 1
done
echo "ERRO: mongod não ficaram healthy" >&2
exit 1
