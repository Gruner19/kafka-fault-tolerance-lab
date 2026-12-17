#!/usr/bin/env bash
# Executa um cenário e imprime o caminho do run.
#
#   tp3/scripts/run_scenario.sh E3-f2-1-primary-idle 3
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TP3="$ROOT/tp3"
PY="$ROOT/.venv/bin/python"
SCENARIO="${1:?uso: run_scenario.sh <cenário> [repetições]}"
REPS="${2:-1}"
OUT="${TP3_OUT:-$TP3/output}"

"$PY" "$TP3/src/harness/run_experiment.py" \
  --scenario "$TP3/src/harness/scenarios/$SCENARIO.yaml" \
  --out "$OUT" --repetitions "$REPS"
