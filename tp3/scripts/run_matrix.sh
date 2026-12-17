#!/usr/bin/env bash
# Executa a matriz E0–E9 com N repetições e agrega os resultados.
#
#   tp3/scripts/run_matrix.sh                 # 3 repetições, saída em tp3/output
#   TP3_REPS=1 tp3/scripts/run_matrix.sh      # fumaça
#   TP3_SCENARIOS="E0-baseline-majority" tp3/scripts/run_matrix.sh
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TP3="$ROOT/tp3"
PY="$ROOT/.venv/bin/python"
OUT="${TP3_OUT:-$TP3/output}"
REPS="${TP3_REPS:-3}"
SCENARIOS="${TP3_SCENARIOS:-E0-baseline-majority E1-baseline-w1 E2-f2-1-secondary-idle E3-f2-1-primary-idle E4-f2-2-primary-inflight E5-f2-3a-secondary-propagation E6-f2-3b-primary-midwrite E7-quorum-loss E8-w1-primary-failure E9-w1-forced-rollback}"

mkdir -p "$OUT"
failed=0
for scenario in $SCENARIOS; do
  echo "===== $scenario ($REPS repetição(ões))"
  if ! "$PY" "$TP3/src/harness/run_experiment.py" \
      --scenario "$TP3/src/harness/scenarios/$scenario.yaml" \
      --out "$OUT" --repetitions "$REPS"; then
    failed=$((failed + 1))
  fi
done

"$PY" "$TP3/src/harness/aggregate.py" --out "$OUT"

if [[ "$failed" -ne 0 ]]; then
  echo "ERRO: $failed cenário(s) falharam; veja $OUT/report.md" >&2
  exit 1
fi
echo "Matriz concluída. Relatório: $OUT/report.md"
