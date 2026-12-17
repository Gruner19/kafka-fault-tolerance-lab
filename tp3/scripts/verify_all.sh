#!/usr/bin/env bash
# Verifica novamente todos os runs e regenera CSV/Markdown.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TP3="$ROOT/tp3"
PY="$ROOT/.venv/bin/python"
OUT="${TP3_OUT:-$TP3/output}"

for dir in "$OUT"/*/*/; do
  [[ -f "$dir/meta.json" ]] || continue
  "$PY" "$TP3/src/harness/verify_run.py" "$dir" >/dev/null || true
done
"$PY" "$TP3/src/harness/aggregate.py" --out "$OUT"
