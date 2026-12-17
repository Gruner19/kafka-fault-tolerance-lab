#!/usr/bin/env bash
# Salva uma fotografia das consultas Prometheus usadas no relatório.
#
#   tp3/scripts/monitor_snapshot.sh
#   PROM_URL=http://127.0.0.1:9090 tp3/scripts/monitor_snapshot.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT="${TP3_OUT:-$ROOT/tp3/output}"
PROM="${PROM_URL:-http://127.0.0.1:9090}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$OUT"
JSON="$OUT/monitoring-$STAMP.json"
MD="$OUT/monitoring-$STAMP.md"

queries=(
  "tp3_store_up"
  "tp3_store_counter"
  "tp3_store_history"
  "tp3_store_primary_writable"
  "tp3_store_repl_term"
  "tp3_store_primary_changes_total"
  "tp3_store_member_state"
  "tp3_store_member_health"
  "tp3_store_member_lag_seconds"
  "mongodb_ss_opcounters"
  "mongodb_ss_connections"
  "mongodb_rs_members_state"
)

echo "{" >"$JSON"
first=1
for query in "${queries[@]}"; do
  body="$(curl -fsS -G --data-urlencode "query=$query" "$PROM/api/v1/query")"
  [[ $first -eq 1 ]] || echo "," >>"$JSON"
  first=0
  printf '%s' "\"$query\": $body" >>"$JSON"
done
echo "}" >>"$JSON"

{
  echo "# Fotografia de monitoramento — $STAMP"
  echo
  echo "Prometheus: $PROM"
  echo
  for query in "${queries[@]}"; do
    echo "## \`$query\`"
    echo
    echo '```json'
    jq -c ".data.result" <<<"$(jq -r --arg q "$query" '.[$q]' "$JSON")"
    echo '```'
    echo
  done
} >"$MD"

echo "JSON: $JSON"
echo "Markdown: $MD"
