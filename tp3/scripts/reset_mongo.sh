#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO="$(cd "$ROOT/.." && pwd)"
PYTHON="${PYTHON:-$REPO/.venv/bin/python}"
cd "$ROOT"
for n in tp3-mongo1 tp3-mongo2 tp3-mongo3; do docker start "$n" >/dev/null 2>&1 || true; done
"$PYTHON" "$ROOT/scripts/init_mongo.py" >/dev/null
"$PYTHON" - <<'PY'
import sys
from pathlib import Path
sys.path.insert(0, str(Path("src").resolve()))
from store.mongo_store import MongoStore
store = MongoStore("mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0")
try:
    store.reset()
    state = store.get_state()
    print(f"R resetado: counter={state.counter} version={state.version} history={state.history_count}")
finally:
    store.close()
PY
