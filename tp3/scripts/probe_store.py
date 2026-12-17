#!/usr/bin/env python3
"""Inspeção rápida do Cluster Store: topologia, R, membros e oplog."""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from store.mongo_store import MongoStore


def main() -> int:
    store = MongoStore("mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0")
    try:
        print("== replica set ==")
        print(json.dumps(store.replica_set_info(), indent=2, ensure_ascii=False, default=str))
        print("== estado R ==")
        print(json.dumps(store.get_state(include_history=False).to_dict(), indent=2, ensure_ascii=False, default=str))
        print("== snapshots por membro ==")
        print(json.dumps(store.snapshot_all(), indent=2, ensure_ascii=False, default=str))
    finally:
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
