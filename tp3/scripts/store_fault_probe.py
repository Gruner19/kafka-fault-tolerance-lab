#!/usr/bin/env python3
"""Prova integrada do Cluster Store: deduplicação e resultado desconhecido.

Executa três verificações contra o replica set local, em um banco separado
(`tp3_probe`) para não tocar no documento R dos experimentos:

1. **Deduplicação sequencial** — o mesmo `request_id` é aplicado duas vezes;
   a primeira chamada é `APPLIED`, a segunda `DUPLICATE`, e R incrementa uma vez.
2. **Deduplicação concorrente** — 8 threads aplicam o mesmo rid ao mesmo tempo;
   exatamente uma recebe `APPLIED`, as demais `DUPLICATE`, e R incrementa uma vez.
3. **Resultado desconhecido** — um `failCommand` persistente faz a escrita
   falhar até o deadline; a chamada devolve `UNKNOWN` sem efeito. O failpoint é
   removido, o mesmo rid é reenviado e a aplicação acontece uma única vez.

Requer o cluster local com `enableTestCommands=1` (failpoint). O banco de prova
é removido ao final.

Uso:
    PYTHONPATH=tp3/src .venv/bin/python tp3/scripts/store_fault_probe.py
"""

from __future__ import annotations

import argparse
import json
import threading
from pathlib import Path
from typing import Any, Optional

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from store.mongo_store import MongoStore

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_URI = "mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0"


def direct_client(host: str) -> MongoClient:
    return MongoClient(
        f"mongodb://{host}/?directConnection=true",
        serverSelectionTimeoutMS=3000,
        connectTimeoutMS=2000,
        socketTimeoutMS=5000,
    )


def sequential(store: MongoStore) -> dict:
    first = store.apply("probe-dup-0001", "probe", 1)
    second = store.apply("probe-dup-0001", "probe", 1)
    state = store.get_state()
    return {
        "statuses": [first.status, second.status],
        "duplicate_flags": [first.duplicate, second.duplicate],
        "counter": state.counter,
        "history_count": state.history_count,
        "ok": (
            first.status == "APPLIED"
            and second.status == "DUPLICATE"
            and state.counter == 1
            and state.history_count == 1
        ),
    }


def concurrent(store: MongoStore, workers: int = 8) -> dict:
    barrier = threading.Barrier(workers)
    statuses: list[str] = []
    errors: list[str] = []
    lock = threading.Lock()

    def worker() -> None:
        try:
            barrier.wait(timeout=10)
            result = store.apply("probe-dup-0002", "probe", 1, deadline_s=15)
            with lock:
                statuses.append(result.status)
        except Exception as exc:  # noqa: BLE001 - registrar e falhar o probe
            with lock:
                errors.append(f"{type(exc).__name__}: {exc}")

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    state = store.get_state()
    applied = statuses.count("APPLIED")
    duplicates = statuses.count("DUPLICATE")
    return {
        "workers": workers,
        "applied": applied,
        "duplicates": duplicates,
        "other": [status for status in statuses if status not in ("APPLIED", "DUPLICATE")],
        "errors": errors,
        "counter": state.counter,
        "history_count": state.history_count,
        "ok": applied == 1 and duplicates == workers - 1 and not errors
        and state.counter == 1 and state.history_count == 1,
    }


def unknown_then_retry(store: MongoStore) -> dict:
    primary = store.primary_info(max_age_s=0).get("primary")
    if not primary:
        raise RuntimeError("sem primário para armar o failpoint")
    admin = direct_client(primary)
    command = {
        "configureFailPoint": "failCommand",
        "mode": "alwaysOn",
        "data": {
            "failCommands": ["findAndModify"],
            "errorCode": 91,
            "errorCodeName": "ShutdownInProgress",
        },
    }
    try:
        admin.admin.command(command)
        first = store.apply("probe-unknown-0001", "probe", 1, deadline_s=1.5)
    finally:
        try:
            admin.admin.command({"configureFailPoint": "failCommand", "mode": "off"})
        finally:
            admin.close()

    after_unknown = store.get_state()
    retry = store.apply("probe-unknown-0001", "probe", 1)
    final = store.get_state()
    return {
        "primary": primary,
        "first_status": first.status,
        "first_error": first.error,
        "state_after_unknown": {
            "counter": after_unknown.counter,
            "history_count": after_unknown.history_count,
        },
        "retry_status": retry.status,
        "counter": final.counter,
        "history_count": final.history_count,
        "ok": (
            first.status == "UNKNOWN"
            and after_unknown.counter == 0
            and retry.status == "APPLIED"
            and final.counter == 1
            and final.history_count == 1
        ),
    }


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Prova de dedup/UNKNOWN do Store")
    parser.add_argument("--uri", default=DEFAULT_URI)
    parser.add_argument("--db", default="tp3_probe")
    parser.add_argument("--out", default=str(ROOT / "tp3" / "output" / "store_fault_probe.json"))
    args = parser.parse_args(argv)

    store = MongoStore(
        args.uri,
        db_name=args.db,
        write_concern="majority",
        journal=True,
        read_concern="majority",
        wtimeout_ms=5000,
        retry_deadline_s=3.0,
        retry_backoff_s=0.1,
    )
    report: dict[str, Any] = {"uri": args.uri, "db": args.db}
    try:
        store.client.drop_database(args.db)
        store.ensure_schema()
        report["sequential"] = sequential(store)

        store.reset()
        report["concurrent"] = concurrent(store)

        store.reset()
        report["unknown_then_retry"] = unknown_then_retry(store)

        report["ok"] = all(
            report[key]["ok"]
            for key in ("sequential", "concurrent", "unknown_then_retry")
        )
    finally:
        try:
            store.client.drop_database(args.db)
        except PyMongoError:
            pass
        store.close()

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
