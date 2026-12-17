#!/usr/bin/env python3
"""Inicializa o replica set rs0 e o documento R.

Local:
    python3 tp3/scripts/init_mongo.py

VMs (a partir de uma VM que enxerga as IPs privadas):
    python3 tp3/scripts/init_mongo.py \
      --member 10.0.1.11:27017 --member 10.0.1.12:27017 --member 10.0.1.13:27017
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from pymongo import MongoClient
from pymongo.errors import PyMongoError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from store.mongo_store import MongoStore  # noqa: E402


def direct(host: str) -> MongoClient:
    return MongoClient(
        f"mongodb://{host}/?directConnection=true",
        serverSelectionTimeoutMS=2000,
        connectTimeoutMS=1500,
    )


def wait_ping(hosts: list[str], timeout: float = 60.0) -> bool:
    deadline = time.monotonic() + timeout
    pending = set(hosts)
    while time.monotonic() < deadline and pending:
        for host in list(pending):
            client = direct(host)
            try:
                client.admin.command("ping")
                pending.remove(host)
                print(f"OK ping {host}")
            except PyMongoError as exc:
                print(f"aguardando {host}: {exc}")
            finally:
                client.close()
        if pending:
            time.sleep(1.0)
    return not pending


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inicializa o replica set do TP3")
    parser.add_argument("--member", action="append", default=None, help="host:porta de cada membro")
    parser.add_argument("--repl-set", default="rs0")
    parser.add_argument("--db", default="tp3")
    parser.add_argument("--collection", default="resource")
    parser.add_argument("--timeout", type=float, default=90.0)
    args = parser.parse_args(argv)

    hosts = args.member or ["127.0.0.1:27017", "127.0.0.1:27018", "127.0.0.1:27019"]
    if len(hosts) < 3:
        print("ERRO: informe pelo menos 3 membros", file=sys.stderr)
        return 2
    if not wait_ping(hosts, timeout=60.0):
        print("ERRO: nem todos os mongod responderam ao ping", file=sys.stderr)
        return 2

    seed = hosts[0]
    client = direct(seed)
    try:
        try:
            status = client.admin.command("replSetGetStatus")
            print(f"replica set já inicializado: {status.get('set')} term={status.get('term')}")
        except PyMongoError:
            config = {
                "_id": args.repl_set,
                "members": [
                    {"_id": index, "host": host, "priority": 1}
                    for index, host in enumerate(hosts)
                ],
                "settings": {
                    "electionTimeoutMillis": 5000,
                    "heartbeatIntervalMillis": 1000,
                    "writeConcernMajorityJournalDefault": True,
                },
            }
            print(f"iniciando {args.repl_set} com {hosts}")
            result = client.admin.command("replSetInitiate", config)
            print(f"replSetInitiate: {result}")
    finally:
        client.close()

    store = MongoStore(
        uri=f"mongodb://{','.join(hosts)}/?replicaSet={args.repl_set}",
        db_name=args.db,
        collection_name=args.collection,
    )
    try:
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline:
            if store.wait_primary(timeout=5.0):
                break
            time.sleep(1.0)
        else:
            print("ERRO: nenhum primário eleito", file=sys.stderr)
            return 1
        store.ensure_schema()
        info = store.replica_set_info()
        print(f"replica set: {info.get('set')} term={info.get('term')}")
        for member in info.get("members", []):
            print(f"  {member.get('name')}: {member.get('stateStr')} health={member.get('health')}")
        state = store.get_state()
        print(f"R: counter={state.counter} version={state.version} history={state.history_count}")
    finally:
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
