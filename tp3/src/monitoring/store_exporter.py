#!/usr/bin/env python3
"""Exporter Prometheus da aplicação TP3 (Cluster Store / documento R).

Expõe o estado lógico de R e a topologia do replica set em formato texto
Prometheus. É independente do `mongodb_exporter`: aquele lê métricas internas do
MongoDB; este lê o documento de recurso e responde à pergunta de negócio
("quantos pedidos foram aplicados? qual membro é primário? há lag?").

Uso:
    .venv/bin/python -m monitoring.store_exporter --port 9219
    .venv/bin/python -m monitoring.store_exporter --once

O endpoint `/metrics` é raspado pelo Prometheus. O exporter usa conexões
curtas para sobreviver a eleições e quedas de membros.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional

from pymongo import MongoClient
from pymongo.errors import PyMongoError
from pymongo.read_concern import ReadConcern
from pymongo.read_preferences import ReadPreference

DEFAULT_URI = "mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0"
RESOURCE_ID = "R"

STATE_NAMES = {
    0: "STARTUP",
    1: "PRIMARY",
    2: "SECONDARY",
    3: "RECOVERING",
    5: "STARTUP2",
    6: "UNKNOWN",
    7: "ARBITER",
    8: "DOWN",
    9: "ROLLBACK",
    10: "REMOVED",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _escape(value: Any) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


class StoreExporter:
    def __init__(
        self,
        uri: str,
        db_name: str,
        collection_name: str,
        timeout_ms: int = 1500,
    ) -> None:
        self.uri = uri
        self.db_name = db_name
        self.collection_name = collection_name
        self.timeout_ms = int(timeout_ms)
        self._lock = threading.Lock()
        self._cache: tuple[float, str] | None = None
        self._cache_ttl_s = 1.0
        self._last_primary: Optional[str] = None
        self._primary_changes = 0
        self._errors_total = 0
        self._last_success: Optional[float] = None
        self._last_scrape_s = 0.0
        self._seeds = self._parse_seeds(uri)

    @staticmethod
    def _parse_seeds(uri: str) -> list[str]:
        # Aceita mongodb://host1:port,host2:port/...?replicaSet=...
        body = uri.split("://", 1)[-1]
        host_part = body.split("/", 1)[0]
        seeds = []
        for item in host_part.split(","):
            item = item.strip()
            if not item:
                continue
            if "@" in item:
                item = item.rsplit("@", 1)[-1]
            if ":" not in item:
                item = f"{item}:27017"
            seeds.append(item)
        return seeds

    def _client(self, direct: Optional[str] = None) -> MongoClient:
        if direct:
            uri = f"mongodb://{direct}/?directConnection=true"
        else:
            uri = self.uri
        return MongoClient(
            uri,
            serverSelectionTimeoutMS=self.timeout_ms,
            connectTimeoutMS=self.timeout_ms,
            socketTimeoutMS=self.timeout_ms * 2,
            retryWrites=False,
            retryReads=True,
            appname="tp3-store-exporter",
        )

    def _read_topology(self) -> dict:
        """Lê hello/replSetGetStatus do primário ou, na falta dele, dos seeds."""
        topology: dict[str, Any] = {
            "ok": False,
            "primary": None,
            "term": None,
            "members": {},
            "error": None,
        }
        try:
            client = self._client()
            try:
                hello = client.admin.command("hello")
                topology["primary"] = hello.get("primary")
                try:
                    status = client.admin.command("replSetGetStatus")
                    topology["term"] = status.get("term")
                    for member in status.get("members", []):
                        name = member.get("name")
                        if not name:
                            continue
                        topology["members"][name] = {
                            "state": int(member.get("state", 6)),
                            "state_str": member.get("stateStr"),
                            "health": int(member.get("health", 0)),
                            "uptime": member.get("uptime"),
                            "optime_date": member.get("optimeDate"),
                            "self": bool(member.get("self", False)),
                        }
                    topology["ok"] = True
                except PyMongoError as exc:
                    topology["error"] = f"replSetGetStatus: {type(exc).__name__}: {exc}"
            finally:
                client.close()
        except PyMongoError as exc:
            topology["error"] = f"{type(exc).__name__}: {exc}"

        if topology["members"]:
            return topology

        # Sem primário: consultar cada membro diretamente para não perder a
        # evidência de estado durante a janela de indisponibilidade.
        for seed in self._seeds:
            member: dict[str, Any] = {
                "state": 8,
                "state_str": "DOWN",
                "health": 0,
                "uptime": None,
                "optime_date": None,
                "self": False,
            }
            try:
                client = self._client(seed)
                try:
                    hello = client.admin.command("hello")
                    if hello.get("isWritablePrimary"):
                        member.update(state=1, state_str="PRIMARY", health=1)
                    elif hello.get("secondary"):
                        member.update(state=2, state_str="SECONDARY", health=1)
                    else:
                        member.update(state=6, state_str="UNKNOWN", health=1)
                    try:
                        status = client.admin.command("replSetGetStatus")
                        for item in status.get("members", []):
                            if item.get("self"):
                                member["uptime"] = item.get("uptime")
                                member["optime_date"] = item.get("optimeDate")
                                member["state"] = int(item.get("state", member["state"]))
                                member["state_str"] = item.get("stateStr", member["state_str"])
                                break
                    except PyMongoError:
                        pass
                finally:
                    client.close()
            except PyMongoError:
                pass
            topology["members"][seed] = member
        return topology

    def _read_resource(self) -> dict:
        result: dict[str, Any] = {
            "exists": False,
            "counter": None,
            "version": None,
            "history": None,
            "error": None,
        }
        try:
            client = self._client()
            try:
                coll = client[self.db_name][self.collection_name].with_options(
                    read_concern=ReadConcern("majority"),
                    read_preference=ReadPreference.PRIMARY,
                )
                doc = coll.find_one({"_id": RESOURCE_ID}, {"counter": 1, "version": 1, "history": 1})
                if doc:
                    result.update(
                        exists=True,
                        counter=doc.get("counter"),
                        version=doc.get("version"),
                        history=len(doc.get("history") or []),
                    )
            finally:
                client.close()
        except PyMongoError as exc:
            result["error"] = f"{type(exc).__name__}: {exc}"
        return result

    def collect(self) -> str:
        now = time.monotonic()
        with self._lock:
            if self._cache is not None and now - self._cache[0] < self._cache_ttl_s:
                return self._cache[1]
        started = time.monotonic()
        topology = self._read_topology()
        resource = self._read_resource()
        elapsed = time.monotonic() - started

        primary = topology.get("primary")
        if primary:
            if self._last_primary is not None and primary != self._last_primary:
                self._primary_changes += 1
            self._last_primary = primary
        up = bool(topology.get("ok")) and resource.get("error") is None and resource.get("exists")
        if up:
            self._last_success = time.time()
        else:
            self._errors_total += 1
        self._last_scrape_s = elapsed

        lines: list[str] = []
        lines.append("# HELP tp3_store_up 1 se o documento R foi lido do primário.")
        lines.append("# TYPE tp3_store_up gauge")
        lines.append(f"tp3_store_up {1 if up else 0}")
        lines.append("# HELP tp3_store_counter Contador de pedidos aplicados em R.")
        lines.append("# TYPE tp3_store_counter gauge")
        lines.append(f"tp3_store_counter {resource.get('counter') if resource.get('counter') is not None else 'NaN'}")
        lines.append("# HELP tp3_store_version Versão do documento R.")
        lines.append("# TYPE tp3_store_version gauge")
        lines.append(f"tp3_store_version {resource.get('version') if resource.get('version') is not None else 'NaN'}")
        lines.append("# HELP tp3_store_history Tamanho do histórico de R.")
        lines.append("# TYPE tp3_store_history gauge")
        lines.append(f"tp3_store_history {resource.get('history') if resource.get('history') is not None else 'NaN'}")
        lines.append("# HELP tp3_store_primary_writable 1 se há primário gravável.")
        lines.append("# TYPE tp3_store_primary_writable gauge")
        lines.append(f"tp3_store_primary_writable {1 if primary else 0}")
        lines.append("# HELP tp3_store_repl_term Termo de replicação observado.")
        lines.append("# TYPE tp3_store_repl_term gauge")
        lines.append(f"tp3_store_repl_term {topology.get('term') if topology.get('term') is not None else 'NaN'}")
        lines.append("# HELP tp3_store_primary_changes_total Trocas de primário observadas pelo exporter.")
        lines.append("# TYPE tp3_store_primary_changes_total counter")
        lines.append(f"tp3_store_primary_changes_total {self._primary_changes}")
        lines.append("# HELP tp3_store_scrape_duration_seconds Duração da coleta do exporter.")
        lines.append("# TYPE tp3_store_scrape_duration_seconds gauge")
        lines.append(f"tp3_store_scrape_duration_seconds {elapsed:.6f}")
        lines.append("# HELP tp3_store_last_success_timestamp_seconds Último scrape com R legível.")
        lines.append("# TYPE tp3_store_last_success_timestamp_seconds gauge")
        lines.append(
            f"tp3_store_last_success_timestamp_seconds "
            f"{self._last_success if self._last_success is not None else 0}"
        )
        lines.append("# HELP tp3_store_errors_total Coletas sem R legível.")
        lines.append("# TYPE tp3_store_errors_total counter")
        lines.append(f"tp3_store_errors_total {self._errors_total}")

        lines.append("# HELP tp3_store_member_state Estado do membro (código replSetGetStatus).")
        lines.append("# TYPE tp3_store_member_state gauge")
        lines.append("# HELP tp3_store_member_health Saúde do membro (0/1).")
        lines.append("# TYPE tp3_store_member_health gauge")
        lines.append("# HELP tp3_store_member_is_primary 1 se o membro é primário.")
        lines.append("# TYPE tp3_store_member_is_primary gauge")
        lines.append("# HELP tp3_store_member_lag_seconds Lag do membro em relação ao primário.")
        lines.append("# TYPE tp3_store_member_lag_seconds gauge")
        primary_optime = None
        if primary and primary in topology.get("members", {}):
            primary_optime = topology["members"][primary].get("optime_date")
        for member_name, member in sorted(topology.get("members", {}).items()):
            labels = f'member="{_escape(member_name)}"'
            state = int(member.get("state", 6))
            health = int(member.get("health", 0))
            is_primary = 1 if state == 1 else 0
            lag = "NaN"
            optime = member.get("optime_date")
            if primary_optime is not None and optime is not None:
                try:
                    lag = max(0.0, (primary_optime - optime).total_seconds())
                except TypeError:
                    lag = "NaN"
            lines.append(f"tp3_store_member_state{{{labels}}} {state}")
            lines.append(f"tp3_store_member_health{{{labels}}} {health}")
            lines.append(f"tp3_store_member_is_primary{{{labels}}} {is_primary}")
            lines.append(f"tp3_store_member_lag_seconds{{{labels}}} {lag}")

        text = "\n".join(lines) + "\n"
        with self._lock:
            self._cache = (time.monotonic(), text)
        return text


class MetricsHandler(BaseHTTPRequestHandler):
    exporter: StoreExporter

    def do_GET(self) -> None:  # noqa: N802 - API http.server
        if self.path.split("?", 1)[0] not in ("/metrics", "/"):
            self.send_response(404)
            self.end_headers()
            self.wfile.write(b"not found\n")
            return
        try:
            body = self.exporter.collect().encode("utf-8")
        except Exception as exc:  # noqa: BLE001 - exporter nunca deve derrubar o servidor
            body = f"# exporter error: {type(exc).__name__}: {exc}\n".encode("utf-8")
            self.send_response(500)
        else:
            self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args: Any) -> None:
        if os.environ.get("TP3_EXPORTER_VERBOSE", "0") == "1":
            sys.stderr.write(f"{utc_now()} {fmt % args}\n")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Exporter Prometheus do TP3")
    parser.add_argument("--uri", default=os.environ.get("TP3_STORE_URI", DEFAULT_URI))
    parser.add_argument("--db", default=os.environ.get("TP3_STORE_DB", "tp3"))
    parser.add_argument("--collection", default=os.environ.get("TP3_STORE_COLLECTION", "resource"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("TP3_EXPORTER_PORT", "9219")))
    parser.add_argument("--timeout-ms", type=int, default=1500)
    parser.add_argument("--once", action="store_true", help="imprime uma coleta e encerra")
    return parser


def main(argv: Optional[list] = None) -> int:
    args = build_parser().parse_args(argv)
    exporter = StoreExporter(args.uri, args.db, args.collection, args.timeout_ms)
    if args.once:
        print(exporter.collect(), end="")
        return 0
    MetricsHandler.exporter = exporter
    server = ThreadingHTTPServer(("0.0.0.0", args.port), MetricsHandler)
    print(f"tp3 store exporter em :{args.port} (uri={args.uri})", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
