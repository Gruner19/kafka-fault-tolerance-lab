"""Cliente do Cluster Store: MongoDB replica set com escrita idempotente.

O Store é a fonte de verdade de R. A aplicação não escolhe o primário: o driver
descobre a topologia a partir das seeds e envia escritas ao primário atual. A
deduplicação acontece no próprio caminho de atualização, com um filtro atômico
por `request_id` no documento R.
"""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Optional

from pymongo import MongoClient, ReadPreference, ReturnDocument
from pymongo.errors import PyMongoError
from pymongo.read_concern import ReadConcern
from pymongo.uri_parser import parse_uri
from pymongo.write_concern import WriteConcern

from store.models import LookupResult, StoreResult, StoreState

RESOURCE_ID = "R"

_MEMBER_STATES = {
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


def utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class MongoStore:
    def __init__(
        self,
        uri: str,
        db_name: str = "tp3",
        collection_name: str = "resource",
        write_concern: str = "majority",
        journal: bool = True,
        read_concern: str = "majority",
        wtimeout_ms: int = 5000,
        server_selection_timeout_ms: int = 5000,
        heartbeat_ms: int = 500,
        retry_deadline_s: float = 30.0,
        retry_backoff_s: float = 0.25,
    ) -> None:
        self.uri = uri
        self.db_name = db_name
        self.collection_name = collection_name
        self.write_concern_name = write_concern
        self.journal = bool(journal)
        self.read_concern_name = read_concern
        self.wtimeout_ms = int(wtimeout_ms)
        self.retry_deadline_s = float(retry_deadline_s)
        self.retry_backoff_s = float(retry_backoff_s)
        self._wc = WriteConcern(
            w=write_concern if write_concern == "majority" else 1,
            j=self.journal,
            wtimeout=self.wtimeout_ms,
        )
        self.client = MongoClient(
            uri,
            retryWrites=False,
            retryReads=True,
            serverSelectionTimeoutMS=int(server_selection_timeout_ms),
            heartbeatFrequencyMS=int(heartbeat_ms),
            connectTimeoutMS=2000,
            socketTimeoutMS=10000,
            maxPoolSize=20,
            readPreference="primary",
            appname="tp3-store",
        )
        self.db = self.client[db_name]
        self.collection = self.db[collection_name]
        self._last_primary_info: dict = {}
        self._last_primary_info_at = 0.0

    # -- opções -----------------------------------------------------------
    def _write_coll(self):
        return self.collection.with_options(write_concern=self._wc)

    def _majority_coll(self):
        return self.collection.with_options(
            read_concern=ReadConcern("majority"),
            read_preference=ReadPreference.PRIMARY,
        )

    def _local_coll(self):
        return self.collection.with_options(
            read_concern=ReadConcern("local"),
            read_preference=ReadPreference.SECONDARY_PREFERRED,
        )

    # -- inicialização ----------------------------------------------------
    def ping(self) -> dict:
        return self.client.admin.command("ping")

    def ensure_schema(self) -> None:
        now = utc_iso()
        self._write_coll().update_one(
            {"_id": RESOURCE_ID},
            {
                "$setOnInsert": {
                    "_id": RESOURCE_ID,
                    "counter": 0,
                    "version": 0,
                    "created_at": now,
                    "updated_at": now,
                    "history": [],
                },
            },
            upsert=True,
        )

    def reset(self) -> None:
        """Remove R e recria no estado inicial. Usado entre repetições."""
        try:
            self.collection.drop()
        except PyMongoError:
            # Se não houver primário, o harness deve falhar no preflight; aqui
            # deixamos o erro subir para não mascarar indisponibilidade.
            raise
        self.ensure_schema()

    def close(self) -> None:
        self.client.close()

    # -- topologia --------------------------------------------------------
    def primary_info(self, max_age_s: float = 0.5) -> dict:
        now = time.monotonic()
        if self._last_primary_info and now - self._last_primary_info_at <= max_age_s:
            return dict(self._last_primary_info)
        info: dict[str, Any] = {
            "primary": None,
            "is_writable_primary": False,
            "set_name": None,
            "election_id": None,
            "max_election_id": None,
            "term": None,
            "error": None,
        }
        try:
            hello = self.client.admin.command("hello")
            info.update({
                "primary": hello.get("primary"),
                "is_writable_primary": bool(hello.get("isWritablePrimary")),
                "set_name": hello.get("setName"),
                "election_id": str(hello["electionId"]) if hello.get("electionId") else None,
                "max_election_id": str(hello["maxElectionId"]) if hello.get("maxElectionId") else None,
            })
            try:
                status = self.client.admin.command("replSetGetStatus")
                info["term"] = status.get("term")
                info["members"] = [
                    {
                        "name": member.get("name"),
                        "state": member.get("state"),
                        "state_str": member.get("stateStr"),
                        "health": member.get("health"),
                        "self": member.get("self", False),
                    }
                    for member in status.get("members", [])
                ]
            except PyMongoError as exc:  # pragma: no cover - evidência parcial
                info["term_error"] = str(exc)
        except PyMongoError as exc:
            info["error"] = str(exc)
        self._last_primary_info = info
        self._last_primary_info_at = now
        return dict(info)

    def topology(self) -> dict:
        description = self.client.topology_description
        servers = []
        for address, server in description.server_descriptions().items():
            servers.append({
                "address": address,
                "type": server.server_type_name,
                "description": str(server),
            })
        return {
            "topology_type": str(description.topology_type_name),
            "set_name": description.replica_set_name,
            "servers": sorted(servers, key=lambda item: str(item["address"])),
            "primary_info": self.primary_info(max_age_s=0),
        }

    def member_hosts(self) -> list[str]:
        parsed = parse_uri(self.uri)
        return [f"{host}:{port}" for host, port in parsed.get("nodelist", [])]

    # -- caminho de atualização ------------------------------------------
    def apply(
        self,
        request_id: str,
        client_id: str,
        sequence: int,
        context: Optional[dict] = None,
        deadline_s: Optional[float] = None,
    ) -> StoreResult:
        deadline = time.monotonic() + (deadline_s or self.retry_deadline_s)
        started = time.monotonic()
        attempts = 0
        last_error: Optional[str] = None
        last_lookup: Optional[LookupResult] = None
        context = context or {}

        while True:
            attempts += 1
            entry = {
                "request_id": request_id,
                "client_id": client_id,
                "sequence": int(sequence),
                "sync_node": context.get("sync_node"),
                "sync_offset": context.get("sync_offset"),
                "attempt": attempts,
                "applied_at": utc_iso(),
            }
            try:
                doc = self._write_coll().find_one_and_update(
                    {"_id": RESOURCE_ID, "history.request_id": {"$ne": request_id}},
                    {
                        "$inc": {"counter": 1, "version": 1},
                        "$push": {"history": entry},
                        "$set": {"updated_at": utc_iso()},
                    },
                    return_document=ReturnDocument.AFTER,
                )
            except PyMongoError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                # Um erro de escrita não prova rejeição: consultar por request_id.
                last_lookup = self.lookup(request_id)
                if last_lookup.status == "FOUND":
                    info = self.primary_info(max_age_s=0)
                    return self._result_from_lookup(
                        last_lookup, attempts, started, info, resolved_by="lookup_after_write_error",
                    )
                if time.monotonic() >= deadline:
                    break
                time.sleep(self.retry_backoff_s)
                continue

            if doc is not None:
                info = self.primary_info(max_age_s=0)
                return StoreResult(
                    status="APPLIED",
                    request_id=request_id,
                    counter=doc.get("counter"),
                    version=doc.get("version"),
                    history_count=len(doc.get("history", [])),
                    primary=info.get("primary"),
                    term=info.get("term"),
                    election_id=info.get("election_id"),
                    write_concern=self.write_concern_name,
                    journal=self.journal,
                    read_concern=self.read_concern_name,
                    attempts=attempts,
                    latency_ms=(time.monotonic() - started) * 1000.0,
                    duplicate=False,
                    entry=entry,
                )

            # O filtro não casou: ou o request_id já está no histórico, ou R não
            # existe. Consultar com majority resolve o primeiro caso.
            last_lookup = self.lookup(request_id)
            if last_lookup.status == "FOUND":
                info = self.primary_info(max_age_s=0)
                return self._result_from_lookup(
                    last_lookup, attempts, started, info, resolved_by="lookup_duplicate",
                )
            if last_lookup.status == "UNKNOWN":
                last_error = last_lookup.error or "lookup unknown"
            if time.monotonic() >= deadline:
                break
            try:
                self.ensure_schema()
            except PyMongoError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
            time.sleep(self.retry_backoff_s)

        info = self.primary_info(max_age_s=0)
        return StoreResult(
            status="UNKNOWN",
            request_id=request_id,
            primary=info.get("primary"),
            term=info.get("term"),
            election_id=info.get("election_id"),
            write_concern=self.write_concern_name,
            journal=self.journal,
            read_concern=self.read_concern_name,
            attempts=attempts,
            latency_ms=(time.monotonic() - started) * 1000.0,
            duplicate=False,
            error=last_error or (last_lookup.error if last_lookup else "sem confirmação"),
        )

    def _result_from_lookup(
        self,
        lookup: LookupResult,
        attempts: int,
        started: float,
        info: dict,
        resolved_by: str,
    ) -> StoreResult:
        return StoreResult(
            status="DUPLICATE",
            request_id=lookup.request_id,
            counter=lookup.counter,
            version=lookup.version,
            history_count=lookup.history_count if lookup.history_count is not None else lookup.counter,
            primary=info.get("primary"),
            term=info.get("term"),
            election_id=info.get("election_id"),
            write_concern=self.write_concern_name,
            journal=self.journal,
            read_concern=self.read_concern_name,
            attempts=attempts,
            latency_ms=(time.monotonic() - started) * 1000.0,
            duplicate=True,
            resolved_by=resolved_by,
            entry=lookup.entry,
        )

    def lookup(self, request_id: str) -> LookupResult:
        started = time.monotonic()
        try:
            doc = self._majority_coll().find_one(
                {"_id": RESOURCE_ID, "history.request_id": request_id},
                {"counter": 1, "version": 1, "history.$": 1},
            )
        except PyMongoError as exc:
            return LookupResult(
                status="UNKNOWN",
                request_id=request_id,
                latency_ms=(time.monotonic() - started) * 1000.0,
                error=f"{type(exc).__name__}: {exc}",
            )
        if not doc:
            return LookupResult(
                status="NOT_FOUND",
                request_id=request_id,
                latency_ms=(time.monotonic() - started) * 1000.0,
            )
        history = doc.get("history") or []
        entry = history[0] if history else None
        return LookupResult(
            status="FOUND",
            request_id=request_id,
            counter=doc.get("counter"),
            version=doc.get("version"),
            history_count=None,
            entry=entry,
            latency_ms=(time.monotonic() - started) * 1000.0,
        )

    # -- leitura / evidência ---------------------------------------------
    def get_state(self, include_history: bool = True) -> StoreState:
        info = self.primary_info(max_age_s=0)
        projection = None if include_history else {"history": 0}
        try:
            doc = self._majority_coll().find_one({"_id": RESOURCE_ID}, projection)
        except PyMongoError as exc:
            return StoreState(
                exists=False,
                primary=info.get("primary"),
                term=info.get("term"),
                read_concern="majority",
                error=f"{type(exc).__name__}: {exc}",
            )
        if not doc:
            return StoreState(
                exists=False,
                primary=info.get("primary"),
                term=info.get("term"),
                read_concern="majority",
            )
        history = doc.get("history")
        return StoreState(
            exists=True,
            counter=doc.get("counter"),
            version=doc.get("version"),
            history_count=len(history) if history is not None else doc.get("counter"),
            history=history if include_history and history is not None else [],
            primary=info.get("primary"),
            term=info.get("term"),
            read_concern="majority",
        )

    def snapshot_member(self, host: str) -> dict:
        uri = f"mongodb://{host}/?directConnection=true"
        client = MongoClient(
            uri,
            retryWrites=False,
            serverSelectionTimeoutMS=2500,
            connectTimeoutMS=1500,
            socketTimeoutMS=4000,
            readPreference="secondaryPreferred",
            appname="tp3-snapshot",
        )
        result: dict[str, Any] = {
            "host": host,
            "captured_at": utc_iso(),
            "hello": None,
            "rs_status": None,
            "resource": None,
            "oplog_tail": None,
            "error": None,
        }
        try:
            hello = client.admin.command("hello")
            result["hello"] = {
                "isWritablePrimary": hello.get("isWritablePrimary"),
                "secondary": hello.get("secondary"),
                "setName": hello.get("setName"),
                "primary": hello.get("primary"),
                "electionId": str(hello["electionId"]) if hello.get("electionId") else None,
                "maxElectionId": str(hello["maxElectionId"]) if hello.get("maxElectionId") else None,
                "setVersion": hello.get("setVersion"),
                "maxSetVersion": hello.get("maxSetVersion"),
            }
            try:
                status = client.admin.command("replSetGetStatus")
                result["rs_status"] = {
                    "set": status.get("set"),
                    "term": status.get("term"),
                    "myState": status.get("myState"),
                    "members": [
                        {
                            "name": member.get("name"),
                            "state": member.get("state"),
                            "stateStr": member.get("stateStr"),
                            "health": member.get("health"),
                            "self": member.get("self", False),
                        }
                        for member in status.get("members", [])
                    ],
                }
            except PyMongoError as exc:
                result["rs_status_error"] = str(exc)
            coll = client[self.db_name][self.collection_name].with_options(
                read_concern=ReadConcern("local"),
                read_preference=ReadPreference.SECONDARY_PREFERRED,
            )
            doc = coll.find_one({"_id": RESOURCE_ID})
            if doc is None:
                result["resource"] = None
            else:
                history = doc.get("history") or []
                result["resource"] = {
                    "counter": doc.get("counter"),
                    "version": doc.get("version"),
                    "history_count": len(history),
                    "request_ids": [entry.get("request_id") for entry in history],
                    "updated_at": doc.get("updated_at"),
                }
            try:
                tail = client["local"]["oplog.rs"].find_one(sort=[("$natural", -1)])
                if tail:
                    result["oplog_tail"] = {
                        "ts": str(tail.get("ts")),
                        "op": tail.get("op"),
                        "ns": tail.get("ns"),
                        "o": tail.get("o"),
                    }
            except PyMongoError as exc:
                result["oplog_error"] = str(exc)
        except PyMongoError as exc:
            result["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            client.close()
        return result

    def snapshot_all(self) -> dict:
        members = [self.snapshot_member(host) for host in self.member_hosts()]
        primaries = [
            member["host"]
            for member in members
            if (member.get("hello") or {}).get("isWritablePrimary")
        ]
        states = []
        for member in members:
            status = member.get("rs_status") or {}
            states.append({
                "host": member["host"],
                "myState": status.get("myState"),
                "stateStr": next(
                    (
                        item.get("stateStr")
                        for item in status.get("members", [])
                        if item.get("self")
                    ),
                    None,
                ),
                "counter": (member.get("resource") or {}).get("counter"),
                "version": (member.get("resource") or {}).get("version"),
                "history_count": (member.get("resource") or {}).get("history_count"),
                "error": member.get("error"),
            })
        return {
            "captured_at": utc_iso(),
            "members": members,
            "primaries": primaries,
            "states": states,
            "primary_info": self.primary_info(max_age_s=0),
        }

    # -- esperas ----------------------------------------------------------
    def wait_primary(self, timeout: float = 30.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            info = self.primary_info(max_age_s=0)
            if info.get("is_writable_primary"):
                return True
            time.sleep(0.1)
        return False

    def wait_member_state(self, host: str, wanted: str, timeout: float = 30.0) -> bool:
        deadline = time.monotonic() + timeout
        uri = f"mongodb://{host}/?directConnection=true"
        client = MongoClient(uri, serverSelectionTimeoutMS=1500, connectTimeoutMS=1000)
        try:
            while time.monotonic() < deadline:
                try:
                    hello = client.admin.command("hello")
                    state = "PRIMARY" if hello.get("isWritablePrimary") else (
                        "SECONDARY" if hello.get("secondary") else "OTHER"
                    )
                    if state == wanted:
                        return True
                except PyMongoError:
                    pass
                time.sleep(0.15)
            return False
        finally:
            client.close()

    def wait_converged(
        self,
        timeout: float = 30.0,
        expected_counter: Optional[int] = None,
        expected_ids: Optional[set[str]] = None,
    ) -> dict:
        deadline = time.monotonic() + timeout
        last: dict = {}
        while time.monotonic() < deadline:
            snapshot = self.snapshot_all()
            states = snapshot["states"]
            values = {
                (state.get("counter"), state.get("version"), state.get("history_count"))
                for state in states
                if state.get("error") is None
            }
            ids_ok = True
            if expected_ids is not None:
                ids_ok = all(
                    set((member.get("resource") or {}).get("request_ids") or []) == expected_ids
                    for member in snapshot["members"]
                    if member.get("error") is None
                )
            counter_ok = expected_counter is None or all(
                state.get("counter") == expected_counter
                for state in states
                if state.get("error") is None
            )
            last = {
                "converged": len(values) == 1 and len(states) >= 2 and ids_ok and counter_ok,
                "values": sorted(str(value) for value in values),
                "states": states,
                "expected_counter": expected_counter,
                "ids_ok": ids_ok,
            }
            if last["converged"]:
                last["captured_at"] = utc_iso()
                return last
            time.sleep(0.25)
        last["converged"] = False
        last["captured_at"] = utc_iso()
        return last

    # -- preflight --------------------------------------------------------
    def replica_set_info(self) -> dict:
        info: dict[str, Any] = {"ok": False, "error": None}
        try:
            status = self.client.admin.command("replSetGetStatus")
            config = self.client.admin.command("replSetGetConfig").get("config", {})
            members = status.get("members", [])
            info.update({
                "ok": len(members) >= 3 and any(
                    member.get("stateStr") == "PRIMARY" for member in members
                ),
                "set": status.get("set"),
                "term": status.get("term"),
                "members": [
                    {
                        "name": member.get("name"),
                        "state": member.get("state"),
                        "stateStr": member.get("stateStr"),
                        "health": member.get("health"),
                    }
                    for member in members
                ],
                "settings": config.get("settings", {}),
                "write_concern_majority_journal_default": (
                    config.get("settings", {}).get("writeConcernMajorityJournalDefault", True)
                ),
            })
        except PyMongoError as exc:
            info["error"] = f"{type(exc).__name__}: {exc}"
        return info

    def probe(self) -> dict:
        """Escrita/leitura majority em uma coleção separada, sem tocar em R."""
        coll = self.db["preflight"].with_options(write_concern=self._wc)
        started = time.monotonic()
        try:
            coll.update_one(
                {"_id": "probe"},
                {"$set": {"at": utc_iso(), "pid": str(id(self))}},
                upsert=True,
            )
            doc = coll.find_one({"_id": "probe"})
            coll.delete_one({"_id": "probe"})
            return {
                "ok": doc is not None,
                "latency_ms": (time.monotonic() - started) * 1000.0,
                "write_concern": self.write_concern_name,
                "journal": self.journal,
            }
        except PyMongoError as exc:
            return {
                "ok": False,
                "latency_ms": (time.monotonic() - started) * 1000.0,
                "error": f"{type(exc).__name__}: {exc}",
            }

    def secondary_rejects_write(self) -> dict:
        for host in self.member_hosts():
            uri = f"mongodb://{host}/?directConnection=true"
            client = MongoClient(uri, serverSelectionTimeoutMS=1500)
            try:
                hello = client.admin.command("hello")
                if hello.get("isWritablePrimary"):
                    continue
                try:
                    client[self.db_name][self.collection_name].with_options(
                        write_concern=WriteConcern(w=1, j=False, wtimeout=1000),
                    ).update_one({"_id": RESOURCE_ID}, {"$set": {"__probe": 1}})
                    return {"ok": False, "host": host, "error": "secundário aceitou escrita"}
                except PyMongoError as exc:
                    return {
                        "ok": True,
                        "host": host,
                        "error": f"{type(exc).__name__}: {exc}",
                    }
            finally:
                client.close()
        return {"ok": False, "error": "nenhum secundário encontrado"}
