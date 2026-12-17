#!/usr/bin/env python3
"""Harness do TP3: Cluster Sync (Kafka) + Cluster Store (MongoDB replica set).

Fluxo por execução:
  1. preflight do Store e do tópico Kafka;
  2. reset do documento R;
  3. sobe observador e 5 nós Sync;
  4. libera 5 clientes com barreira;
  5. injeta a falha F2 configurada (thread separada);
  6. espera a carga, a recuperação e a convergência;
  7. grava logs, snapshots, `meta.json`, `verification.json` e `summary.json`.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import socket
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

SRC = Path(__file__).resolve().parents[1]
TP3_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SRC))

import confluent_kafka  # noqa: E402
import pymongo  # noqa: E402

from common.config import ScenarioConfig, derive_seed, rng_for  # noqa: E402
from common.net import ReadyCollector, StartBarrierServer  # noqa: E402
from harness.admin import (  # noqa: E402
    create_topic,
    delete_topic,
    make_admin,
    verify_topic,
)
from harness.failure_controller import FailureController  # noqa: E402
from harness.runtime import (  # noqa: E402
    dump_topic,
    free_port,
    read_jsonl,
    start_process,
    stop_process,
    wait_nodes_consumed,
    wait_port_ready,
)
from harness.verify_run import verify_run  # noqa: E402
from store.mongo_store import MongoStore  # noqa: E402


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def git_commit() -> Optional[str]:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=str(TP3_ROOT.parent),
            capture_output=True,
            text=True,
            timeout=5,
        )
        return result.stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        return None


def versions() -> dict:
    return {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "confluent_kafka": str(confluent_kafka.version()),
        "librdkafka": str(confluent_kafka.libversion()),
        "pymongo": pymongo.version,
    }


def make_store(config: ScenarioConfig) -> MongoStore:
    return MongoStore(
        uri=config.store_uri,
        db_name=config.store_db,
        collection_name=config.store_collection,
        write_concern=config.store_write_concern,
        journal=config.store_journal,
        read_concern=config.store_read_concern,
        wtimeout_ms=config.store_wtimeout_ms,
        server_selection_timeout_ms=config.store_server_selection_timeout_ms,
        heartbeat_ms=config.store_heartbeat_ms,
        retry_deadline_s=config.store_retry_deadline_s,
        retry_backoff_s=config.store_retry_backoff_s,
    )


def build_clients(config: ScenarioConfig, seed: int) -> list[dict]:
    overrides = {str(item.get("client_id")): item for item in config.clients}
    clients = []
    for index in range(1, config.num_clients + 1):
        client_id = f"c{index}"
        override = overrides.get(client_id, {})
        rng = rng_for(seed, client_id)
        requests = int(override.get("requests", rng.randint(*config.requests_per_client)))
        think = override.get("think_time", config.think_time)
        node_index = int(override.get("node_index", (index - 1) % config.num_nodes + 1))
        clients.append({
            "client_id": client_id,
            "requests": requests,
            "think_time": (float(think[0]), float(think[1])),
            "node_index": node_index,
        })
    return clients


def _docker_start_all() -> None:
    if os.environ.get("TP3_MANAGE_MONGO", "1") != "1":
        return
    for index in range(1, 4):
        name = os.environ.get(f"TP3_CONTAINER_{index}", f"tp3-mongo{index}")
        subprocess.run(
            ["docker", "start", name],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )


def ensure_store(config: ScenarioConfig, store: MongoStore, timeout: float = 60.0) -> dict:
    _docker_start_all()
    if not store.wait_primary(timeout=20.0):
        raise RuntimeError(
            "MongoDB sem primário. Suba e inicialize o replica set com "
            "tp3/scripts/up_mongo.sh e tp3/scripts/init_mongo.py"
        )
    deadline = time.monotonic() + timeout
    last: dict = {}
    while time.monotonic() < deadline:
        info = store.replica_set_info()
        last = info
        members = info.get("members", [])
        if info.get("ok") and len(members) >= 3 and all(
            member.get("health") == 1 for member in members
        ):
            return info
        time.sleep(0.25)
    raise RuntimeError(f"replica set não ficou saudável: {last}")


def clear_failpoints(store: MongoStore) -> list[dict]:
    """Remove failpoints de laboratório que possam ter sobrado de um run."""
    results = []
    for host in store.member_hosts():
        client = pymongo.MongoClient(
            f"mongodb://{host}/?directConnection=true",
            serverSelectionTimeoutMS=1500,
            connectTimeoutMS=1000,
            socketTimeoutMS=3000,
        )
        try:
            for name in ("failCommand", "stopReplProducer"):
                try:
                    client.admin.command({"configureFailPoint": name, "mode": "off"})
                    results.append({"host": host, "name": name, "ok": True})
                except pymongo.errors.PyMongoError as exc:
                    results.append({"host": host, "name": name, "ok": False, "error": str(exc)})
        finally:
            client.close()
    return results


def preflight(config: ScenarioConfig, out_dir: Path) -> dict:
    checks: list[dict] = []

    def add(name: str, ok: bool, detail: Any) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    admin = make_admin(config.bootstrap)
    try:
        metadata = admin.list_topics(timeout=10.0)
        brokers = [
            {"id": broker_id, "host": broker.host, "port": broker.port}
            for broker_id, broker in sorted(metadata.brokers.items())
        ]
        add("brokers", len(brokers) > 0, brokers)
    except Exception as exc:  # noqa: BLE001
        add("brokers", False, str(exc))

    probe = f"tp3-preflight-{uuid.uuid4().hex[:8]}"
    try:
        created = create_topic(
            admin, probe,
            partitions=1,
            replication_factor=config.replication_factor,
            retention_ms=config.retention_ms,
            min_insync_replicas=config.min_insync_replicas,
        )
        info = verify_topic(admin, probe, 1)
        add("topic_single_partition", info["ok"], {
            "topic": probe,
            "partitions": len(info["partitions"]),
            "created": created.get("created"),
        })
        delete_topic(admin, probe)
        add("topic_delete", True, probe)
    except Exception as exc:  # noqa: BLE001
        add("topic_lifecycle", False, str(exc))

    store: Optional[MongoStore] = None
    try:
        store = make_store(config)
        store.wait_primary(timeout=10.0)
        rs = store.replica_set_info()
        add("replica_set", rs.get("ok", False), rs)
        add(
            "majority_journal_default",
            bool(rs.get("write_concern_majority_journal_default", False)),
            rs.get("settings", {}),
        )
        add("store_probe", store.probe().get("ok", False), store.probe())
        secondary_check = store.secondary_rejects_write()
        add("secondary_rejects_write", secondary_check.get("ok", False), secondary_check)
        add("topology", True, store.topology())
    except Exception as exc:  # noqa: BLE001
        add("store", False, str(exc))
    finally:
        if store is not None:
            store.close()

    add("python", sys.version_info >= (3, 10), versions())
    result = {"ok": all(check["ok"] for check in checks), "checks": checks}
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "preflight.json").write_text(
        json.dumps(result, indent=2, ensure_ascii=False, default=str), encoding="utf-8",
    )
    return result


def summarize(config: ScenarioConfig, out_dir: Path, meta: dict, verification: dict) -> dict:
    return {
        "scenario": config.name,
        "run_id": meta["run_id"],
        "repetition": meta["repetition"],
        "seed": meta["seed"],
        "requests_total": meta["requests_total"],
        "duration_s": meta.get("duration_s"),
        "load_duration_s": meta.get("load_duration_s"),
        "verification_ok": verification["ok"],
        "metrics": verification.get("metrics", {}),
        "classification": verification.get("classification", {}),
        "store": {
            "write_concern": config.store_write_concern,
            "journal": config.store_journal,
            "read_concern": config.store_read_concern,
            "uri": config.store_uri,
        },
        "failure": config.failure,
        "client_returncodes": meta.get("client_returncodes"),
        "failure_error": meta.get("failure_error"),
        "topic": meta.get("topic", {}).get("name"),
    }


def _wait_processes(processes: list[subprocess.Popen], timeout: float) -> list[int]:
    codes = []
    for process in processes:
        try:
            codes.append(process.wait(timeout=timeout))
        except subprocess.TimeoutExpired:
            codes.append(-999)
    return codes


def run_once(config: ScenarioConfig, args: argparse.Namespace, repetition: int) -> dict:
    run_seed = config.seed + repetition
    run_id = (
        f"{config.name}-{time.strftime('%Y%m%d-%H%M%S')}"
        f"-s{run_seed}-r{repetition + 1}-{uuid.uuid4().hex[:4]}"
    )
    topic = f"r-events-{run_id}"
    # Absoluto: os subprocessos rodam com cwd=tp3 e recebem este caminho.
    out_dir = (Path(args.out) / config.name / run_id).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    clients = build_clients(config, run_seed)
    requests_total = sum(client["requests"] for client in clients)

    meta: dict = {
        "name": config.name,
        "run_id": run_id,
        "repetition": repetition + 1,
        "seed": run_seed,
        "num_nodes": config.num_nodes,
        "num_clients": config.num_clients,
        "sync_enabled": config.sync_enabled,
        "capacity": config.capacity,
        "requests_total": requests_total,
        "clients": clients,
        "think_time": list(config.think_time),
        "bootstrap": config.bootstrap,
        "replication_factor": config.replication_factor,
        "min_insync_replicas": config.min_insync_replicas,
        "retention_ms": config.retention_ms,
        "store": {
            "uri": config.store_uri,
            "db": config.store_db,
            "collection": config.store_collection,
            "write_concern": config.store_write_concern,
            "journal": config.store_journal,
            "read_concern": config.store_read_concern,
            "wtimeout_ms": config.store_wtimeout_ms,
            "retry_deadline_s": config.store_retry_deadline_s,
        },
        "failure": config.failure,
        "allow_incomplete": config.allow_incomplete,
        "allow_confirmed_loss": config.allow_confirmed_loss,
        "expect_confirmed_loss": config.expect_confirmed_loss,
        "seeds": {
            "base": run_seed,
            "clients": {
                client["client_id"]: derive_seed(run_seed, client["client_id"])
                for client in clients
            },
            "nodes": {
                f"sync-{index}": derive_seed(run_seed, f"sync-{index}")
                for index in range(1, config.num_nodes + 1)
            },
        },
        "versions": versions(),
        "git_commit": git_commit(),
        "hostname": socket.gethostname(),
        "started_utc": utc_now(),
    }

    admin = make_admin(config.bootstrap)
    topic_created = create_topic(
        admin, topic,
        partitions=1,
        replication_factor=config.replication_factor,
        retention_ms=config.retention_ms,
        min_insync_replicas=config.min_insync_replicas,
    )
    topic_info = verify_topic(admin, topic, 1)
    if not topic_info["ok"]:
        raise RuntimeError(f"tópico {topic} não tem 1 partição: {topic_info}")
    meta["topic"] = {
        "name": topic,
        "partitions": len(topic_info["partitions"]),
        "replication_factor": config.replication_factor,
        "created": topic_created.get("created"),
        "configs": topic_info["configs"],
        "partition_detail": topic_info["partitions"],
    }

    store = make_store(config)
    ensure_store(config, store)
    meta["failpoint_cleanup"] = clear_failpoints(store)
    store.reset()
    meta["replica_set_initial"] = store.replica_set_info()
    meta["store_initial"] = store.get_state().to_dict()
    (out_dir / "store_initial.json").write_text(
        json.dumps(store.snapshot_all(), indent=2, ensure_ascii=False, default=str), encoding="utf-8",
    )

    observer_port = free_port()
    processes: list[subprocess.Popen] = []
    collector: Optional[ReadyCollector] = None
    barrier: Optional[StartBarrierServer] = None
    nodes: list[dict] = []
    failure: Optional[FailureController] = None
    client_processes: list[subprocess.Popen] = []

    try:
        processes.append(start_process("observer", [
            "-m", "observer.observer",
            "--port", str(observer_port),
            "--capacity", str(config.capacity),
            "--run-id", run_id,
            "--log-dir", str(out_dir),
        ], out_dir))
        if not wait_port_ready("127.0.0.1", observer_port, timeout=20.0):
            raise RuntimeError("observador não subiu")

        collector = ReadyCollector("127.0.0.1", 0, config.num_nodes)
        collector.serve_in_thread()

        for index in range(1, config.num_nodes + 1):
            port = free_port()
            nodes.append({"id": f"sync-{index}", "port": port})
            processes.append(start_process(f"node-{index}", [
                "-m", "sync_node.node",
                "--process-id", f"sync-{index}",
                "--port", str(port),
                "--bootstrap", config.bootstrap,
                "--topic", topic,
                "--run-id", run_id,
                "--log-dir", str(out_dir),
                "--control-port", str(collector.port),
                "--observer-port", str(observer_port),
                "--sync-enabled", "true" if config.sync_enabled else "false",
                "--capacity", str(config.capacity),
                "--seed", str(run_seed),
                "--store-uri", config.store_uri,
                "--store-db", config.store_db,
                "--store-collection", config.store_collection,
                "--store-write-concern", config.store_write_concern,
                "--store-journal", "true" if config.store_journal else "false",
                "--store-read-concern", config.store_read_concern,
                "--store-wtimeout-ms", str(config.store_wtimeout_ms),
                "--store-server-selection-timeout-ms", str(config.store_server_selection_timeout_ms),
                "--store-heartbeat-ms", str(config.store_heartbeat_ms),
                "--store-retry-deadline", str(config.store_retry_deadline_s),
                "--store-retry-backoff", str(config.store_retry_backoff_s),
            ], out_dir))

        if not collector.wait(timeout=60.0):
            raise RuntimeError(f"READY incompleto: {collector.ready}")
        expected_ready = {node["id"] for node in nodes}
        if set(collector.ready) != expected_ready:
            raise RuntimeError(f"READY divergente: {collector.ready}")

        barrier = StartBarrierServer(
            "127.0.0.1", 0, len(clients), timeout=max(120.0, args.timeout),
        )
        barrier.serve_in_thread()

        for client in clients:
            node = nodes[client["node_index"] - 1]
            process = start_process(f"client-{client['client_id']}", [
                "-m", "client.client",
                "--client-id", client["client_id"],
                "--node-port", str(node["port"]),
                "--requests", str(client["requests"]),
                "--think-min", str(client["think_time"][0]),
                "--think-max", str(client["think_time"][1]),
                "--seed", str(run_seed),
                "--run-id", run_id,
                "--log-dir", str(out_dir),
                "--barrier-port", str(barrier.port),
                "--barrier-timeout", str(max(120.0, args.timeout)),
                "--response-timeout", str(config.client_response_timeout_s),
                "--max-attempts", str(config.client_max_attempts),
                "--backoff-min", str(config.client_backoff_min_s),
                "--backoff-max", str(config.client_backoff_max_s),
            ], out_dir)
            client_processes.append(process)
            processes.append(process)

        meta["load_started_utc"] = utc_now()
        if config.failure_type != "none":
            failure = FailureController(config, out_dir, store, run_id)
            failure.start()

        client_codes = _wait_processes(client_processes, timeout=args.timeout)
        meta["client_returncodes"] = client_codes
        meta["load_finished_utc"] = utc_now()

        if failure is not None:
            failure.join(timeout=max(120.0, args.timeout))
            if failure.is_alive():
                failure.stop_event.set()
                failure.join(timeout=10.0)
            meta["failure_error"] = failure.error

        # Garante que todos os nós consumiram todo o log antes de encerrar.
        records = dump_topic(
            config.bootstrap, topic, 0,
            out_dir / "kafka_log.jsonl", timeout=max(60.0, args.timeout),
        )
        meta["kafka_log_records"] = len(records)
        if records:
            wait_nodes_consumed(nodes, len(records), timeout=60.0)
    finally:
        if failure is not None and failure.is_alive():
            failure.stop_event.set()
            failure.join(timeout=10.0)
        for process in reversed(processes):
            stop_process(process)
        if barrier is not None:
            barrier.stop()
        if collector is not None:
            collector.stop()

    meta["finished_utc"] = utc_now()
    started = datetime.fromisoformat(meta["started_utc"].replace("Z", "+00:00"))
    finished = datetime.fromisoformat(meta["finished_utc"].replace("Z", "+00:00"))
    load_started = datetime.fromisoformat(meta["load_started_utc"].replace("Z", "+00:00"))
    load_finished = datetime.fromisoformat(meta["load_finished_utc"].replace("Z", "+00:00"))
    meta["duration_s"] = (finished - started).total_seconds()
    meta["load_duration_s"] = (load_finished - load_started).total_seconds()

    # Estado final e convergência após a reintegração.
    try:
        if store.wait_primary(timeout=30.0):
            convergence = store.wait_converged(timeout=90.0)
            meta["convergence"] = convergence
            final_state = store.get_state(include_history=True)
            meta["store_final"] = final_state.to_dict()
            final_snapshot = store.snapshot_all()
            (out_dir / "store_final_snapshot.json").write_text(
                json.dumps(final_snapshot, indent=2, ensure_ascii=False, default=str), encoding="utf-8",
            )
        else:
            meta["store_final_error"] = "sem primário após a recuperação"
    except Exception as exc:  # noqa: BLE001 - evidência final é best-effort
        meta["store_final_error"] = f"{type(exc).__name__}: {exc}"

    (out_dir / "meta.json").write_text(
        json.dumps(meta, indent=2, ensure_ascii=False, default=str), encoding="utf-8",
    )

    verification = verify_run(out_dir, meta)
    (out_dir / "verification.json").write_text(
        json.dumps(verification, indent=2, ensure_ascii=False, default=str), encoding="utf-8",
    )
    summary = summarize(config, out_dir, meta, verification)
    (out_dir / "summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False, default=str), encoding="utf-8",
    )

    if not config.expect_violation and not verification["ok"]:
        failed = [check["name"] for check in verification["checks"] if not check["ok"]]
        raise RuntimeError(f"verificação falhou em {failed}; ver {out_dir}")

    if args.delete_topic:
        try:
            delete_topic(admin, topic)
        except Exception as exc:  # noqa: BLE001 - limpeza best-effort
            print(f"AVISO: falha ao apagar {topic}: {exc}", file=sys.stderr)

    store.close()
    return {
        "ok": verification["ok"],
        "out_dir": str(out_dir),
        "verification": verification,
        "summary": summary,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Harness de experimentos do TP3")
    parser.add_argument("--scenario", required=True)
    parser.add_argument("--out", default=str(TP3_ROOT / "output"))
    parser.add_argument("--bootstrap")
    parser.add_argument("--store-uri")
    parser.add_argument("--repetitions", type=int)
    parser.add_argument("--seed", type=int)
    parser.add_argument("--requests", type=int, help="fixa pedidos por cliente (dev)")
    parser.add_argument("--think-min", type=float)
    parser.add_argument("--think-max", type=float)
    parser.add_argument("--num-nodes", type=int)
    parser.add_argument("--num-clients", type=int)
    parser.add_argument("--capacity", type=int)
    parser.add_argument("--replication-factor", type=int)
    parser.add_argument("--min-insync-replicas", type=int)
    parser.add_argument("--write-concern", choices=["majority", "1"])
    parser.add_argument("--journal", type=lambda v: v.lower() in ("1", "true", "yes", "y"))
    parser.add_argument("--delete-topic", action="store_true")
    parser.add_argument("--preflight", action="store_true")
    parser.add_argument("--dry", action="store_true", help="preflight + criação/remoção de tópico")
    parser.add_argument("--timeout", type=float, default=900.0)
    return parser


def main(argv: Optional[list] = None) -> int:
    args = build_parser().parse_args(argv)
    config = ScenarioConfig.from_yaml(args.scenario)

    overrides: dict[str, Any] = {}
    if args.bootstrap:
        overrides["bootstrap"] = args.bootstrap
    if args.store_uri:
        overrides["store_uri"] = args.store_uri
    if args.repetitions is not None:
        overrides["repetitions"] = args.repetitions
    if args.seed is not None:
        overrides["seed"] = args.seed
    if args.requests is not None:
        overrides["requests_per_client"] = (args.requests, args.requests)
    if args.think_min is not None or args.think_max is not None:
        low = args.think_min if args.think_min is not None else config.think_time[0]
        high = args.think_max if args.think_max is not None else config.think_time[1]
        overrides["think_time"] = (low, high)
    if args.num_nodes is not None:
        overrides["num_nodes"] = args.num_nodes
    if args.num_clients is not None:
        overrides["num_clients"] = args.num_clients
    if args.capacity is not None:
        overrides["capacity"] = args.capacity
    if args.replication_factor is not None:
        overrides["replication_factor"] = args.replication_factor
    if args.min_insync_replicas is not None:
        overrides["min_insync_replicas"] = args.min_insync_replicas
    if args.write_concern is not None:
        overrides["store_write_concern"] = args.write_concern
    if args.journal is not None:
        overrides["store_journal"] = args.journal
    if overrides:
        config = config.with_overrides(**overrides)

    if args.preflight or args.dry:
        result = preflight(config, Path(args.out) / config.name)
        print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
        return 0 if result["ok"] else 1

    results = []
    for repetition in range(config.repetitions):
        result = run_once(config, args, repetition)
        results.append(result)
        status = "PASS" if result["ok"] else "FAIL"
        print(f"[{status}] {result['summary']['run_id']} -> {result['out_dir']}", flush=True)

    summary = {
        "scenario": config.name,
        "runs": len(results),
        "passed": sum(1 for result in results if result["ok"]),
        "results": [
            {"run_id": result["summary"]["run_id"], "out_dir": result["out_dir"], "ok": result["ok"]}
            for result in results
        ],
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False, default=str))
    return 0 if all(result["ok"] for result in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
