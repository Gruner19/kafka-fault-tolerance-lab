#!/usr/bin/env python3
"""Verificador automático de uma execução do TP3 (V1–V9 + classificação)."""

from __future__ import annotations

import json
import statistics
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

ORDER = ["REQUEST", "ATTEMPT", "ACQUIRE", "ENTER", "STORE_ATTEMPT", "STORE_RESULT", "EXIT", "RELEASE", "COMMITTED"]


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            records.append(json.loads(line))
    return records


def _check(name: str, ok: bool, detail: Any) -> dict:
    return {"name": name, "ok": bool(ok), "detail": detail}


def _parse_ts(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def _pct(values: list[float], percentile: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    index = (len(ordered) - 1) * percentile
    lower = int(index)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = index - lower
    return ordered[lower] * (1 - fraction) + ordered[upper] * fraction


def _latency_stats(values: list[float]) -> dict:
    if not values:
        return {"count": 0, "min": None, "median": None, "p95": None, "max": None}
    return {
        "count": len(values),
        "min": min(values),
        "median": statistics.median(values),
        "p95": _pct(values, 0.95),
        "max": max(values),
    }


def _load_snapshots(run_dir: Path) -> list[dict]:
    snapshots = []
    for path in sorted((run_dir / "snapshots").glob("*.json")):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except ValueError:
            continue
        snapshots.append({"name": path.stem, "data": data})
    return snapshots


def _member_state(snapshot: dict, host: str) -> Optional[str]:
    for member in (snapshot.get("members") or []):
        if member.get("host") != host:
            continue
        for item in ((member.get("rs_status") or {}).get("members") or []):
            if item.get("self"):
                return item.get("stateStr")
    return None


def _snapshot_primary(snapshot: dict) -> Optional[str]:
    primaries = snapshot.get("primaries") or []
    return primaries[0] if primaries else None


def _snapshot_term(snapshot: dict) -> Optional[int]:
    for member in (snapshot.get("members") or []):
        status = member.get("rs_status") or {}
        if status.get("term") is not None:
            return int(status["term"])
    return None


def verify_run(run_dir: str | Path, meta: dict) -> dict:
    run_dir = Path(run_dir)
    observer = read_jsonl(run_dir / "observer.jsonl")
    node_logs = {
        path.stem.replace("node-", ""): read_jsonl(path)
        for path in sorted(run_dir.glob("node-*.jsonl"))
    }
    client_logs = {
        path.stem.replace("client-", ""): read_jsonl(path)
        for path in sorted(run_dir.glob("client-*.jsonl"))
    }
    failures = read_jsonl(run_dir / "failures.jsonl")
    snapshots = _load_snapshots(run_dir)

    capacity = int(meta.get("capacity", 1))
    requests_total = int(meta.get("requests_total", 0))
    allow_incomplete = bool(meta.get("allow_incomplete", False))
    allow_confirmed_loss = bool(meta.get("allow_confirmed_loss", False))
    expect_confirmed_loss = bool(meta.get("expect_confirmed_loss", False))
    expected_wc = str(meta.get("store", {}).get("write_concern", "majority"))
    expected_journal = bool(meta.get("store", {}).get("journal", True))
    expected_rc = str(meta.get("store", {}).get("read_concern", "majority"))
    failure_type = str((meta.get("failure") or {}).get("type", "none"))
    expect_violation = bool(meta.get("expect_violation", False))

    checks: list[dict] = []

    # -- V1 exclusão mútua ------------------------------------------------
    summary = next(
        (record for record in reversed(observer) if record.get("event") == "SUMMARY"), {},
    )
    max_active = int(summary.get("max_active", 0))
    overlaps = int(summary.get("overlaps", 0))
    if expect_violation:
        checks.append(_check("V1", overlaps > 0, {
            "max_active": max_active, "overlaps": overlaps, "expected_violation": True,
        }))
    else:
        checks.append(_check("V1", max_active <= capacity and overlaps == 0, {
            "max_active": max_active, "overlaps": overlaps, "capacity": capacity,
        }))

    # -- coleta de pedidos ------------------------------------------------
    requested: dict[str, dict] = {}
    client_committed: dict[str, dict] = {}
    client_gave_up: dict[str, dict] = {}
    client_attempts: dict[str, int] = Counter()
    client_request_ts: dict[str, int] = {}
    client_commit_ts: dict[str, int] = {}
    for records in client_logs.values():
        for record in records:
            event = record.get("event")
            rid = str(record.get("request_id", ""))
            if not rid:
                continue
            if event == "REQUEST":
                requested.setdefault(rid, record)
                client_request_ts[rid] = int(record.get("mono_ns", 0))
            elif event == "ATTEMPT":
                client_attempts[rid] += 1
            elif event == "COMMITTED":
                client_committed[rid] = record
                client_commit_ts[rid] = int(record.get("mono_ns", 0))
            elif event == "GAVE_UP":
                client_gave_up[rid] = record

    node_committed: dict[str, dict] = {}
    node_store_results: dict[str, list[dict]] = defaultdict(list)
    node_store_attempts: dict[str, int] = Counter()
    node_errors: list[dict] = []
    node_committed_duplicates: list[str] = []
    for process_id, records in node_logs.items():
        seen_committed = set()
        for record in records:
            event = record.get("event")
            rid = str(record.get("request_id", ""))
            if event == "COMMITTED" and rid:
                if rid in seen_committed:
                    node_committed_duplicates.append(rid)
                seen_committed.add(rid)
                node_committed[rid] = record
            elif event == "STORE_RESULT" and rid:
                node_store_results[rid].append(record)
            elif event == "STORE_ATTEMPT" and rid:
                node_store_attempts[rid] += 1
            elif event in ("ERROR", "STORE_ERROR"):
                node_errors.append(record)

    store_final = meta.get("store_final") or {}
    history = store_final.get("history") or []
    history_by_rid: dict[str, list[dict]] = defaultdict(list)
    for entry in history:
        history_by_rid[str(entry.get("request_id"))].append(entry)
    counter = store_final.get("counter")
    version = store_final.get("version")
    history_count = len(history)
    store_final_error = meta.get("store_final_error")

    # -- classificação por request_id ------------------------------------
    all_ids = set(requested) | set(client_committed) | set(client_gave_up) | set(history_by_rid)
    classified: list[dict] = []
    class_counts: Counter = Counter()
    for rid in sorted(all_ids):
        entries = history_by_rid.get(rid, [])
        effect_count = len(entries)
        confirmed = rid in client_committed
        gave_up = rid in client_gave_up
        if effect_count > 1:
            klass = "DUPLICATE_EFFECT"
        elif confirmed and effect_count == 0:
            klass = "CONFIRMED_BUT_MISSING"
        elif effect_count == 1 and confirmed:
            klass = "APPLIED_ONCE_CONFIRMED"
        elif effect_count == 1 and not confirmed:
            klass = "APPLIED_ONCE_UNCONFIRMED"
        elif effect_count == 0 and gave_up:
            klass = "NOT_APPLIED"
        else:
            klass = "UNKNOWN"
        if rid not in requested and effect_count:
            klass = "UNEXPECTED_EFFECT"
        class_counts[klass] += 1
        classified.append({
            "request_id": rid,
            "class": klass,
            "effect_count": effect_count,
            "confirmed": confirmed,
            "gave_up": gave_up,
            "attempts": client_attempts.get(rid, 0),
            "node_store_attempts": node_store_attempts.get(rid, 0),
            "store_status": (node_store_results.get(rid) or [{}])[-1].get("status"),
        })

    # -- V2 completude ----------------------------------------------------
    missing = sorted(set(requested) - set(client_committed) - set(client_gave_up))
    duplicate_client_commits = sorted(
        rid for rid, count in Counter(
            str(record.get("request_id"))
            for records in client_logs.values()
            for record in records
            if record.get("event") == "COMMITTED"
        ).items()
        if count != 1
    )
    applied_unconfirmed = sorted(set(node_committed) - set(client_committed))
    gave_up_count = len(client_gave_up)
    v2_ok = (
        (requests_total == 0 or len(requested) == requests_total)
        and not missing
        and not duplicate_client_commits
        and not node_committed_duplicates
        and (allow_incomplete or (not gave_up_count and not applied_unconfirmed))
    )
    checks.append(_check("V2", v2_ok, {
        "requested": len(requested),
        "committed_clients": len(client_committed),
        "committed_nodes": len(node_committed),
        "gave_up": gave_up_count,
        "missing": missing[:10],
        "duplicate_client_commits": duplicate_client_commits[:10],
        "duplicate_node_commits": node_committed_duplicates[:10],
        "applied_unconfirmed": applied_unconfirmed[:10],
        "requests_total": requests_total,
        "allow_incomplete": allow_incomplete,
    }))

    # -- V3 deduplicação e invariantes de R ------------------------------
    duplicate_effects = sorted(rid for rid, entries in history_by_rid.items() if len(entries) > 1)
    invariant_ok = (
        counter is not None
        and version is not None
        and counter == version == history_count
    )
    checks.append(_check("V3", not duplicate_effects and invariant_ok, {
        "duplicate_effects": duplicate_effects[:10],
        "counter": counter,
        "version": version,
        "history_count": history_count,
        "counter_eq_version_eq_history": invariant_ok,
    }))

    # -- V4 contrato de confirmação --------------------------------------
    contract_errors: list[dict] = []
    for rid, record in client_committed.items():
        node = node_committed.get(rid)
        if node is None:
            contract_errors.append({"request_id": rid, "error": "cliente confirmou sem COMMITTED do nó"})
            continue
        if node.get("store_status") not in ("APPLIED", "DUPLICATE"):
            contract_errors.append({"request_id": rid, "error": f"store_status={node.get('store_status')}"})
        if str(node.get("write_concern")) != expected_wc:
            contract_errors.append({"request_id": rid, "error": f"write_concern={node.get('write_concern')}"})
        if bool(node.get("journal")) != expected_journal:
            contract_errors.append({"request_id": rid, "error": f"journal={node.get('journal')}"})
        if str(node.get("read_concern")) != expected_rc:
            contract_errors.append({"request_id": rid, "error": f"read_concern={node.get('read_concern')}"})
        if node.get("counter") is None or node.get("version") is None:
            contract_errors.append({"request_id": rid, "error": "sem counter/version"})
    missing_store_result = sorted(
        rid for rid in history_by_rid
        if not any(record.get("status") in ("APPLIED", "DUPLICATE") for record in node_store_results.get(rid, []))
    )
    unexpected_effects = sorted(set(history_by_rid) - set(requested))
    confirmed_missing = [item for item in classified if item["class"] == "CONFIRMED_BUT_MISSING"]
    v4_ok = (
        not contract_errors
        and not missing_store_result
        and not unexpected_effects
        and (allow_confirmed_loss or not confirmed_missing)
        and (allow_incomplete or not [item for item in classified if item["class"] in ("APPLIED_ONCE_UNCONFIRMED", "UNKNOWN")])
    )
    checks.append(_check("V4", v4_ok, {
        "contract_errors": contract_errors[:10],
        "missing_store_result": missing_store_result[:10],
        "unexpected_effects": unexpected_effects[:10],
        "confirmed_but_missing": len(confirmed_missing),
        "allow_confirmed_loss": allow_confirmed_loss,
        "expected_write_concern": expected_wc,
        "expected_journal": expected_journal,
        "expected_read_concern": expected_rc,
    }))

    # -- V5 convergência --------------------------------------------------
    convergence = meta.get("convergence") or {}
    final_snapshot = {}
    final_path = run_dir / "store_final_snapshot.json"
    if final_path.exists():
        try:
            final_snapshot = json.loads(final_path.read_text(encoding="utf-8"))
        except ValueError:
            final_snapshot = {}
    final_states = final_snapshot.get("states") or []
    state_values = {
        (state.get("counter"), state.get("version"), state.get("history_count"))
        for state in final_states
        if state.get("error") is None
    }
    final_ids = [
        set((member.get("resource") or {}).get("request_ids") or [])
        for member in (final_snapshot.get("members") or [])
        if member.get("error") is None
    ]
    ids_equal = len(final_ids) >= 2 and all(ids == final_ids[0] for ids in final_ids)
    v5_ok = (
        bool(convergence.get("converged"))
        or (
            len(state_values) == 1
            and len(final_states) >= 3
            and all(state.get("error") is None for state in final_states)
            and ids_equal
        )
    )
    checks.append(_check("V5", v5_ok, {
        "convergence": convergence.get("converged"),
        "values": convergence.get("values"),
        "final_states": final_states,
        "final_ids_equal": ids_equal,
        "store_final_error": store_final_error,
    }))

    # -- V6 quórum --------------------------------------------------------
    failure_records = [record for record in failures if record.get("event") in ("FAILURE", "RECOVERY")]
    if failure_type == "quorum_loss":
        stop_events = [
            record for record in failures
            if record.get("event") == "FAILURE" and record.get("action") == "stop"
        ]
        start_events = [
            record for record in failures
            if record.get("event") == "RECOVERY" and record.get("action") == "start"
        ]
        stop_ts = _parse_ts(stop_events[-1].get("ts_utc")) if stop_events else None
        # A maioria volta assim que o PRIMEIRO membro reiniciado fica saudável;
        # usar o último `start` incluiria indevidamente a janela já recuperada.
        starts_after_stop = [
            _parse_ts(record.get("ts_utc"))
            for record in start_events
            if stop_ts is not None and (_parse_ts(record.get("ts_utc")) or stop_ts) >= stop_ts
        ]
        start_ts = min((ts for ts in starts_after_stop if ts is not None), default=None)
        commits_in_window = []
        if stop_ts and start_ts:
            for rid, record in client_committed.items():
                ts = _parse_ts(record.get("ts_utc"))
                if ts and stop_ts <= ts <= start_ts:
                    commits_in_window.append(rid)
        v6_ok = len(stop_events) >= 2 and bool(start_events) and not commits_in_window
        checks.append(_check("V6", v6_ok, {
            "stops": len(stop_events),
            "starts": len(start_events),
            "window_start": stop_ts.isoformat() if stop_ts else None,
            "window_end": start_ts.isoformat() if start_ts else None,
            "commits_during_quorum_loss": commits_in_window[:10],
            "confirmed_but_missing": len(confirmed_missing),
        }))
    else:
        checks.append(_check("V6", True, {
            "skipped": True,
            "failure_type": failure_type,
            "note": "quorum_loss é o cenário que exige a janela sem maioria",
        }))

    # -- V7 eleição -------------------------------------------------------
    primary_failures = {
        "kill_primary", "kill_primary_inflight", "pause_primary_kill",
        "w1_primary_failure", "w1_forced_rollback",
    }
    if failure_type in primary_failures:
        before = next((item for item in snapshots if "before-failure" in item["name"]), None)
        after = next(
            (
                item for item in snapshots
                if any(label in item["name"] for label in ("new-primary", "w1-new-primary"))
            ),
            None,
        )
        before_primary = _snapshot_primary(before["data"]) if before else None
        after_primary = _snapshot_primary(after["data"]) if after else None
        before_term = _snapshot_term(before["data"]) if before else None
        after_term = _snapshot_term(after["data"]) if after else None
        term_ok = before_term is None or after_term is None or after_term >= before_term
        changed = before_primary is not None and after_primary is not None and before_primary != after_primary
        v7_ok = changed and term_ok
        checks.append(_check("V7", v7_ok, {
            "before_primary": before_primary,
            "after_primary": after_primary,
            "before_term": before_term,
            "after_term": after_term,
            "changed": changed,
            "term_ok": term_ok,
        }))
    elif failure_type in ("kill_secondary", "pause_secondary"):
        before = next((item for item in snapshots if "before-failure" in item["name"]), None)
        after = next(
            (
                item for item in snapshots
                if any(label in item["name"] for label in ("secondary-down", "secondary-paused", "after-failure"))
            ),
            None,
        )
        before_primary = _snapshot_primary(before["data"]) if before else None
        after_primary = _snapshot_primary(after["data"]) if after else None
        checks.append(_check("V7", True, {
            "informative": True,
            "before_primary": before_primary,
            "after_primary": after_primary,
            "note": "falha de secundário não deve eleger novo primário",
        }))
    else:
        checks.append(_check("V7", True, {
            "skipped": True,
            "failure_type": failure_type,
        }))

    # -- V8 injeção -------------------------------------------------------
    if failure_type == "none":
        v8_ok = True
        v8_detail = {"skipped": True}
    else:
        required = {
            "kill_secondary": ("kill",),
            "kill_primary": ("kill",),
            "kill_primary_inflight": ("configure_failpoint", "kill"),
            "pause_secondary": ("pause",),
            "pause_primary_kill": ("pause", "kill"),
            "quorum_loss": ("stop", "stop"),
            "w1_primary_failure": ("kill",),
            "w1_forced_rollback": ("stop", "kill", "start"),
        }.get(failure_type, ())
        actions = [record.get("action") for record in failures if record.get("event") == "FAILURE"]
        injection_actions = [record.get("action") for record in failures if record.get("event") == "INJECTION"]
        recovery_actions = [record.get("action") for record in failures if record.get("event") == "RECOVERY"]
        all_actions = actions + injection_actions + recovery_actions
        missing_actions = [action for action in required if action not in all_actions]
        snapshot_ok = len(snapshots) >= 2
        v8_ok = not missing_actions and snapshot_ok
        v8_detail = {
            "failure_type": failure_type,
            "actions": all_actions,
            "required": list(required),
            "missing": missing_actions,
            "snapshots": len(snapshots),
        }
    checks.append(_check("V8", v8_ok, v8_detail))

    # -- V9 w:1 vs majority ----------------------------------------------
    w1_records = [
        record for record in client_committed.values()
        if str(record.get("write_concern")) == "1"
    ]
    if expected_wc == "1":
        bad = [
            rid for rid, record in client_committed.items()
            if str(record.get("write_concern")) != "1"
        ]
        v9_ok = not bad
        if expect_confirmed_loss and not confirmed_missing:
            v9_ok = False
        v9_detail = {
            "write_concern": "1",
            "committed": len(client_committed),
            "w1_committed": len(w1_records),
            "confirmed_but_missing": len(confirmed_missing),
            "expect_confirmed_loss": expect_confirmed_loss,
            "loss_observed": bool(confirmed_missing),
            "bad": bad[:10],
        }
    else:
        bad = [
            rid for rid, record in client_committed.items()
            if str(record.get("write_concern")) != "majority"
        ]
        v9_ok = not bad and (allow_confirmed_loss or not confirmed_missing)
        v9_detail = {
            "write_concern": "majority",
            "committed": len(client_committed),
            "confirmed_but_missing": len(confirmed_missing),
            "bad": bad[:10],
        }
    checks.append(_check("V9", v9_ok, v9_detail))

    # -- métricas ---------------------------------------------------------
    client_latencies = []
    for rid, record in client_committed.items():
        start = client_request_ts.get(rid)
        end = client_commit_ts.get(rid)
        if start and end and end >= start:
            client_latencies.append((end - start) / 1e9)
    store_latencies = []
    waits = []
    for records in node_logs.values():
        request_ts: dict[str, int] = {}
        enter_ts: dict[str, int] = {}
        attempt_ts: dict[str, int] = {}
        for record in records:
            rid = str(record.get("request_id", ""))
            if record.get("event") == "REQUEST":
                request_ts[rid] = int(record.get("mono_ns", 0))
            elif record.get("event") == "ENTER":
                enter_ts[rid] = int(record.get("mono_ns", 0))
            elif record.get("event") == "STORE_ATTEMPT":
                attempt_ts[rid] = int(record.get("mono_ns", 0))
            elif record.get("event") == "STORE_RESULT":
                start = attempt_ts.get(rid)
                end = int(record.get("mono_ns", 0))
                if start and end >= start:
                    store_latencies.append((end - start) / 1e9)
        for rid in set(request_ts) & set(enter_ts):
            if enter_ts[rid] >= request_ts[rid]:
                waits.append((enter_ts[rid] - request_ts[rid]) / 1e9)

    resends = sum(1 for count in client_attempts.values() if count > 0)
    store_resends = sum(1 for count in node_store_attempts.values() if count > 1)
    duplicates = sum(1 for count in history_by_rid.values() if len(count) > 1)

    # Instante em que a injeção termina: para falhas com várias ações
    # (quorum_loss para os dois secundários; w1_forced_rollback para os
    # secundários e depois o primário), usamos a última ação destrutiva.
    failure_ts = None
    for record in failures:
        if record.get("event") == "FAILURE" and record.get("action") in ("kill", "stop", "pause"):
            failure_ts = _parse_ts(record.get("ts_utc"))
    convergence_ts = _parse_ts(convergence.get("captured_at"))
    recovery_s = None
    if failure_ts and convergence_ts:
        recovery_s = (convergence_ts - failure_ts).total_seconds()

    # Indisponibilidade percebida pelo cliente: intervalo entre a injeção e o
    # primeiro COMMITTED posterior. Em falha de secundário tende a zero; em
    # perda de quórum/primário mede a janela sem progresso confirmado.
    unavailability_s = None
    if failure_ts:
        commits_after = sorted(
            ts for ts in (
                _parse_ts(record.get("ts_utc")) for record in client_committed.values()
            )
            if ts is not None and ts >= failure_ts
        )
        if commits_after:
            unavailability_s = (commits_after[0] - failure_ts).total_seconds()

    classes = Counter(item["class"] for item in classified)
    metrics = {
        "client_latency_s": _latency_stats(client_latencies),
        "store_latency_s": _latency_stats(store_latencies),
        "queue_wait_s": _latency_stats(waits),
        "requests_total": requests_total,
        "committed": len(client_committed),
        "gave_up": gave_up_count,
        "availability": (len(client_committed) / requests_total) if requests_total else None,
        "resends_client": resends,
        "resends_store": store_resends,
        "duplicate_effects": duplicates,
        "confirmed_but_missing": len(confirmed_missing),
        "confirmed_lost": len(confirmed_missing),
        "applied_unconfirmed": len(applied_unconfirmed),
        "applied_once_confirmed": classes.get("APPLIED_ONCE_CONFIRMED", 0),
        "applied_once_unconfirmed": classes.get("APPLIED_ONCE_UNCONFIRMED", 0),
        "not_applied": classes.get("NOT_APPLIED", 0),
        "unknown": classes.get("UNKNOWN", 0),
        "unexpected_effect": classes.get("UNEXPECTED_EFFECT", 0),
        "unavailability_s": unavailability_s,
        "recovery_s": recovery_s,
        "convergence_ok": bool(convergence.get("converged")),
        "election_term_before": None,
        "election_term_after": None,
    }
    for item in snapshots:
        if "before-failure" in item["name"]:
            metrics["election_term_before"] = _snapshot_term(item["data"])
        if "new-primary" in item["name"] or "w1-new-primary" in item["name"]:
            metrics["election_term_after"] = _snapshot_term(item["data"])

    ok = all(check["ok"] for check in checks)
    return {
        "ok": ok,
        "scenario": meta.get("name"),
        "run_id": meta.get("run_id"),
        "checks": checks,
        "metrics": metrics,
        "classification": {
            "counts": dict(sorted(class_counts.items())),
            "requests": classified,
        },
        "failure_records": len(failure_records),
        "snapshots": len(snapshots),
        "node_errors": len(node_errors),
    }


def main(argv: Optional[list] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Verificador V1–V9 do TP3")
    parser.add_argument("run_dir")
    args = parser.parse_args(argv)
    meta = json.loads((Path(args.run_dir) / "meta.json").read_text(encoding="utf-8"))
    report = verify_run(args.run_dir, meta)
    (Path(args.run_dir) / "verification.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8",
    )
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
