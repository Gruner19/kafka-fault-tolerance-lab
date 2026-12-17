#!/usr/bin/env python3
"""Agrega os runs do TP3 em CSV e relatório Markdown."""

from __future__ import annotations

import argparse
import csv
import json
import statistics
from pathlib import Path
from typing import Any, Optional


def read_json(path: Path) -> Optional[dict]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def median(values: list[float]) -> Optional[float]:
    values = [value for value in values if value is not None]
    return statistics.median(values) if values else None


def collect(output: Path) -> list[dict]:
    rows = []
    for path in sorted(output.glob("*/*/summary.json")):
        summary = read_json(path)
        if not summary:
            continue
        metrics = summary.get("metrics") or {}
        rows.append({
            "scenario": summary.get("scenario"),
            "run_id": summary.get("run_id"),
            "repetition": summary.get("repetition"),
            "ok": summary.get("verification_ok"),
            "requests_total": summary.get("requests_total"),
            "committed": metrics.get("committed"),
            "availability": metrics.get("availability"),
            "client_median_s": (metrics.get("client_latency_s") or {}).get("median"),
            "client_p95_s": (metrics.get("client_latency_s") or {}).get("p95"),
            "store_median_s": (metrics.get("store_latency_s") or {}).get("median"),
            "store_p95_s": (metrics.get("store_latency_s") or {}).get("p95"),
            "queue_wait_median_s": (metrics.get("queue_wait_s") or {}).get("median"),
            "resends_client": metrics.get("resends_client"),
            "resends_store": metrics.get("resends_store"),
            "duplicate_effects": metrics.get("duplicate_effects"),
            "confirmed_but_missing": metrics.get("confirmed_but_missing"),
            "confirmed_lost": metrics.get("confirmed_lost", metrics.get("confirmed_but_missing")),
            "applied_unconfirmed": metrics.get("applied_unconfirmed"),
            "not_applied": metrics.get("not_applied"),
            "unknown": metrics.get("unknown"),
            "unavailability_s": metrics.get("unavailability_s"),
            "recovery_s": metrics.get("recovery_s"),
            "convergence_ok": metrics.get("convergence_ok"),
            "write_concern": (summary.get("store") or {}).get("write_concern"),
            "failure": (summary.get("failure") or {}).get("type"),
            "out_dir": str(path.parent),
        })
    return rows


def write_csv(rows: list[dict], path: Path) -> None:
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_report(rows: list[dict], path: Path) -> None:
    lines = [
        "# Relatório agregado — TP3",
        "",
        "Gerado automaticamente por `tp3/src/harness/aggregate.py`.",
        "",
        "## Visão por cenário",
        "",
        "| Cenário | Runs | PASS | Pedidos | Confirmados | Disponibilidade | Indisponibilidade (s) | Latência mediana (s) | p95 (s) | Store mediana (s) | Duplicados | Confirmados perdidos |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    scenarios = sorted({row["scenario"] for row in rows})
    for scenario in scenarios:
        subset = [row for row in rows if row["scenario"] == scenario]
        lines.append(
            "| {scenario} | {runs} | {passed} | {requests} | {committed} | {availability} | {unavailability} | {median} | {p95} | {store} | {dups} | {lost} |".format(
                scenario=scenario,
                runs=len(subset),
                passed=sum(1 for row in subset if row["ok"]),
                requests=sum(int(row["requests_total"] or 0) for row in subset),
                committed=sum(int(row["committed"] or 0) for row in subset),
                availability=_fmt(median([row["availability"] for row in subset])),
                unavailability=_fmt(median([row["unavailability_s"] for row in subset])),
                median=_fmt(median([row["client_median_s"] for row in subset])),
                p95=_fmt(median([row["client_p95_s"] for row in subset])),
                store=_fmt(median([row["store_median_s"] for row in subset])),
                dups=sum(int(row["duplicate_effects"] or 0) for row in subset),
                lost=sum(int(row["confirmed_but_missing"] or 0) for row in subset),
            )
        )
    lines += [
        "",
        "## Runs",
        "",
        "| Cenário | Rep | OK | Falha | WC | Confirmados | Latência mediana | p95 | Indisponibilidade | Recuperação | Duplicados | Perdidos |",
        "|---|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for row in rows:
        lines.append(
            "| {scenario} | {rep} | {ok} | {failure} | {wc} | {committed}/{total} | {median} | {p95} | {unavailability} | {recovery} | {dups} | {lost} |".format(
                scenario=row["scenario"],
                rep=row["repetition"],
                ok="PASS" if row["ok"] else "FAIL",
                failure=row["failure"] or "none",
                wc=row["write_concern"],
                committed=row["committed"],
                total=row["requests_total"],
                median=_fmt(row["client_median_s"]),
                p95=_fmt(row["client_p95_s"]),
                unavailability=_fmt(row["unavailability_s"]),
                recovery=_fmt(row["recovery_s"]),
                dups=row["duplicate_effects"],
                lost=row["confirmed_but_missing"],
            )
        )
    lines += [
        "",
        "## Leitura",
        "",
        "- `confirmados perdidos` deve ser 0 nos cenários com `w:majority`; em `w:1`",
        "  ele é o resultado observado da janela de replicação, não uma garantia.",
        "- `duplicados` deve ser 0 em todos os cenários: a deduplicação é feita no",
        "  caminho de atualização de R, com filtro atômico por `request_id`.",
        "- `recuperação` é o tempo entre a primeira falha e a convergência final dos",
        "  três membros; em falhas de secundário não há eleição.",
        "- Latências são medianas das medianas por run (não misturam amostras de",
        "  runs com cargas diferentes).",
        "",
    ]
    path.write_text("\n".join(lines), encoding="utf-8")


def _fmt(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.3f}"
    return str(value)


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Agrega runs do TP3")
    parser.add_argument("--out", default=str(Path(__file__).resolve().parents[2] / "output"))
    args = parser.parse_args(argv)
    output = Path(args.out)
    rows = collect(output)
    write_csv(rows, output / "aggregate.csv")
    write_report(rows, output / "report.md")
    print(json.dumps({"runs": len(rows), "csv": str(output / "aggregate.csv"), "report": str(output / "report.md")}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
