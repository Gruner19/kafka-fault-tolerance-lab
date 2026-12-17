#!/usr/bin/env python3
"""Preenche os resultados agregados nos documentos do TP3.

Lê `tp3/output/aggregate.csv` (gerado por `aggregate.py`) e substitui os
placeholders `<!-- NOME -->` em `tp3/README.md`, `RELATORIO_TP3.md` e nos
slides. A substituição é idempotente: o texto gerado fica entre
`<!-- NOME:START -->` e `<!-- NOME:END -->`.

Uso:
    .venv/bin/python tp3/scripts/render_results.py
    .venv/bin/python tp3/scripts/render_results.py --out tp3/output
"""

from __future__ import annotations

import argparse
import csv
import re
import statistics
from pathlib import Path
from typing import Any, Optional

ROOT = Path(__file__).resolve().parents[2]

LABELS = {
    "E0": "nenhuma",
    "E1": "nenhuma",
    "E2": "mata 1 secundário (idle)",
    "E3": "mata o primário (idle)",
    "E4": "escrita bloqueada + kill (in-flight)",
    "E5": "pausa 1 secundário (propagação)",
    "E6": "pausa + kill do primário (mid-write)",
    "E7": "perda de quórum",
    "E8": "mata o primário (w:1)",
    "E9": "2 secundários parados + kill (w:1)",
}


def read_rows(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def number(value: Any) -> Optional[float]:
    if value in (None, "", "None"):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def integer(value: Any) -> int:
    parsed = number(value)
    return int(parsed) if parsed is not None else 0


def median(rows: list[dict[str, str]], key: str) -> Optional[float]:
    values = [number(row.get(key)) for row in rows]
    return statistics.median([v for v in values if v is not None]) if any(
        v is not None for v in values
    ) else None


def fmt(value: Optional[float], digits: int = 3) -> str:
    if value is None:
        return "—"
    return f"{value:.{digits}f}"


def short(scenario: str) -> str:
    return scenario.split("-", 1)[0]


def group(rows: list[dict[str, str]]) -> dict[str, list[dict[str, str]]]:
    grouped: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        grouped.setdefault(short(row["scenario"]), []).append(row)
    return dict(sorted(grouped.items()))


def totals(rows: list[dict[str, str]]) -> dict[str, int]:
    return {
        "runs": len(rows),
        "passed": sum(1 for row in rows if row.get("ok") == "True"),
        "duplicates": sum(integer(row.get("duplicate_effects")) for row in rows),
        "lost": sum(integer(row.get("confirmed_but_missing")) for row in rows),
        "unconfirmed": sum(integer(row.get("applied_unconfirmed")) for row in rows),
        "not_applied": sum(integer(row.get("not_applied")) for row in rows),
        "unknown": sum(integer(row.get("unknown")) for row in rows),
        "resends_client": sum(integer(row.get("resends_client")) for row in rows),
        "resends_store": sum(integer(row.get("resends_store")) for row in rows),
    }


def table(rows: list[dict[str, str]], detailed: bool = True) -> str:
    if detailed:
        header = (
            "| Cenário | Falha | WC | Runs/PASS | Confirmados | Disponibilidade | "
            "Indisp. (s) | Recup. (s) | Lat. med. (s) | p95 (s) | Reenvios cliente | "
            "Duplicados | Confirmados perdidos |"
        )
        sep = "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    else:
        header = (
            "| Cenário | WC | Confirmados | Disponibilidade | Indisp. (s) | "
            "Recup. (s) | p95 (s) | Perdidos |"
        )
        sep = "|---|---|---:|---:|---:|---:|---:|---:|"

    lines = [header, sep]
    for name, subset in group(rows).items():
        total = totals(subset)
        committed = median(subset, "committed")
        requests = median(subset, "requests_total")
        committed_text = (
            f"{int(committed)}/{int(requests)}" if committed is not None and requests else "—"
        )
        values = {
            "name": name,
            "failure": LABELS.get(name, subset[0].get("failure") or "—"),
            "wc": subset[0].get("write_concern") or "—",
            "runs": f"{total['passed']}/{total['runs']}",
            "committed": committed_text,
            "availability": fmt(median(subset, "availability"), 3),
            "unavailability": fmt(median(subset, "unavailability_s"), 2),
            "recovery": fmt(median(subset, "recovery_s"), 2),
            "median": fmt(median(subset, "client_median_s"), 3),
            "p95": fmt(median(subset, "client_p95_s"), 3),
            "resends": str(int(median(subset, "resends_client") or 0)),
            "dups": str(total["duplicates"]),
            "lost": str(total["lost"]),
        }
        if detailed:
            lines.append(
                "| {name} | {failure} | {wc} | {runs} | {committed} | {availability} | "
                "{unavailability} | {recovery} | {median} | {p95} | {resends} | {dups} | {lost} |".format(**values)
            )
        else:
            lines.append(
                "| {name} | {wc} | {committed} | {availability} | {unavailability} | "
                "{recovery} | {p95} | {lost} |".format(**values)
            )
    return "\n".join(lines)


def reading(rows: list[dict[str, str]]) -> str:
    lines = []
    for name, subset in group(rows).items():
        total = totals(subset)
        committed = median(subset, "committed")
        requests = median(subset, "requests_total")
        parts = [
            f"**{name}** — {total['passed']}/{total['runs']} PASS; "
            f"{int(committed or 0)}/{int(requests or 0)} confirmados por run"
        ]
        if total["duplicates"]:
            parts.append(f"{total['duplicates']} efeito(s) duplicado(s)")
        else:
            parts.append("0 duplicados")
        if name in {"E2", "E3", "E4", "E5", "E6", "E7"}:
            parts.append(
                f"indisponibilidade mediana {fmt(median(subset, 'unavailability_s'), 2)} s, "
                f"recuperação {fmt(median(subset, 'recovery_s'), 2)} s"
            )
        if total["lost"]:
            per_run = ", ".join(str(integer(row.get("confirmed_but_missing"))) for row in subset)
            parts.append(f"**{total['lost']} confirmado(s) perdido(s)** (por repetição: {per_run})")
        elif name in {"E8", "E9"}:
            parts.append("nenhuma perda confirmada nesta amostra")
        lines.append("- " + "; ".join(parts) + ".")
    return "\n".join(lines)


def summary(rows: list[dict[str, str]]) -> str:
    total = totals(rows)
    majority = [row for row in rows if row.get("write_concern") == "majority"]
    weak = [row for row in rows if row.get("write_concern") == "1"]
    majority_lost = sum(integer(row.get("confirmed_but_missing")) for row in majority)
    weak_lost = sum(integer(row.get("confirmed_but_missing")) for row in weak)
    e9 = group(rows).get("E9", [])
    e9_lost = [integer(row.get("confirmed_but_missing")) for row in e9]
    lines = [
        f"- **{total['runs']} runs**, **{total['passed']}/{total['runs']} PASS** "
        f"(10 cenários × 3 repetições).",
        f"- **{total['duplicates']} efeitos duplicados** em todos os runs.",
        f"- **{majority_lost} confirmados perdidos** nos cenários `w:majority` "
        f"({len(majority)} runs).",
        f"- **{weak_lost} confirmados perdidos** nos cenários `w:1` "
        f"({len(weak)} runs); E9 por repetição: {', '.join(map(str, e9_lost))}.",
        f"- Reenvios: cliente {total['resends_client']}, Store {total['resends_store']}; "
        f"aplicados sem confirmação {total['unconfirmed']}, não aplicados "
        f"{total['not_applied']}, desconhecidos {total['unknown']}.",
    ]
    return "\n".join(lines)


def inject(path: Path, name: str, text: str) -> None:
    content = path.read_text(encoding="utf-8")
    start = f"<!-- {name}:START -->"
    end = f"<!-- {name}:END -->"
    block = f"{start}\n{text}\n{end}"
    if start in content and end in content:
        content = re.sub(
            re.escape(start) + r".*?" + re.escape(end), block, content, flags=re.S
        )
    else:
        marker = f"<!-- {name} -->"
        if marker not in content:
            raise SystemExit(f"placeholder {marker} não encontrado em {path}")
        content = content.replace(marker, block)
    path.write_text(content, encoding="utf-8")


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Preenche resultados nos documentos")
    parser.add_argument("--out", default=str(ROOT / "tp3" / "output"))
    args = parser.parse_args(argv)
    csv_path = Path(args.out) / "aggregate.csv"
    if not csv_path.exists():
        raise SystemExit(f"{csv_path} não existe; rode aggregate.py primeiro")
    rows = read_rows(csv_path)
    if not rows:
        raise SystemExit("aggregate.csv vazio")

    full = table(rows, detailed=True)
    compact = table(rows, detailed=False)
    scenario_reading = reading(rows)
    summary_text = summary(rows)

    inject(ROOT / "tp3" / "README.md", "RESULTADOS", full)
    inject(ROOT / "RELATORIO_TP3.md", "RESUMO_NUMEROS", summary_text)
    inject(ROOT / "RELATORIO_TP3.md", "TABELA_RESULTADOS", full)
    inject(ROOT / "RELATORIO_TP3.md", "LEITURA_CENARIOS", scenario_reading)
    slides = ROOT / "tp3" / "slides" / "TP3_APRESENTACAO.md"
    inject(slides, "RESULTADOS_F21", table([r for r in rows if short(r["scenario"]) in {"E2", "E3"}], False))
    inject(slides, "RESULTADOS_F23", table([r for r in rows if short(r["scenario"]) in {"E4", "E5", "E6", "E7"}], False))
    inject(slides, "RESULTADOS_W1", table([r for r in rows if short(r["scenario"]) in {"E0", "E1", "E8", "E9"}], False))

    print(f"Documentos atualizados a partir de {csv_path} ({len(rows)} runs).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
