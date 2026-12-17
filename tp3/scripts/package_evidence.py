#!/usr/bin/env python3
"""Empacota evidência compacta dos runs do TP3 para versionamento.

O `tp3/output/` completo é ignorado pelo git (contém logs, snapshots e o estado
bruto). Este script copia os arquivos de verificação de cada run e compacta os
JSONL em `logs.tar.gz`, deixando `tp3/evidencias/` pequeno o bastante para ser
commitado sem perder a auditabilidade.

Uso:
    .venv/bin/python tp3/scripts/package_evidence.py
    .venv/bin/python tp3/scripts/package_evidence.py \
        --out /tmp/opencode/tp3-output-aws --dest tp3/evidencias/aws-vm
"""

from __future__ import annotations

import argparse
import json
import shutil
import tarfile
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parents[2]
COPY = [
    "meta.json",
    "preflight.json",
    "verification.json",
    "summary.json",
    "failures.jsonl",
    "store_initial.json",
    "store_final_snapshot.json",
]


def package_run(run_dir: Path, dest: Path) -> dict:
    dest.mkdir(parents=True, exist_ok=True)
    copied = []
    for name in COPY:
        source = run_dir / name
        if source.exists():
            shutil.copy2(source, dest / name)
            copied.append(name)

    logs = sorted(run_dir.glob("*.jsonl"))
    if logs:
        with tarfile.open(dest / "logs.tar.gz", "w:gz") as archive:
            for log in logs:
                archive.add(log, arcname=log.name)
        copied.append("logs.tar.gz")

    summary = {}
    summary_path = run_dir / "summary.json"
    if summary_path.exists():
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
    return {
        "run_id": run_dir.name,
        "scenario": summary.get("scenario"),
        "ok": summary.get("verification_ok"),
        "files": copied,
    }


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Empacota evidência do TP3")
    parser.add_argument("--out", default=str(ROOT / "tp3" / "output"))
    parser.add_argument("--dest", default=str(ROOT / "tp3" / "evidencias"))
    args = parser.parse_args(argv)

    output = Path(args.out)
    dest = Path(args.dest)
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)

    manifest = []
    for summary in sorted(output.glob("*/*/summary.json")):
        run_dir = summary.parent
        scenario = run_dir.parent.name
        target = dest / scenario / run_dir.name
        manifest.append(package_run(run_dir, target))

    extras = []
    for name in ("aggregate.csv", "report.md", "store_fault_probe.json", "preflight.json"):
        source = output / name
        if source.exists():
            shutil.copy2(source, dest / name)
            extras.append(name)
    if "preflight.json" not in extras:
        candidates = sorted(output.glob("*/preflight.json"))
        if candidates:
            shutil.copy2(candidates[0], dest / "preflight.json")
            extras.append("preflight.json")

    monitoring = sorted(output.glob("monitoring-*.md"))
    if monitoring:
        shutil.copy2(monitoring[-1], dest / "monitoring.md")
        extras.append("monitoring.md")

    (dest / "manifest.json").write_text(
        json.dumps(
            {"runs": manifest, "extras": extras},
            indent=2,
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )
    total = sum(path.stat().st_size for path in dest.rglob("*") if path.is_file())
    print(f"{len(manifest)} runs empacotados em {dest} ({total / 1024 / 1024:.1f} MiB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
