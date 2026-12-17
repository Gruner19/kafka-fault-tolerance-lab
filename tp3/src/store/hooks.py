"""Hooks de laboratório para sincronizar a injeção de falhas com a aplicação.

Os hooks são opt-in por variáveis de ambiente. Em execução normal não fazem nada
e não adicionam latência. Quando ativos, gravam um marcador JSON e, se
`TP3_HOOK_RELEASE` for definido, esperam o controlador liberar o ponto.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Optional


class HookController:
    def __init__(self) -> None:
        self.point = os.environ.get("TP3_HOOK_POINT", "").strip()
        self.marker = Path(os.environ["TP3_HOOK_MARKER"]) if os.environ.get("TP3_HOOK_MARKER") else None
        self.release = Path(os.environ["TP3_HOOK_RELEASE"]) if os.environ.get("TP3_HOOK_RELEASE") else None
        self.timeout = float(os.environ.get("TP3_HOOK_TIMEOUT", "30"))

    @property
    def enabled(self) -> bool:
        return bool(self.point and self.marker)

    def trigger(self, point: str, **fields: Any) -> bool:
        if not self.enabled or point != self.point:
            return False
        assert self.marker is not None
        payload = {
            "point": point,
            "pid": os.getpid(),
            "mono_ns": time.monotonic_ns(),
            "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            **fields,
        }
        self.marker.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.marker.with_suffix(self.marker.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.marker)
        if self.release is None:
            return True
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            if self.release.exists():
                return True
            time.sleep(0.02)
        return False


def marker_exists(path: Optional[str | Path]) -> bool:
    return bool(path) and Path(path).exists()
