"""Configuração de cenário e derivação determinística de sementes (TP3).

O TP3 mantém os parâmetros do Cluster Sync do TP2 e acrescenta os parâmetros do
Cluster Store (MongoDB), dos hooks de falha e dos clientes com retry.
"""

from __future__ import annotations

import hashlib
import os
import random
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Optional

import yaml

DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_MONGO_URI = "mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0"


def derive_seed(base_seed: int, actor: str) -> int:
    """Semente estável entre execuções (não usa hash() aleatório do Python)."""
    digest = hashlib.sha256(f"{base_seed}:{actor}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big")


def rng_for(base_seed: int, actor: str) -> random.Random:
    return random.Random(derive_seed(base_seed, actor))


def _pair(value: Any, name: str) -> tuple:
    if isinstance(value, (int, float)):
        return (float(value), float(value))
    if not isinstance(value, (list, tuple)) or len(value) != 2:
        raise ValueError(f"{name} deve ser um par [min, max]")
    low, high = value
    if low > high:
        raise ValueError(f"{name}: min > max")
    return (float(low), float(high))


@dataclass(frozen=True)
class ScenarioConfig:
    """Parâmetros de um cenário do TP3 (tempos em segundos)."""

    name: str
    num_nodes: int = 5
    num_clients: int = 5
    requests_per_client: tuple = (10, 10)
    think_time: tuple = (0.1, 0.3)
    seed: int = 0
    sync_enabled: bool = True
    repetitions: int = 3
    capacity: int = 1
    bootstrap: str = DEFAULT_BOOTSTRAP
    replication_factor: int = 1
    min_insync_replicas: int = 1
    retention_ms: int = 86_400_000
    observer_port: int = 7100
    node_port_base: int = 7001
    clients: tuple = ()

    # Cluster Store
    store_uri: str = DEFAULT_MONGO_URI
    store_db: str = "tp3"
    store_collection: str = "resource"
    store_write_concern: str = "majority"
    store_journal: bool = True
    store_read_concern: str = "majority"
    store_wtimeout_ms: int = 5000
    store_server_selection_timeout_ms: int = 5000
    store_heartbeat_ms: int = 500
    store_retry_deadline_s: float = 30.0
    store_retry_backoff_s: float = 0.25

    # Cliente
    client_max_attempts: int = 8
    client_response_timeout_s: float = 120.0
    client_backoff_min_s: float = 0.2
    client_backoff_max_s: float = 5.0

    # Falhas / critérios de aceitação do run
    failure: dict = field(default_factory=dict)
    expect_violation: bool = False
    allow_incomplete: bool = False
    allow_confirmed_loss: bool = False
    expect_confirmed_loss: bool = False
    raw: dict = field(default_factory=dict, compare=False, repr=False)

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("cenário sem nome")
        if self.num_nodes < 1 or self.num_clients < 1:
            raise ValueError("num_nodes e num_clients devem ser >= 1")
        if self.repetitions < 1:
            raise ValueError("repetitions deve ser >= 1")
        if self.capacity < 1:
            raise ValueError("capacity deve ser >= 1")

        requests_pair = _pair(self.requests_per_client, "requests_per_client")
        object.__setattr__(
            self, "requests_per_client", (int(requests_pair[0]), int(requests_pair[1])),
        )
        object.__setattr__(self, "think_time", _pair(self.think_time, "think_time"))
        if self.think_time[0] < 0:
            raise ValueError("think_time não pode ser negativo")
        if self.store_write_concern not in ("majority", "1"):
            raise ValueError("store_write_concern deve ser 'majority' ou '1'")
        if self.store_read_concern not in ("majority", "local"):
            raise ValueError("store_read_concern deve ser 'majority' ou 'local'")
        if self.store_retry_deadline_s <= 0:
            raise ValueError("store_retry_deadline_s deve ser > 0")
        if not isinstance(self.failure, dict):
            raise ValueError("failure deve ser um objeto YAML")

    @classmethod
    def from_dict(cls, data: dict) -> "ScenarioConfig":
        if not isinstance(data, dict):
            raise ValueError("cenário deve ser um objeto YAML")
        known = {
            "name", "num_nodes", "num_clients", "requests_per_client",
            "think_time", "seed", "sync_enabled", "repetitions", "capacity",
            "bootstrap", "replication_factor", "min_insync_replicas",
            "retention_ms", "observer_port", "node_port_base", "clients",
            "store_uri", "store_db", "store_collection", "store_write_concern",
            "store_journal", "store_read_concern", "store_wtimeout_ms",
            "store_server_selection_timeout_ms", "store_heartbeat_ms",
            "store_retry_deadline_s", "store_retry_backoff_s",
            "client_max_attempts", "client_response_timeout_s",
            "client_backoff_min_s", "client_backoff_max_s",
            "failure", "expect_violation", "allow_incomplete",
            "allow_confirmed_loss", "expect_confirmed_loss",
        }
        values = {k: v for k, v in data.items() if k in known}
        extras = {k: v for k, v in data.items() if k not in known}
        values.setdefault("name", "sem-nome")
        # Defaults de ambiente para execução remota (VMs): o YAML e a CLI
        # continuam tendo precedência quando definem bootstrap/store_uri.
        values.setdefault("bootstrap", os.environ.get("TP3_BOOTSTRAP") or DEFAULT_BOOTSTRAP)
        values.setdefault("store_uri", os.environ.get("TP3_STORE_URI") or DEFAULT_MONGO_URI)
        config = cls(**values, raw=extras)
        if "clients" in data and data["clients"]:
            object.__setattr__(config, "clients", tuple(dict(item) for item in data["clients"]))
        return config

    @classmethod
    def from_yaml(cls, path: str | Path) -> "ScenarioConfig":
        payload = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        return cls.from_dict(payload)

    def with_overrides(self, **overrides: Any) -> "ScenarioConfig":
        return replace(self, **overrides)

    # -- helpers de falha -------------------------------------------------
    def failure_value(self, key: str, default: Any = None) -> Any:
        return self.failure.get(key, default)

    @property
    def failure_type(self) -> str:
        return str(self.failure.get("type", "none"))

    @property
    def failure_moment(self) -> str:
        return str(self.failure.get("moment", "none"))

    @property
    def expects_failure(self) -> bool:
        return self.failure_type != "none"


def load_scenario(path: str | Path) -> ScenarioConfig:
    return ScenarioConfig.from_yaml(path)
