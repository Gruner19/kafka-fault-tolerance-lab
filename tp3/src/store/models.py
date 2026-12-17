"""Modelos de resultado do Cluster Store."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Optional


@dataclass
class StoreResult:
    status: str  # APPLIED | DUPLICATE | UNKNOWN
    request_id: str
    counter: Optional[int] = None
    version: Optional[int] = None
    history_count: Optional[int] = None
    primary: Optional[str] = None
    term: Optional[int] = None
    election_id: Optional[str] = None
    write_concern: str = "majority"
    journal: bool = True
    read_concern: str = "majority"
    attempts: int = 0
    latency_ms: float = 0.0
    duplicate: bool = False
    resolved_by: Optional[str] = None
    error: Optional[str] = None
    entry: Optional[dict] = field(default=None)

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class LookupResult:
    status: str  # FOUND | NOT_FOUND | UNKNOWN
    request_id: str
    counter: Optional[int] = None
    version: Optional[int] = None
    history_count: Optional[int] = None
    entry: Optional[dict] = None
    primary: Optional[str] = None
    term: Optional[int] = None
    latency_ms: float = 0.0
    error: Optional[str] = None

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass
class StoreState:
    exists: bool
    counter: Optional[int] = None
    version: Optional[int] = None
    history_count: Optional[int] = None
    history: list = field(default_factory=list)
    primary: Optional[str] = None
    term: Optional[int] = None
    read_concern: str = "majority"
    error: Optional[str] = None

    def to_dict(self) -> dict:
        return asdict(self)
