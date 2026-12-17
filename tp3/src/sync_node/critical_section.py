"""Seção crítica real do TP3: escrita no Cluster Store."""

from __future__ import annotations

from typing import Optional, Protocol

from store.hooks import HookController
from store.models import StoreResult
from store.mongo_store import MongoStore


class CriticalSection(Protocol):
    def execute(
        self,
        request_id: str,
        client_id: str,
        sequence: int,
        context: Optional[dict] = None,
    ) -> StoreResult:
        ...


class StoreCriticalSection:
    """Substitui o sleep do TP2 por uma escrita idempotente no MongoDB."""

    def __init__(
        self,
        store: MongoStore,
        hooks: Optional[HookController] = None,
    ) -> None:
        self.store = store
        self.hooks = hooks or HookController()

    def execute(
        self,
        request_id: str,
        client_id: str,
        sequence: int,
        context: Optional[dict] = None,
    ) -> StoreResult:
        context = context or {}
        self.hooks.trigger("before_store", request_id=request_id, client_id=client_id)
        result = self.store.apply(
            request_id=request_id,
            client_id=client_id,
            sequence=sequence,
            context=context,
        )
        self.hooks.trigger(
            "after_store_ack",
            request_id=request_id,
            client_id=client_id,
            status=result.status,
            counter=result.counter,
        )
        return result
