"""Testes de configuração e modelos do TP3."""

from __future__ import annotations

from common.config import ScenarioConfig
from store.models import LookupResult, StoreResult


def test_scenario_defaults_and_validation() -> None:
    config = ScenarioConfig.from_dict({
        "name": "x",
        "store_write_concern": "majority",
        "store_journal": True,
    })
    assert config.num_nodes == 5
    assert config.num_clients == 5
    assert config.requests_per_client == (10, 10)
    assert config.failure_type == "none"


def test_scenario_rejects_invalid_write_concern() -> None:
    import pytest

    with pytest.raises(ValueError):
        ScenarioConfig.from_dict({"name": "x", "store_write_concern": "all"})


def test_store_result_roundtrip() -> None:
    result = StoreResult(status="APPLIED", request_id="c1-0001", counter=1, version=1)
    payload = result.to_dict()
    assert payload["status"] == "APPLIED"
    assert payload["write_concern"] == "majority"


def test_lookup_result_roundtrip() -> None:
    result = LookupResult(status="NOT_FOUND", request_id="c1-0001")
    assert result.to_dict()["status"] == "NOT_FOUND"
