"""Testes da serialização da topologia do MongoStore (PyMongo 4.x)."""

from __future__ import annotations

from store.mongo_store import MongoStore


class _FakeServer:
    def __init__(self, server_type_name: str) -> None:
        self.server_type_name = server_type_name

    def __str__(self) -> str:
        return f"<ServerDescription {self.server_type_name}>"


class _FakeTopology:
    topology_type_name = "ReplicaSetWithPrimary"
    replica_set_name = "rs0"

    def server_descriptions(self) -> dict:
        return {
            ("10.0.0.3", 27017): _FakeServer("RSSecondary"),
            ("10.0.0.1", 27017): _FakeServer("RSPrimary"),
            ("10.0.0.2", 27017): _FakeServer("RSSecondary"),
        }


class _FakeClient:
    topology_description = _FakeTopology()

    def close(self) -> None:
        pass


def test_topology_uses_server_type_name_and_sorts_addresses(monkeypatch) -> None:
    store = object.__new__(MongoStore)
    store.client = _FakeClient()
    monkeypatch.setattr(
        store,
        "primary_info",
        lambda max_age_s=0.5: {"primary": "10.0.0.1:27017", "max_age_s": max_age_s},
    )

    topology = store.topology()

    assert topology["topology_type"] == "ReplicaSetWithPrimary"
    assert topology["set_name"] == "rs0"
    assert [item["address"] for item in topology["servers"]] == [
        ("10.0.0.1", 27017),
        ("10.0.0.2", 27017),
        ("10.0.0.3", 27017),
    ]
    assert [item["type"] for item in topology["servers"]] == [
        "RSPrimary",
        "RSSecondary",
        "RSSecondary",
    ]
    assert topology["primary_info"] == {
        "primary": "10.0.0.1:27017",
        "max_age_s": 0,
    }
