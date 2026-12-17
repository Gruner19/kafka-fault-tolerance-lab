"""Testes do modo VM: defaults de ambiente e injeção de falhas via SSH/systemd."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

from common.config import ScenarioConfig
from harness.failure_controller import FailureController


class _FakeStore:
    def member_hosts(self) -> list[str]:
        return [
            "10.0.0.1:27017",
            "10.0.0.2:27017",
            "10.0.0.3:27017",
        ]


def test_env_defaults_for_remote_store(monkeypatch) -> None:
    monkeypatch.setenv("TP3_BOOTSTRAP", "kafka-vm:9092")
    monkeypatch.setenv(
        "TP3_STORE_URI",
        "mongodb://10.0.0.1:27017,10.0.0.2:27017,10.0.0.3:27017/?replicaSet=rs0",
    )
    config = ScenarioConfig.from_dict({"name": "x"})
    assert config.bootstrap == "kafka-vm:9092"
    assert config.store_uri.startswith("mongodb://10.0.0.1:27017")

    # O YAML/CLI continua tendo precedência sobre o ambiente.
    explicit = ScenarioConfig.from_dict({
        "name": "y",
        "bootstrap": "localhost:9092",
        "store_uri": "mongodb://127.0.0.1:27017/?replicaSet=rs0",
    })
    assert explicit.bootstrap == "localhost:9092"
    assert explicit.store_uri.startswith("mongodb://127.0.0.1:27017")


def test_failure_controller_ssh_mode_maps_hosts(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("TP3_FAILURE_MODE", "systemd")
    monkeypatch.setenv("TP3_SSH_USER", "ubuntu")
    monkeypatch.setenv("TP3_SSH_KEY", "~/.ssh/tp3.pem")
    monkeypatch.setenv("TP3_VM_PUBLIC_IPS", "203.0.113.1,203.0.113.2,203.0.113.3")

    controller = FailureController(
        ScenarioConfig.from_dict({"name": "x"}), tmp_path, _FakeStore(), "run-vm"
    )
    try:
        assert controller._uses_ssh
        assert controller.ssh_targets["10.0.0.2:27017"] == "203.0.113.2"
        assert controller.ssh_key.endswith("/.ssh/tp3.pem")

        calls: list[list[str]] = []

        def fake_run(command, **kwargs):
            calls.append(command)
            return subprocess.CompletedProcess(command, 0, stdout="ok", stderr="")

        monkeypatch.setattr("harness.failure_controller.subprocess.run", fake_run)
        result = controller.stop_host("10.0.0.2:27017")
        assert result["returncode"] == 0
        assert result["transport"] == "ssh"
        assert "ubuntu@203.0.113.2" in calls[0][-2]
        assert calls[0][-1] == "sudo systemctl stop mongod"
        assert "-i" in calls[0]

        record = json.loads((tmp_path / "failures.jsonl").read_text(encoding="utf-8").splitlines()[-1])
        assert record["event"] == "FAILURE"
        assert record["action"] == "stop"
        assert record["host"] == "10.0.0.2:27017"
        assert record["transport"] == "ssh"
    finally:
        controller.logger.close()
