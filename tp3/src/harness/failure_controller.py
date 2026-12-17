"""Controlador de falhas F2 do TP3.

Executa a injeção em uma thread separada da carga, registra a linha do tempo em
`failures.jsonl` e tira snapshots dos três membros antes/depois da falha e da
reintegração. Em local, as falhas são comandos Docker; em VMs, o mesmo contrato
pode ser cumprido com `systemctl`/`ssh` (ver README).
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Optional

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from common.jsonl_log import JsonlLogger
from common.messages import ERROR, FAILURE, INJECTION, RECOVERY, SNAPSHOT
from harness.runtime import read_jsonl
from store.mongo_store import MongoStore


class FailureController(threading.Thread):
    def __init__(
        self,
        config,
        run_dir: Path,
        store: MongoStore,
        run_id: str,
    ) -> None:
        super().__init__(name="tp3-failure-controller", daemon=True)
        self.config = config
        self.run_dir = Path(run_dir)
        self.store = store
        self.run_id = run_id
        self.logger = JsonlLogger(self.run_dir / "failures.jsonl", actor="failure-controller", run_id=run_id)
        self.snapshot_dir = self.run_dir / "snapshots"
        self.snapshot_dir.mkdir(parents=True, exist_ok=True)
        self.stop_event = threading.Event()
        self.error: Optional[str] = None
        self.mode = os.environ.get("TP3_FAILURE_MODE", "docker").strip().lower()
        hosts = store.member_hosts()
        self.containers = {
            host: os.environ.get(f"TP3_CONTAINER_{index + 1}", f"tp3-mongo{index + 1}")
            for index, host in enumerate(hosts)
        }
        # Modo SSH/systemd para as 3 VMs: cada host do URI é mapeado para o alvo
        # SSH. Por padrão usa o IP privado do próprio host (harness na VPC/VPN);
        # TP3_VM_PUBLIC_IPS permite sobrescrever na mesma ordem do URI.
        self.ssh_user = os.environ.get("TP3_SSH_USER", "ubuntu")
        ssh_key = os.environ.get("TP3_SSH_KEY", "").strip()
        self.ssh_key = os.path.expanduser(ssh_key) if ssh_key else ""
        public_ips = [
            item.strip()
            for item in os.environ.get("TP3_VM_PUBLIC_IPS", "").split(",")
            if item.strip()
        ]
        self.ssh_targets = {
            host: (public_ips[index] if index < len(public_ips) else host.rsplit(":", 1)[0])
            for index, host in enumerate(hosts)
        }
        self._snapshot_seq = 0

    # -- logging / snapshots ---------------------------------------------
    def _record(self, event: str, **fields: Any) -> None:
        self.logger.log(event, **fields)

    def snapshot(self, label: str) -> dict:
        self._snapshot_seq += 1
        data = self.store.snapshot_all()
        path = self.snapshot_dir / f"{self._snapshot_seq:02d}-{label}.json"
        path.write_text(json.dumps(data, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
        self._record(
            SNAPSHOT,
            label=label,
            path=str(path),
            primaries=data.get("primaries"),
            states=data.get("states"),
        )
        return data

    # -- Docker -----------------------------------------------------------
    def _docker(self, *args: str, timeout: float = 30.0) -> dict:
        command = ["docker", *args]
        try:
            result = subprocess.run(
                command,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
            return {
                "command": " ".join(command),
                "returncode": result.returncode,
                "stdout": result.stdout.strip(),
                "stderr": result.stderr.strip(),
            }
        except (OSError, subprocess.SubprocessError) as exc:
            return {
                "command": " ".join(command),
                "returncode": -1,
                "stdout": "",
                "stderr": f"{type(exc).__name__}: {exc}",
            }

    def _container(self, host: str) -> str:
        if host not in self.containers:
            raise RuntimeError(f"host sem container mapeado: {host}")
        return self.containers[host]

    # -- SSH/systemd (VMs) ------------------------------------------------
    @property
    def _uses_ssh(self) -> bool:
        return self.mode in ("ssh", "systemd", "vm")

    def _ssh(self, host: str, remote_command: str, timeout: float = 30.0) -> dict:
        target = self.ssh_targets.get(host)
        if not target:
            raise RuntimeError(f"host sem alvo SSH mapeado: {host}")
        command = [
            "ssh",
            "-o", "BatchMode=yes",
            "-o", "ConnectTimeout=6",
            "-o", "StrictHostKeyChecking=accept-new",
        ]
        if self.ssh_key:
            command += ["-i", self.ssh_key, "-o", "IdentitiesOnly=yes"]
        command += [f"{self.ssh_user}@{target}", remote_command]
        try:
            result = subprocess.run(
                command,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
            return {
                "transport": "ssh",
                "target": f"{self.ssh_user}@{target}",
                "command": " ".join(command),
                "returncode": result.returncode,
                "stdout": result.stdout.strip(),
                "stderr": result.stderr.strip(),
            }
        except (OSError, subprocess.SubprocessError) as exc:
            return {
                "transport": "ssh",
                "target": f"{self.ssh_user}@{target}",
                "command": " ".join(command),
                "returncode": -1,
                "stdout": "",
                "stderr": f"{type(exc).__name__}: {exc}",
            }

    def _docker_result(self, host: str, *args: str, timeout: float = 30.0) -> dict:
        result = self._docker(*args, timeout=timeout)
        result["container"] = self._container(host)
        return result

    def _host_action(
        self,
        host: str,
        action: str,
        event: str,
        docker_args: tuple[str, ...],
        remote_command: str,
        *,
        timeout: float = 30.0,
    ) -> dict:
        if self._uses_ssh:
            result = self._ssh(host, remote_command, timeout=timeout)
        else:
            result = self._docker_result(host, *docker_args, timeout=timeout)
        self._record(event, action=action, host=host, **result)
        return result

    def kill_host(self, host: str) -> dict:
        return self._host_action(
            host, "kill", FAILURE, ("kill", "--signal=SIGKILL", self._container(host)),
            "sudo systemctl kill -s SIGKILL mongod",
        )

    def stop_host(self, host: str) -> dict:
        return self._host_action(
            host, "stop", FAILURE, ("stop", "-t", "1", self._container(host)),
            "sudo systemctl stop mongod", timeout=20.0,
        )

    def start_host(self, host: str) -> dict:
        return self._host_action(
            host, "start", RECOVERY, ("start", self._container(host)),
            "sudo systemctl reset-failed mongod >/dev/null 2>&1 || true; "
            "sudo systemctl start mongod",
            timeout=30.0,
        )

    def pause_host(self, host: str) -> dict:
        return self._host_action(
            host, "pause", FAILURE, ("pause", self._container(host)),
            "sudo systemctl kill -s SIGSTOP mongod",
        )

    def unpause_host(self, host: str) -> dict:
        return self._host_action(
            host, "unpause", RECOVERY, ("unpause", self._container(host)),
            "sudo systemctl kill -s SIGCONT mongod",
        )

    # -- failpoints -------------------------------------------------------
    def _direct_client(self, host: str) -> MongoClient:
        return MongoClient(
            f"mongodb://{host}/?directConnection=true",
            serverSelectionTimeoutMS=2500,
            connectTimeoutMS=1500,
            socketTimeoutMS=5000,
        )

    def configure_failpoint(self, host: str, name: str, data: Optional[dict] = None, mode: Any = "always") -> dict:
        client = self._direct_client(host)
        try:
            command: dict[str, Any] = {"configureFailPoint": name, "mode": mode}
            if data:
                command["data"] = data
            result = client.admin.command(command)
            self._record(INJECTION, action="configure_failpoint", host=host, name=name, mode=mode, result=result)
            return {"ok": True, "result": result}
        except PyMongoError as exc:
            detail = f"{type(exc).__name__}: {exc}"
            self._record(INJECTION, action="configure_failpoint", host=host, name=name, ok=False, error=detail)
            return {"ok": False, "error": detail}
        finally:
            client.close()

    def clear_failpoint(self, host: str, name: str) -> dict:
        client = self._direct_client(host)
        try:
            result = client.admin.command({"configureFailPoint": name, "mode": "off"})
            self._record(INJECTION, action="clear_failpoint", host=host, name=name, result=result)
            return {"ok": True, "result": result}
        except PyMongoError as exc:
            detail = f"{type(exc).__name__}: {exc}"
            self._record(INJECTION, action="clear_failpoint", host=host, name=name, ok=False, error=detail)
            return {"ok": False, "error": detail}
        finally:
            client.close()

    # -- esperas ----------------------------------------------------------
    def _client_events(self, event: str) -> int:
        total = 0
        for path in sorted(self.run_dir.glob("client-*.jsonl")):
            total += sum(1 for record in read_jsonl(path) if record.get("event") == event)
        return total

    def _node_events(self, event: str) -> int:
        total = 0
        for path in sorted(self.run_dir.glob("node-*.jsonl")):
            total += sum(1 for record in read_jsonl(path) if record.get("event") == event)
        return total

    def wait_requests(self, minimum: int, timeout: float = 120.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and not self.stop_event.is_set():
            if self._client_events("COMMITTED") >= minimum:
                return True
            time.sleep(0.05)
        return False

    def wait_idle(self, settle_s: float = 0.5, timeout: float = 30.0) -> bool:
        """Espera o número de STORE_RESULT parar de mudar (sem escrita em voo)."""
        deadline = time.monotonic() + timeout
        last = self._node_events("STORE_RESULT")
        stable_since = time.monotonic()
        while time.monotonic() < deadline and not self.stop_event.is_set():
            time.sleep(0.05)
            current = self._node_events("STORE_RESULT")
            if current != last:
                last = current
                stable_since = time.monotonic()
            elif time.monotonic() - stable_since >= settle_s:
                return True
        return False

    def wait_new_event(self, event: str, baseline: int, timeout: float = 60.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and not self.stop_event.is_set():
            if self._node_events(event) > baseline:
                return True
            time.sleep(0.02)
        return False

    def primary_host(self) -> Optional[str]:
        info = self.store.primary_info(max_age_s=0)
        return info.get("primary")

    def secondary_hosts(self) -> list[str]:
        snapshot = self.store.snapshot_all()
        result = []
        for member in snapshot.get("members", []):
            status = member.get("rs_status") or {}
            for item in status.get("members", []):
                if item.get("self") and item.get("stateStr") == "SECONDARY":
                    result.append(member["host"])
        return result

    def wait_primary_change(self, old: Optional[str], timeout: float = 45.0) -> Optional[str]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and not self.stop_event.is_set():
            current = self.primary_host()
            if current and current != old:
                return current
            time.sleep(0.1)
        return None

    def wait_all_members_up(self, timeout: float = 60.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and not self.stop_event.is_set():
            snapshot = self.store.snapshot_all()
            states = snapshot.get("states", [])
            if len(states) >= 3 and all(state.get("error") is None for state in states):
                if any(state.get("stateStr") == "PRIMARY" for state in states):
                    return True
            time.sleep(0.25)
        return False

    def wait_convergence(self, timeout: float = 60.0, label: str = "final") -> dict:
        result = self.store.wait_converged(timeout=timeout)
        self._record(RECOVERY, action="convergence", label=label, **result)
        return result

    # -- roteiro ----------------------------------------------------------
    def _after(self) -> int:
        return int(self.config.failure_value("after_requests", 10))

    def _duration(self) -> float:
        return float(self.config.failure_value("duration_s", 8.0))

    def run(self) -> None:
        try:
            failure_type = self.config.failure_type
            if failure_type == "none":
                return
            after = self._after()
            if not self.wait_requests(after, timeout=120.0):
                raise RuntimeError(f"carga não chegou a {after} COMMITTED antes da falha")
            # Falhas "in flight" precisam de escrita em voo; esperar a fila
            # esvaziar antes de armar o failpoint tornaria o cenário impossível.
            if failure_type not in ("kill_primary_inflight", "pause_primary_kill", "w1_forced_rollback"):
                self.wait_idle(settle_s=0.3, timeout=10.0)
            self.snapshot("before-failure")

            if failure_type == "kill_secondary":
                self._kill_secondary()
            elif failure_type == "kill_primary":
                self._kill_primary()
            elif failure_type == "kill_primary_inflight":
                self._kill_primary_inflight()
            elif failure_type == "pause_secondary":
                self._pause_secondary()
            elif failure_type == "pause_primary_kill":
                self._pause_primary_kill()
            elif failure_type == "quorum_loss":
                self._quorum_loss()
            elif failure_type == "w1_primary_failure":
                self._kill_primary()
            elif failure_type == "w1_forced_rollback":
                self._w1_forced_rollback()
            else:
                raise RuntimeError(f"tipo de falha desconhecido: {failure_type}")
        except Exception as exc:  # noqa: BLE001 - reportar no run
            self.error = f"{type(exc).__name__}: {exc}"
            self._record(ERROR, stage="failure-controller", error=self.error)
        finally:
            try:
                self.snapshot("after-failure")
            except Exception as exc:  # noqa: BLE001
                self._record(ERROR, stage="final-snapshot", error=str(exc))
            self.logger.close()

    def _kill_secondary(self) -> None:
        secondaries = self.secondary_hosts()
        if not secondaries:
            raise RuntimeError("nenhum secundário para matar")
        target = secondaries[0]
        self.kill_host(target)
        time.sleep(self._duration())
        self.snapshot("secondary-down")
        self.start_host(target)
        self.wait_all_members_up(timeout=60.0)
        self.wait_convergence(timeout=60.0, label="secondary-rejoined")

    def _kill_primary(self) -> None:
        old = self.primary_host()
        if not old:
            raise RuntimeError("sem primário antes da falha")
        self.kill_host(old)
        new = self.wait_primary_change(old, timeout=45.0)
        self.snapshot("new-primary")
        if new is None:
            raise RuntimeError("nenhum novo primário após a queda")
        time.sleep(self._duration())
        self.start_host(old)
        self.wait_all_members_up(timeout=60.0)
        self.wait_convergence(timeout=90.0, label="primary-rejoined")

    def _kill_primary_inflight(self) -> None:
        old = self.primary_host()
        if not old:
            raise RuntimeError("sem primário antes da falha")
        baseline = self._node_events("STORE_ATTEMPT")
        failpoint = self.configure_failpoint(
            old,
            "failCommand",
            data={
                "failCommands": ["findAndModify"],
                "blockConnection": True,
                "blockTimeMS": 30000,
            },
            mode={"times": 1},
        )
        if not failpoint.get("ok"):
            raise RuntimeError(f"failCommand indisponível: {failpoint.get('error')}")
        if not self.wait_new_event("STORE_ATTEMPT", baseline, timeout=30.0):
            raise RuntimeError("nenhuma escrita em voo após armar o failpoint")
        self.snapshot("inflight")
        self.kill_host(old)
        self.clear_failpoint(old, "failCommand")
        new = self.wait_primary_change(old, timeout=45.0)
        self.snapshot("new-primary-after-inflight")
        if new is None:
            raise RuntimeError("nenhum novo primário após a queda em voo")
        time.sleep(max(1.0, self._duration() / 2))
        self.start_host(old)
        self.wait_all_members_up(timeout=60.0)
        self.wait_convergence(timeout=90.0, label="inflight-rejoined")

    def _pause_secondary(self) -> None:
        secondaries = self.secondary_hosts()
        if not secondaries:
            raise RuntimeError("nenhum secundário para pausar")
        target = secondaries[0]
        self.pause_host(target)
        time.sleep(self._duration())
        self.snapshot("secondary-paused")
        self.unpause_host(target)
        self.wait_all_members_up(timeout=60.0)
        self.wait_convergence(timeout=60.0, label="secondary-unpaused")

    def _pause_primary_kill(self) -> None:
        old = self.primary_host()
        if not old:
            raise RuntimeError("sem primário antes da falha")
        self.pause_host(old)
        time.sleep(2.0)
        self.snapshot("primary-paused")
        self.kill_host(old)
        new = self.wait_primary_change(old, timeout=45.0)
        self.snapshot("new-primary-after-pause-kill")
        if new is None:
            raise RuntimeError("nenhum novo primário após pause+kill")
        time.sleep(max(1.0, self._duration() / 2))
        self.start_host(old)
        self.wait_all_members_up(timeout=60.0)
        self.wait_convergence(timeout=90.0, label="pause-kill-rejoined")

    def _quorum_loss(self) -> None:
        secondaries = self.secondary_hosts()
        if len(secondaries) < 2:
            raise RuntimeError("quorum_loss exige dois secundários")
        targets = secondaries[:2]
        for target in targets:
            self.stop_host(target)
        self.snapshot("quorum-lost")
        time.sleep(self._duration())
        self.snapshot("quorum-window")
        for target in targets:
            self.start_host(target)
        self.wait_all_members_up(timeout=90.0)
        self.wait_convergence(timeout=90.0, label="quorum-recovered")

    def _w1_forced_rollback(self) -> None:
        """Força um rollback de escritas w:1 confirmadas.

        Não dependemos de um failpoint interno: paramos os dois secundários (sem
        maioria, o primário ainda aceita w:1), deixamos o cliente confirmar
        escritas que só existem no primário, matamos o primário e reiniciamos os
        secundários. Eles elegem um novo primário sem essas escritas; ao voltar,
        o primário antigo faz rollback. O resultado é uma perda observável de
        pedidos que o cliente já tinha recebido como COMMITTED.
        """
        old = self.primary_host()
        if not old:
            raise RuntimeError("sem primário antes da falha")
        secondaries = self.secondary_hosts()
        if len(secondaries) < 2:
            raise RuntimeError("w1_forced_rollback exige dois secundários")
        for target in secondaries:
            self.stop_host(target)
        # Janela em que o primário aceita w:1 sem replicar para ninguém.
        time.sleep(max(1.5, self._duration() / 2))
        self.snapshot("w1-unreplicated")
        self.kill_host(old)
        for target in secondaries:
            self.start_host(target)
        new = self.wait_primary_change(old, timeout=60.0)
        self.snapshot("w1-new-primary")
        if new is None:
            raise RuntimeError("nenhum novo primário após o rollback forçado")
        time.sleep(max(1.0, self._duration() / 2))
        self.start_host(old)
        self.wait_all_members_up(timeout=90.0)
        self.wait_convergence(timeout=90.0, label="w1-rollback-rejoined")
