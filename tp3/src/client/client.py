#!/usr/bin/env python3
"""Cliente de carga do TP3: reenvia o MESMO request_id após timeout/erro."""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Optional

from common.config import rng_for
from common.jsonl_log import JsonlLogger
from common.messages import (
    ATTEMPT,
    CLIENT_READY,
    COMMITTED,
    ERROR,
    GAVE_UP,
    REQUEST,
    START,
)
from common.net import JsonlConnection, connect


class LoadClient:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.client_id = args.client_id
        self.rng = rng_for(args.seed, args.client_id)
        self.logger = JsonlLogger(
            Path(args.log_dir) / f"client-{args.client_id}.jsonl",
            actor=args.client_id,
            run_id=args.run_id,
        )
        self.connection: Optional[JsonlConnection] = None
        self.gave_up = 0

    def _await_start(self) -> None:
        if not self.args.barrier_port:
            return
        barrier = connect(self.args.barrier_host, self.args.barrier_port, timeout=10.0)
        try:
            barrier.send({"type": CLIENT_READY, "client_id": self.client_id})
            response = barrier.recv(timeout=self.args.barrier_timeout)
        finally:
            barrier.close()
        if response is None or response.get("type") != START:
            raise RuntimeError(f"barreira não liberou o início: {response}")

    def _connect(self) -> None:
        if self.connection is not None:
            self.connection.close()
        self.connection = connect(self.args.node_host, self.args.node_port, timeout=10.0)

    def _attempt(self, request_id: str, attempt: int) -> Optional[dict]:
        if self.connection is None:
            self._connect()
        assert self.connection is not None
        self.connection.send({
            "type": REQUEST,
            "client_id": self.client_id,
            "request_id": request_id,
            "sequence": int(request_id.rsplit("-", 1)[-1]),
            "attempt": attempt,
        })
        response = self.connection.recv(timeout=self.args.response_timeout)
        if response is None:
            raise ConnectionError("nó encerrou a conexão")
        if response.get("type") == ERROR:
            raise RuntimeError(str(response.get("error")))
        if response.get("type") != COMMITTED or response.get("request_id") != request_id:
            raise RuntimeError(f"resposta inesperada: {response}")
        return response

    def run(self) -> int:
        self._await_start()
        for sequence in range(1, self.args.requests + 1):
            request_id = f"{self.client_id}-{sequence:04d}"
            self.logger.log(
                REQUEST, client_id=self.client_id, request_id=request_id,
            )
            committed = False
            last_error = ""
            for attempt in range(1, self.args.max_attempts + 1):
                try:
                    response = self._attempt(request_id, attempt)
                except Exception as exc:  # noqa: BLE001 - timeout/erro é resultado desconhecido
                    last_error = f"{type(exc).__name__}: {exc}"
                    self.logger.log(
                        ATTEMPT,
                        client_id=self.client_id,
                        request_id=request_id,
                        attempt=attempt,
                        reason=last_error,
                    )
                    try:
                        if self.connection is not None:
                            self.connection.close()
                    except OSError:
                        pass
                    self.connection = None
                    if attempt < self.args.max_attempts:
                        delay = min(
                            self.args.backoff_max,
                            self.args.backoff_min * (2 ** (attempt - 1)),
                        )
                        delay *= 0.75 + self.rng.random() * 0.5
                        time.sleep(delay)
                    continue

                self.logger.log(
                    COMMITTED,
                    client_id=self.client_id,
                    request_id=request_id,
                    attempts=attempt,
                    store_status=response.get("store_status"),
                    duplicate=response.get("duplicate"),
                    counter=response.get("counter"),
                    version=response.get("version"),
                    primary=response.get("primary"),
                    term=response.get("term"),
                    write_concern=response.get("write_concern"),
                    journal=response.get("journal"),
                    latency_ms=response.get("latency_ms"),
                )
                committed = True
                break

            if not committed:
                self.gave_up += 1
                self.logger.log(
                    GAVE_UP,
                    client_id=self.client_id,
                    request_id=request_id,
                    attempts=self.args.max_attempts,
                    reason=last_error,
                )
            if sequence < self.args.requests:
                time.sleep(self.rng.uniform(self.args.think_min, self.args.think_max))
        if self.connection is not None:
            self.connection.close()
            self.connection = None
        self.logger.close()
        return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Cliente de carga do TP3")
    parser.add_argument("--client-id", required=True)
    parser.add_argument("--node-host", default="127.0.0.1")
    parser.add_argument("--node-port", type=int, required=True)
    parser.add_argument("--requests", type=int, required=True)
    parser.add_argument("--think-min", type=float, default=0.1)
    parser.add_argument("--think-max", type=float, default=0.3)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--log-dir", required=True)
    parser.add_argument("--barrier-host", default="127.0.0.1")
    parser.add_argument("--barrier-port", type=int, default=0)
    parser.add_argument("--barrier-timeout", type=float, default=120.0)
    parser.add_argument("--response-timeout", type=float, default=120.0)
    parser.add_argument("--max-attempts", type=int, default=8)
    parser.add_argument("--backoff-min", type=float, default=0.2)
    parser.add_argument("--backoff-max", type=float, default=5.0)
    return parser


def main(argv: Optional[list] = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return LoadClient(args).run()
    except Exception as exc:  # noqa: BLE001 - cliente termina com erro visível
        print(f"ERRO no cliente {args.client_id}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
