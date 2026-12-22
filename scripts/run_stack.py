"""Run the whole LabTwin pipeline against a broker (start one with `npm run broker:up`).

    planner ─┐                ┌─ lake consumer ─▶ lake/ ─▶ API (http://localhost:8000/docs)
    scheduler┤                │
    rig ─────┼── Redpanda ────┤
    gate ────┘                └─ (API publishes campaign requests to the broker)

Each part is a separate process that talks to the others only through the broker.
A part that dies is restarted, like a container with restart: always.

Usage: python scripts/run_stack.py [--prefix ""] [--data stack-data] [--port 8000]
"""
from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SERVICES = ("scheduler", "rig", "gate", "planner")


class Stack:
    def __init__(self, prefix: str = "", data: str | Path = "stack-data", port: int = 8000, bootstrap: str | None = None):
        self.prefix, self.data, self.port = prefix, Path(data).resolve(), port
        self.bootstrap = bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
        self.procs: dict[str, subprocess.Popen] = {}
        self.restarts: dict[str, int] = {}
        (self.data / "logs").mkdir(parents=True, exist_ok=True)

    @property
    def env(self):
        return {**os.environ, "KAFKA_BOOTSTRAP": self.bootstrap, "TOPIC_PREFIX": self.prefix,
                "ARTIFACT_DIR": str(self.data / "artifacts"), "LAKE_DIR": str(self.data / "lake"),
                "PYTHONPATH": os.pathsep.join([str(ROOT / "api"), str(ROOT / "lakehouse")])}

    def command(self, name):
        if name in SERVICES:
            return ["node", str(ROOT / "services" / f"{name}.mjs")]
        if name == "lake":
            return [sys.executable, "-m", "labtwin_lake", "consume-kafka", "--bootstrap", self.bootstrap, "--prefix", self.prefix,
                    "--group", f"{self.prefix}labtwin-lake", "--lake", str(self.data / "lake"), "--follow", "--idle-exit", "1e9",
                    "--batch", "5000"]
        if name == "api":
            return [sys.executable, "-m", "uvicorn", "labtwin_api.app:app", "--port", str(self.port), "--log-level", "warning"]
        raise KeyError(name)

    def start(self, name):
        log = open(self.data / "logs" / f"{name}.log", "ab")
        self.procs[name] = subprocess.Popen(self.command(name), cwd=ROOT, env=self.env, stdout=log, stderr=subprocess.STDOUT)
        return self.procs[name]

    def start_all(self):
        for name in (*SERVICES, "lake", "api"):
            self.start(name)

    def kill(self, name):
        """SIGKILL: no shutdown hooks, no flushing; the hardest kind of crash."""
        p = self.procs[name]
        p.send_signal(signal.SIGKILL)
        p.wait()

    def restart(self, name):
        self.restarts[name] = self.restarts.get(name, 0) + 1
        return self.start(name)

    def supervise(self):
        while True:
            for name, p in list(self.procs.items()):
                if p.poll() is not None:
                    print(f"{name} exited with {p.returncode}; restarting", flush=True)
                    time.sleep(1)
                    self.restart(name)
            time.sleep(0.5)

    def stop(self):
        for p in self.procs.values():
            if p.poll() is None:
                p.terminate()
        for p in self.procs.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", default="")
    ap.add_argument("--data", default="stack-data")
    ap.add_argument("--port", type=int, default=8000)
    a = ap.parse_args()
    s = Stack(a.prefix, a.data, a.port)
    s.start_all()
    print(f"LabTwin stack running. API: http://localhost:{a.port}/docs  logs: {s.data / 'logs'}", flush=True)
    try:
        s.supervise()
    except KeyboardInterrupt:
        s.stop()
