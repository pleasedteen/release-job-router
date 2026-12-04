"""Process lifecycle helpers for the local lab (used by the drill and by hand)."""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PKG = os.path.join(ROOT, "artifact_platform")


def _http(method: str, url: str, body: dict | None = None, timeout: float = 5.0) -> dict:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read() or b"{}")


def http_call(port: int, method: str, path: str, body: dict | None = None,
              timeout: float = 30.0) -> dict:
    return _http(method, f"http://127.0.0.1:{port}{path}", body, timeout)


@dataclass
class Proc:
    name: str
    argv: list[str]
    log_path: str
    proc: subprocess.Popen | None = None
    _log_fh: Any = field(default=None, repr=False)

    def start(self) -> None:
        os.makedirs(os.path.dirname(self.log_path), exist_ok=True)
        self._log_fh = open(self.log_path, "a", buffering=1, encoding="utf-8")
        self._log_fh.write(f"\n===== start {time.time():.3f} =====\n")
        self.proc = subprocess.Popen(
            self.argv, stdout=self._log_fh, stderr=subprocess.STDOUT, cwd=ROOT,
            start_new_session=True,
        )

    def stop(self, timeout: float = 5.0) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            try:
                self.proc.send_signal(signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=timeout)
        self.proc = None
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    @property
    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None


class Lab:
    def __init__(self, config_path: str, run_dir: str):
        self.config_path = os.path.abspath(config_path)
        with open(self.config_path, encoding="utf-8") as fh:
            self.config = json.load(fh)
        self.run_dir = os.path.abspath(run_dir)
        os.makedirs(self.run_dir, exist_ok=True)
        self.logs = os.path.join(self.run_dir, "logs")
        self.artifacts = os.path.join(self.run_dir, "artifacts")
        self.db_path = os.path.join(self.run_dir, "platform.db")
        os.makedirs(self.artifacts, exist_ok=True)
        self.procs: dict[str, Proc] = {}
        self.dispatcher_proc: Proc | None = None

    @property
    def api_port(self) -> int:
        return int(self.config["api_port"])

    def entrypoints(self) -> list[dict[str, Any]]:
        return list(self.config["entrypoints"])

    def instances(self, service: str | None = None) -> list[dict[str, Any]]:
        return [i for i in self.config["instances"]
                if service is None or i["service"] == service]

    # -- process start/stop -----------------------------------------------
    def start_instances(self, service: str | None = None, reset: bool = False) -> None:
        if reset:
            self.reset_state()
        for inst in self.instances(service):
            proc = Proc(
                name=inst["key"],
                argv=[sys.executable, "-m", "artifact_platform.worker_server",
                      "--service", inst["service"], "--instance", inst["key"],
                      "--port", str(inst["port"]), "--artifacts-dir", self.artifacts,
                      *sum([["--fail-version", v] for v in inst.get("fail_versions", [])], [])],
                log_path=os.path.join(self.logs, f"{inst['key']}.log"),
            )
            proc.start()
            self.procs[inst["key"]] = proc
        self._wait_ready([f"http://127.0.0.1:{i['port']}/health"
                          for i in self.config["instances"]
                          if service is None or i["service"] == service])

    def start_dispatcher(self, reset: bool = False) -> None:
        if reset:
            self.reset_state()
        self.dispatcher_proc = Proc(
            name="dispatcher",
            argv=[sys.executable, "-m", "artifact_platform.dispatcher",
                  "--config", self.config_path, "--db", self.db_path,
                  "--api-port", str(self.api_port),
                  "--threads", str(self.config.get("dispatcher_threads", 3))],
            log_path=os.path.join(self.logs, "dispatcher.log"),
        )
        self.dispatcher_proc.start()
        self._wait_ready([f"http://127.0.0.1:{self.api_port}/health"])

    def stop_dispatcher(self) -> None:
        if self.dispatcher_proc:
            self.dispatcher_proc.stop()
            self.dispatcher_proc = None

    def stop_all(self) -> None:
        self.stop_dispatcher()
        for proc in self.procs.values():
            proc.stop()
        self.procs.clear()

    def reset_state(self) -> None:
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(self.db_path + suffix)
            except FileNotFoundError:
                pass
        shutil.rmtree(self.artifacts, ignore_errors=True)
        os.makedirs(self.artifacts, exist_ok=True)

    def _wait_ready(self, urls: list[str], timeout: float = 20.0) -> None:
        deadline = time.time() + timeout
        pending = list(urls)
        while pending:
            if time.time() > deadline:
                raise TimeoutError(f"services not ready: {pending}; see {self.logs}")
            for url in list(pending):
                try:
                    _http("GET", url, timeout=2.0)
                    pending.remove(url)
                except (urllib.error.URLError, OSError, TimeoutError):
                    pass
            if pending:
                time.sleep(0.1)

    # -- convenience API ---------------------------------------------------
    def api(self, method: str, path: str, body: dict | None = None,
            timeout: float = 30.0) -> dict:
        return http_call(self.api_port, method, path, body, timeout)

    def accept(self, entrypoint_id: str, payload: dict | None = None,
               gen_delay_ms: int = 0, val_delay_ms: int = 0, hold_ms: int = -1,
               validation_not_before: float | None = None) -> dict:
        body: dict[str, Any] = {
            "entrypoint_id": entrypoint_id,
            "payload": payload or {},
            "gen_delay_ms": gen_delay_ms,
            "val_delay_ms": val_delay_ms,
            "hold_ms": hold_ms,
        }
        if validation_not_before is not None:
            body["validation_not_before"] = validation_not_before
        return self.api("POST", "/jobs", body)

    def status(self) -> dict:
        return self.api("GET", "/status")

    def release(self, target_version: str, entrypoints: list[str],
                batch_size: int = 2, note: str | None = None) -> dict:
        return self.api("POST", "/release", {
            "target_version": target_version, "entrypoints": entrypoints,
            "batch_size": batch_size, "note": note,
        })

    def round_action(self, round_id: int, action: str) -> dict:
        return self.api("POST", f"/release/{round_id}", {"action": action})

    def wait_job(self, job_id: str, timeout: float = 60.0,
                 statuses: tuple[str, ...] = ("completed", "failed")) -> dict:
        deadline = time.time() + timeout
        while time.time() < deadline:
            job = self.api("GET", f"/jobs/{job_id}")["job"]
            if job and job["status"] in statuses:
                return job
            time.sleep(0.1)
        raise TimeoutError(f"job {job_id} did not reach {statuses}; last={job}")

    def current_versions(self) -> dict[str, str]:
        return {e["id"]: e["current_version"] for e in self.api("GET", "/entrypoints")["entrypoints"]}
