"""Local worker instances for the generator and validator services.

Each *service* (generator / validator) is a set of identical local instances.
An instance:

* is a single-threaded HTTP server, so it executes at most one call at a time;
* holds at most one loaded rule version at a time;
* serves a call only after loading the *required* version (an instance already
  holding that version reuses it, skipping the reload);
* finishes the in-flight call on the version it started with -- the dispatcher
  never swaps a version under an executing call because it only loads versions
  it is not currently executing on;
* keeps working (with its stale version) if a reload fails: the failed load
  does not affect any call.

Because instances are independent, a slow call occupying one instance does not
block work that the other instance can serve by loading the required version.

The actual artifact/validation logic is exact per (job, version) and therefore
idempotent, which makes re-dispatch after a crash safe.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

# The reload is simulated as a fixed cost; it is the thing the tests observe.
RELOAD_SECONDS = 0.20
# Unforced jobs hold long enough for the drill to roll back while they are
# still mid-flight.  Generous margin so the test is not timing-flaky.
DEFAULT_HOLD_MS = 4000


def choose_hold_ms(val_delay_ms: int) -> int:
    return max(DEFAULT_HOLD_MS, int(val_delay_ms) + 2500)


def _compute(service: str, version: str, payload: Any, attempt: int) -> dict[str, Any]:
    """Deterministic, idempotent work for a given (service, version, payload).

    The version is part of the arithmetic, so the result proves which rule
    version actually ran.  Result is settled on the first attempt; later
    attempts only report how many ran.
    """
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False)
    seed = hashlib.sha256(f"{service}|{version}|{canonical}".encode()).hexdigest()
    out = {
        "service": service,
        "version": version,
        "checksum": seed[:32],
        "attempt": attempt,
    }
    if service == "generator":
        out["artifact"] = {
            "rule_version": version,
            "digest": seed[:24],
            "size": int(seed[24:30], 16) % 10000 + 100,
            "payload": payload,
        }
    else:
        out["ok"] = True
        out["rule_version_check"] = f"verified-under:{version}"
        out["digest"] = seed[:24]
    return out

def _artifact_body(job_id: str, version: str, artifact: dict[str, Any]) -> str:
    return json.dumps(
        {"job_id": job_id, "rule_version": version, "artifact": artifact},
        ensure_ascii=False, indent=2, sort_keys=True,
    )


class WorkerState:
    def __init__(self, service: str, instance: str, artifacts_dir: str,
                 reload_seconds: float, fail_versions: set[str]):
        self.service = service
        self.instance = instance
        self.artifacts_dir = artifacts_dir
        self.reload_seconds = reload_seconds
        self.fail_versions = fail_versions
        self.lock = threading.Lock()
        self.loaded_version: str | None = None
        self.load_count = 0
        self.calls = 0
        self.current_call: str | None = None
        self.sleeping = False
        # Registry of calls this instance has served (or is serving).  A
        # dispatcher that loses its peer can poll this to *adopt* the result
        # of a call still running on this surviving instance instead of
        # re-dispatching the same step (which would execute it twice).
        self._reg_lock = threading.Lock()
        self._records: dict[str, dict[str, Any]] = {}
        self._order: list[str] = []
        self.max_records = 80

    def status(self) -> dict[str, Any]:
        return {
            "instance": self.instance,
            "service": self.service,
            "loaded_version": self.loaded_version,
            "load_count": self.load_count,
            "calls": self.calls,
            "busy": self.current_call is not None,
            "current_call": self.current_call,
            "sleeping": self.sleeping,
        }

    # -- call registry -----------------------------------------------------
    def begin_call(self, step: str, job_id: str, version: str) -> str:
        key = f"{step}:{job_id}"
        record = {
            "key": key, "step": step, "job_id": job_id, "version": version,
            "instance": self.instance, "started_at": time.time(),
            "finished_at": None, "status": "running",
            "body": None, "error": None,
        }
        with self._reg_lock:
            self._records[key] = record
            self._order.append(key)
            while len(self._order) > self.max_records:
                old = self._order.pop(0)
                self._records.pop(old, None)
        return key

    def end_call(self, key: str, status: str, body: dict[str, Any] | None = None,
                 error: str | None = None) -> None:
        with self._reg_lock:
            record = self._records.get(key)
            if record is None:
                return
            record["status"] = status  # done | error
            record["finished_at"] = time.time()
            if body is not None:
                record["body"] = body
            if error is not None:
                record["error"] = error

    def call_records(self, job_id: str | None = None,
                     step: str | None = None) -> list[dict[str, Any]]:
        with self._reg_lock:
            records = [dict(self._records[k]) for k in self._order
                       if k in self._records]
        if job_id:
            records = [r for r in records if r["job_id"] == job_id]
        if step:
            records = [r for r in records if r["step"] == step]
        return records


class Handler(BaseHTTPRequestHandler):
    server_version = "artifact-worker"
    state: WorkerState  # set by make_server

    def log_message(self, fmt, *args):  # quiet
        pass

    def _send(self, code: int, body: Any) -> bool:
        data = json.dumps(body, ensure_ascii=False).encode()
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return True
        except OSError:
            # The calling dispatcher may have been killed while the call was
            # still running.  The outcome is already recorded in the call
            # registry (and the artifact is atomically on disk), so a broken
            # reply socket must not disturb the worker or its state.
            return False

    def do_GET(self):
        from urllib.parse import parse_qs, urlparse

        parsed = urlparse(self.path)
        if parsed.path == "/health":
            return self._send(200, self.state.status())
        if parsed.path == "/calls":
            q = parse_qs(parsed.query)
            job_id = q.get("job_id", [None])[0]
            step = q.get("step", [None])[0]
            return self._send(200, {"calls": self.state.call_records(job_id, step)})
        self._send(404, {"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        try:
            req = json.loads(raw or b"{}")
        except ValueError:
            return self._send(400, {"error": "bad json"})
        try:
            # The instance executes one call at a time.  The dispatcher already
            # serialises calls, but this server-side lock guarantees the
            # invariant even if two requests arrive concurrently.
            with self.state.lock:
                if self.path == "/load":
                    return self._handle_load(req)
                if self.path == "/generate":
                    return self._handle_generate(req)
                if self.path == "/validate":
                    return self._handle_validate(req)
        except Exception as exc:  # pragma: no cover - defensive
            return self._send(500, {"error": f"{type(exc).__name__}: {exc}"})
        self._send(404, {"error": "not found"})

    # -- load --------------------------------------------------------------
    def _handle_load(self, req):
        st = self.state
        if st.current_call is not None:
            return self._send(409, {"error": "busy executing a call", "call": st.current_call})
        version = req.get("version")
        if version in st.fail_versions:
            return self._send(500, {"error": f"cannot load rule version {version}"})
        if st.loaded_version != version:
            st.sleeping = True
            try:
                time.sleep(st.reload_seconds)
            finally:
                st.sleeping = False
            st.loaded_version = version
            st.load_count += 1
        return self._send(200, st.status())

    # -- generate ----------------------------------------------------------
    def _handle_generate(self, req):
        st = self.state
        job_id = req.get("job_id", "?")
        version = req.get("version")
        st.current_call = f"generate:{job_id}"
        key = st.begin_call("generation", job_id, version)
        try:
            if st.loaded_version != version:
                err = (f"version mismatch: loaded {st.loaded_version!r}, "
                       f"required {version!r} -- dispatcher must load first")
                st.end_call(key, "error", error=err)
                return self._send(409, {"error": err})
            st.calls += 1
            if req.get("fail"):
                err = "generation forced failure"
                st.end_call(key, "error", error=err)
                return self._send(500, {"error": err})
            payload = req.get("payload")
            attempt = int(req.get("attempt", 1))
            time.sleep(max(0, int(req.get("delay_ms", 0))) / 1000.0)
            result = _compute("generator", version, payload, attempt)
            body = _artifact_body(job_id, version, result["artifact"])
            os.makedirs(st.artifacts_dir, exist_ok=True)
            path = os.path.join(st.artifacts_dir, f"{job_id}.json")
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write(body)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, path)
            resp = {
                "instance": st.instance, "service": st.service,
                "version": version, "load_count": st.load_count,
                "artifact_path": path, "result": result,
            }
            # Record the settled outcome BEFORE replying: if the dispatcher is
            # gone the survivor can adopt this exact result from /calls.
            st.end_call(key, "done", body=resp)
            return self._send(200, resp)
        except Exception as exc:
            st.end_call(key, "error", error=f"{type(exc).__name__}: {exc}")
            raise
        finally:
            st.current_call = None

    # -- validate ----------------------------------------------------------
    def _handle_validate(self, req):
        st = self.state
        job_id = req.get("job_id", "?")
        version = req.get("version")
        st.current_call = f"validate:{job_id}"
        key = st.begin_call("validation", job_id, version)
        try:
            if st.loaded_version != version:
                err = (f"version mismatch: loaded {st.loaded_version!r}, "
                       f"required {version!r} -- dispatcher must load first")
                st.end_call(key, "error", error=err)
                return self._send(409, {"error": err})
            st.calls += 1
            if req.get("fail"):
                err = "validation forced failure"
                st.end_call(key, "error", error=err)
                return self._send(500, {"error": err})
            artifact_path = req.get("artifact_path")
            with open(artifact_path, "r", encoding="utf-8") as fh:
                artifact = json.load(fh)
            if artifact.get("rule_version") != version:
                err = (f"artifact was generated under {artifact.get('rule_version')!r}, "
                       f"bound version is {version!r}")
                st.end_call(key, "error", error=err)
                return self._send(422, {"error": err})
            payload = req.get("payload")
            attempt = int(req.get("attempt", 1))
            time.sleep(max(0, int(req.get("delay_ms", 0))) / 1000.0)
            result = _compute("validator", version, payload, attempt)
            result["artifact_digest"] = artifact["artifact"]["digest"]
            resp = {
                "instance": st.instance, "service": st.service,
                "version": version, "load_count": st.load_count,
                "result": result,
            }
            st.end_call(key, "done", body=resp)
            return self._send(200, resp)
        except Exception as exc:
            st.end_call(key, "error", error=f"{type(exc).__name__}: {exc}")
            raise
        finally:
            st.current_call = None


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def make_server(service: str, instance: str, port: int, artifacts_dir: str,
                reload_seconds: float = RELOAD_SECONDS,
                fail_versions: set[str] | None = None) -> Server:
    state = WorkerState(service, instance, artifacts_dir, reload_seconds,
                        fail_versions or set())
    handler = type(f"Handler_{service}_{instance}", (Handler,), {"state": state})
    httpd = Server(("127.0.0.1", port), handler)
    httpd.state = state  # type: ignore[attr-defined]
    return httpd


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="artifact platform worker instance")
    ap.add_argument("--service", required=True, choices=["generator", "validator"])
    ap.add_argument("--instance", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--artifacts-dir", required=True)
    ap.add_argument("--reload-seconds", type=float, default=RELOAD_SECONDS)
    ap.add_argument("--fail-version", action="append", default=[])
    args = ap.parse_args(argv)
    httpd = make_server(args.service, args.instance, args.port, args.artifacts_dir,
                        args.reload_seconds, set(args.fail_version))
    print(json.dumps({"ready": True, "pid": os.getpid(), **httpd.state.status()}), flush=True)
    try:
        httpd.serve_forever(poll_interval=0.05)
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
