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
        self.current_job_id: str | None = None
        # Set by POST /cancel to ask the in-flight call to abort its delay early.
        # Replaced for every call; /cancel does not take self.lock (the call holds
        # it for its whole duration), so the signal can always be delivered.
        self.cancel_event: threading.Event | None = None
        self.sleeping = False

    def status(self) -> dict[str, Any]:
        cancel_event = self.cancel_event  # snapshot: the call thread may clear it
        return {
            "instance": self.instance,
            "service": self.service,
            "loaded_version": self.loaded_version,
            "load_count": self.load_count,
            "calls": self.calls,
            "busy": self.current_call is not None,
            "current_call": self.current_call,
            "current_job_id": self.current_job_id,
            "cancel_requested": cancel_event is not None and cancel_event.is_set(),
            "sleeping": self.sleeping,
        }


def _interruptible_sleep(event: threading.Event | None, seconds: float) -> bool:
    """Sleep for `seconds` unless `event` is set.  Returns True if cancelled."""
    if seconds <= 0:
        return event is not None and event.is_set()
    if event is None:
        time.sleep(seconds)
        return False
    return event.wait(timeout=seconds)


class Handler(BaseHTTPRequestHandler):
    server_version = "artifact-worker"
    state: WorkerState  # set by make_server

    def log_message(self, fmt, *args):  # quiet
        pass

    def _send(self, code: int, body: Any) -> None:
        data = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            return self._send(200, self.state.status())
        self._send(404, {"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        try:
            req = json.loads(raw or b"{}")
        except ValueError:
            return self._send(400, {"error": "bad json"})
        try:
            # Cancel is delivered on its own connection/thread and must never
            # queue behind the lock held by the slow call it is meant to abort.
            if self.path == "/cancel":
                return self._handle_cancel(req)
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

    # -- cancel ------------------------------------------------------------
    def _handle_cancel(self, req):
        st = self.state
        job_id = req.get("job_id")
        event = st.cancel_event  # keep the event alive if the call ends now
        matched = False
        if event is not None and (
            not job_id or st.current_job_id in (None, job_id)
        ):
            event.set()
            matched = True
        return self._send(200, {
            "ok": True,
            "matched": matched,
            "job_id": st.current_job_id,
            "busy": st.current_call is not None,
        })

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
        cancel_event = threading.Event()
        st.cancel_event = cancel_event
        st.current_job_id = job_id
        st.current_call = f"generate:{job_id}"
        try:
            if st.loaded_version != version:
                return self._send(409, {"error": (
                    f"version mismatch: loaded {st.loaded_version!r}, "
                    f"required {version!r} -- dispatcher must load first")})
            st.calls += 1
            if req.get("fail"):
                return self._send(500, {"error": "generation forced failure"})
            payload = req.get("payload")
            attempt = int(req.get("attempt", 1))
            delay_s = max(0, int(req.get("delay_ms", 0))) / 1000.0
            if _interruptible_sleep(cancel_event, delay_s):
                # Cancel landed during the slow phase: abort before any artifact
                # is computed or published.  The dispatcher treats this as a
                # cancelled call and never commits a result for the job.
                return self._send(200, {
                    "cancelled": True, "job_id": job_id,
                    "instance": st.instance, "service": st.service,
                })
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
            return self._send(200, {
                "instance": st.instance, "service": st.service,
                "version": version, "load_count": st.load_count,
                "artifact_path": path, "result": result,
            })
        finally:
            st.current_call = None
            st.current_job_id = None
            st.cancel_event = None

    # -- validate ----------------------------------------------------------
    def _handle_validate(self, req):
        st = self.state
        job_id = req.get("job_id", "?")
        version = req.get("version")
        cancel_event = threading.Event()
        st.cancel_event = cancel_event
        st.current_job_id = job_id
        st.current_call = f"validate:{job_id}"
        try:
            if st.loaded_version != version:
                return self._send(409, {"error": (
                    f"version mismatch: loaded {st.loaded_version!r}, "
                    f"required {version!r} -- dispatcher must load first")})
            st.calls += 1
            if req.get("fail"):
                return self._send(500, {"error": "validation forced failure"})
            artifact_path = req.get("artifact_path")
            with open(artifact_path, "r", encoding="utf-8") as fh:
                artifact = json.load(fh)
            if artifact.get("rule_version") != version:
                return self._send(422, {"error": (
                    f"artifact was generated under {artifact.get('rule_version')!r}, "
                    f"bound version is {version!r}")})
            payload = req.get("payload")
            attempt = int(req.get("attempt", 1))
            delay_s = max(0, int(req.get("delay_ms", 0))) / 1000.0
            if _interruptible_sleep(cancel_event, delay_s):
                return self._send(200, {
                    "cancelled": True, "job_id": job_id,
                    "instance": st.instance, "service": st.service,
                })
            result = _compute("validator", version, payload, attempt)
            result["artifact_digest"] = artifact["artifact"]["digest"]
            return self._send(200, {
                "instance": st.instance, "service": st.service,
                "version": version, "load_count": st.load_count,
                "result": result,
            })
        finally:
            st.current_call = None
            st.current_job_id = None
            st.cancel_event = None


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
