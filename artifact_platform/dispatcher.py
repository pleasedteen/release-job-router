"""Dispatcher daemon: owns the job queue, drives generator/validator instances.

Key guarantees:

* A job's bound version is fixed at acceptance (control.accept_job) and every
  step uses exactly that version, regardless of releases/rollbacks that happen
  in between.
* Steps are claimed by a single UPDATE ... WHERE state='pending', so two
  scheduler threads never run the same step twice.
* Before calling an instance the dispatcher checks its health; if the instance
  already holds the required version it is reused with no reload.  An instance
  that is busy or mid-reload is skipped; another instance is tried.
* If no instance is free, the step is released back to pending and retried
  shortly -- no work is lost and slow calls only consume their own instance.

Cancellation: `POST /jobs/{id}/cancel` commits a guarded terminal
'scancelled' transition (CAS against the status a completion would write),
then signals the pinned worker to abort an in-flight slow call.  Every
completion/attempt/release write is status-guarded, so a late call result can
never overwrite the cancel; cancelled steps are reconciled to 'cancelled' and
startup recovery never re-dispatches cancelled jobs.
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

from . import control, db

LEASE_SECONDS = 120.0


class Instance:
    def __init__(self, key: str, service: str, port: int):
        self.key = key
        self.service = service
        self.port = port
        self.base = f"http://127.0.0.1:{port}"
        self.gate = threading.Lock()
        self.last_health: dict[str, Any] | None = None
        self.loads = 0
        self.calls = 0
        self.errors = 0

    def request(self, method: str, path: str, body: dict | None = None,
                timeout: float = 30.0) -> tuple[int, dict[str, Any]]:
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as exc:
            try:
                payload = json.loads(exc.read() or b"{}")
            except ValueError:
                payload = {"error": str(exc)}
            return exc.code, payload

    def health(self) -> dict[str, Any] | None:
        try:
            code, body = self.request("GET", "/health", timeout=3.0)
            if code == 200:
                self.last_health = body
                return body
        except (urllib.error.URLError, OSError, TimeoutError):
            pass
        self.last_health = None
        return None


class Dispatcher:
    def __init__(self, db_path: str, instances: list[Instance],
                 threads: int = 3, poll: float = 0.1):
        self.db_path = db_path
        self.instances = instances
        self.threads = threads
        self.poll = poll
        self.stop = threading.Event()
        self.workers: list[threading.Thread] = []
        self.log_lock = threading.Lock()
        self._last_load_for: dict[str, bool] = {}
        # (service, version) -> set of instance keys that refused to load it.
        self._rejected: dict[tuple[str, str], set[str]] = {}
        self._rejected_lock = threading.Lock()
        # job_id -> Instance currently executing its business call.  Lets the
        # cancel API deliver a fast abort signal to the exact pinned instance.
        self.active_calls: dict[str, Instance] = {}
        self._active_lock = threading.Lock()

    # -- logging -----------------------------------------------------------
    def log(self, msg: str, **fields: Any) -> None:
        entry = {"ts": db.now(), "msg": msg, **fields}
        with self.log_lock:
            print(json.dumps(entry, ensure_ascii=False), flush=True)


    # -- scheduler ---------------------------------------------------------
    def _claim(self, kind: str) -> dict[str, Any] | None:
        t = db.now()
        with db.tx(self.db_path) as conn:
            if kind == "generation":
                row = conn.execute(
                    "SELECT * FROM jobs WHERE generation_state='pending'"
                    " AND status<>'cancelled'"
                    " AND gen_retry_at<=? ORDER BY accepted_at LIMIT 1", (t,)
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM jobs WHERE generation_state='completed'"
                    " AND validation_state='pending' AND status<>'cancelled'"
                    " AND val_retry_at<=?"
                    " AND validation_not_before<=? ORDER BY accepted_at LIMIT 1",
                    (t, t),
                ).fetchone()
            if row is None:
                return None
            # Do not bump attempt counters at claim time: an instance may be
            # busy and the step gets released back to pending without having
            # executed.  _execute increments the counter at the point of the
            # actual call instead.
            state_col = "generation_state" if kind == "generation" else "validation_state"
            conn.execute(
                f"UPDATE jobs SET {state_col}='running', status=?, updated_at=?"
                " WHERE id=?",
                ("generating" if kind == "generation" else "validating",
                 t, row["id"]),
            )
            fresh = conn.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone()
            return dict(fresh)

    def _finish_generation(self, job: dict, instance: Instance, resp_body: dict) -> bool:
        """Commit a generation result.

        The UPDATE is a compare-and-set on the pre-call status 'generating', so
        a cancel transaction that committed first makes rowcount 0 and the late
        result is never published.  Returns True iff this call committed.
        """
        result = resp_body["result"]
        artifact_path = resp_body["artifact_path"]
        with db.tx(self.db_path) as conn:
            cur = conn.execute(
                """UPDATE jobs SET generation_state='completed', gen_version_used=?,
                   gen_instance=?, gen_load_performed=?, artifact_path=?,
                   result=?, gen_lease_until=NULL, status='generated', updated_at=?
                   WHERE id=? AND status='generating'""",
                (resp_body["version"], instance.key,
                 1 if resp_body.get("load_performed") else 0,
                 artifact_path, json.dumps(result), db.now(), job["id"]),
            )
            committed = cur.rowcount == 1
            if committed:
                db.event(conn, "generated", {
                    "job_id": job["id"], "version": resp_body["version"],
                    "instance": instance.key,
                })
        if committed:
            self.log("generated", job_id=job["id"], version=resp_body["version"],
                     instance=instance.key)
        else:
            self.log("generation_commit_lost_race", job_id=job["id"],
                     instance=instance.key)
        return committed

    def _finish_validation(self, job: dict, instance: Instance, resp_body: dict) -> bool:
        """Commit the terminal validation result with the same cancel/complete CAS."""
        result = resp_body["result"]
        with db.tx(self.db_path) as conn:
            row = conn.execute("SELECT result FROM jobs WHERE id=?", (job["id"],)).fetchone()
            generation = db.json_load(row["result"]) if row else None
            cur = conn.execute(
                """UPDATE jobs SET validation_state='completed', val_version_used=?,
                   val_instance=?, val_load_performed=?, result=?, status='completed',
                   val_lease_until=NULL, updated_at=? WHERE id=? AND status='validating'""",
                (resp_body["version"], instance.key,
                 1 if resp_body.get("load_performed") else 0,
                 json.dumps({"generation": generation, "validation": result},
                            ensure_ascii=False),
                 db.now(), job["id"]),
            )
            committed = cur.rowcount == 1
            if committed:
                db.event(conn, "validated", {
                    "job_id": job["id"], "version": resp_body["version"],
                    "instance": instance.key,
                })
        if committed:
            self.log("validated", job_id=job["id"], version=resp_body["version"],
                     instance=instance.key)
        else:
            self.log("validation_commit_lost_race", job_id=job["id"],
                     instance=instance.key)
        return committed

    def _settle_cancelled(self, job: dict, kind: str, instance: Instance | None = None) -> None:
        """Reconcile a step whose call ended after the job was cancelled.

        The cancel transaction already committed the terminal 'cancelled' status;
        the running step state is now flipped to 'cancelled' so the scheduler and
        restart recovery never touch it again.
        """
        col = "gen" if kind == "generation" else "val"
        state_col = "generation_state" if kind == "generation" else "validation_state"
        with db.tx(self.db_path) as conn:
            row = conn.execute("SELECT status FROM jobs WHERE id=?", (job["id"],)).fetchone()
            if row is None or row["status"] != "cancelled":
                self.log("settle_cancel_skip", job_id=job["id"], step=kind,
                         status=row["status"] if row else None)
                return
            conn.execute(
                f"UPDATE jobs SET {state_col}='cancelled', {col}_lease_until=NULL,"
                f" {col}_version_used=COALESCE({col}_version_used, ?),"
                f" {col}_instance=COALESCE({col}_instance, ?),"
                f" updated_at=? WHERE id=? AND {state_col}='running'",
                (job.get("accepted_version"), instance.key if instance else None,
                 db.now(), job["id"]),
            )
            db.event(conn, "job_call_aborted", {
                "job_id": job["id"], "step": kind,
                "instance": instance.key if instance else None,
            })
        self.log("call_settled_after_cancel", job_id=job["id"], step=kind,
                 instance=instance.key if instance else None)

    def _fail(self, job: dict, kind: str, error: str, retryable: bool) -> None:
        # A cancel that committed while the call was in flight owns the terminal
        # state; a late transport/worker failure must not resurrect the job.
        with db.read(self.db_path) as conn:
            cur_status = conn.execute("SELECT status FROM jobs WHERE id=?",
                                      (job["id"],)).fetchone()
        if cur_status is not None and cur_status["status"] == "cancelled":
            self._settle_cancelled(job, kind)
            return
        col = "gen" if kind == "generation" else "val"
        state_col = "generation_state" if kind == "generation" else "validation_state"
        with db.tx(self.db_path) as conn:
            row = conn.execute(f"SELECT {col}_attempts AS a FROM jobs WHERE id=?",
                               (job["id"],)).fetchone()
            attempts = row["a"] if row else 1
            if retryable and attempts < 4:
                conn.execute(
                    f"UPDATE jobs SET {state_col}='pending', {col}_lease_until=NULL,"
                    f" {col}_retry_at=?, status=?, updated_at=? WHERE id=?"
                    " AND status<>'cancelled'",
                    (db.now() + 0.3, "accepted" if kind == "generation" else "generated",
                     db.now(), job["id"]),
                )
            else:
                # Record the version the call was made under even on failure,
                # so the trail always shows what actually ran.
                conn.execute(
                    f"UPDATE jobs SET {state_col}='failed', {col}_lease_until=NULL,"
                    f" {col}_version_used=?, result=?, status='failed', updated_at=?"
                    " WHERE id=? AND status<>'cancelled'",
                    (job["accepted_version"],
                     json.dumps({"error": error}), db.now(), job["id"]),
                )
            db.event(conn, "step_error", {"job_id": job["id"], "step": kind,
                                          "error": error, "retryable": retryable})
        self.log("step_error", job_id=job["id"], step=kind, error=error)

    def _release_claim(self, job: dict, kind: str, reason: str) -> bool:
        """Put a claimed step back to pending (instance busy / load rejected).

        Returns False when the job was cancelled in the meantime and the release
        was suppressed -- the caller must not retry the step.
        """
        col = "gen" if kind == "generation" else "val"
        state_col = "generation_state" if kind == "generation" else "validation_state"
        with db.tx(self.db_path) as conn:
            cur = conn.execute(
                f"UPDATE jobs SET {state_col}='pending', {col}_lease_until=NULL,"
                f" {col}_retry_at=?, status=?, updated_at=? WHERE id=?"
                " AND status<>'cancelled'",
                (db.now() + 0.15,
                 "accepted" if kind == "generation" else "generated",
                 db.now(), job["id"]),
            )
            if cur.rowcount == 0:
                db.event(conn, "claim_release_suppressed",
                         {"job_id": job["id"], "step": kind, "reason": reason})
        if cur.rowcount == 0:
            self._settle_cancelled(job, kind)
            return False
        return True

    def _run_step(self, job: dict, kind: str) -> bool:
        service = "generator" if kind == "generation" else "validator"
        version = job["accepted_version"]
        inst = self._select_and_attach(service, version)
        if inst is None:
            self._release_claim(job, kind, "no idle instance")
            return False
        return self._execute(job, kind, service, version, inst)

    def _select_and_attach(self, service: str, version: str) -> Instance | None:
        """Under the instance gate, pick an instance that is actually free now.

        This is where an executing call pins its instance: the gate is held for
        the whole load+call, so no other step can swap the version underneath.
        """
        candidates = [i for i in self.instances if i.service == service]
        with self._rejected_lock:
            rejected = set(self._rejected.get((service, version), set()))
        healthy: list[tuple[Instance, dict]] = []
        for inst in candidates:
            if inst.key in rejected:
                continue
            h = inst.health()
            if h is None or h.get("busy") or h.get("sleeping"):
                continue
            healthy.append((inst, h))
        healthy.sort(key=lambda pair: 0 if pair[1].get("loaded_version") == version else 1)
        for inst, _ in healthy:
            if inst.gate.acquire(blocking=False):
                return inst
        return None

    def _execute(self, job: dict, kind: str, service: str, version: str,
                 inst: Instance) -> bool:
        registered = False
        try:
            if not self._ensure_version(inst, version):
                inst.errors += 1
                service_keys = [i.key for i in self.instances if i.service == service]
                with self._rejected_lock:
                    rej = self._rejected.setdefault((service, version), set())
                    rej.add(inst.key)
                    everyone = all(k in rej for k in service_keys)
                if everyone:
                    self._fail(job, kind,
                               f"rule version {version} rejected by every {service} instance",
                               retryable=False)
                else:
                    self._release_claim(job, kind, f"load rejected on {inst.key}")
                self.log("load_failed", instance=inst.key, version=version,
                         job_id=job["id"])
                return False
            path = "/generate" if kind == "generation" else "/validate"
            req: dict[str, Any] = {
                "job_id": job["id"], "version": version,
                "payload": json.loads(job["payload"]),
                "attempt": int(job["gen_attempts"] if kind == "generation"
                               else job["val_attempts"]) + 1,
                "delay_ms": int(job["gen_delay_ms"] if kind == "generation"
                                else job["val_delay_ms"]),
            }
            if kind == "validation":
                req["artifact_path"] = job["artifact_path"]
                req["fail"] = bool(json.loads(job["payload"]).get("fail_validation", False))
            else:
                req["fail"] = bool(json.loads(job["payload"]).get("fail_generation", False))
            # Count the attempt and record the started/lease only here, at the
            # moment the instance is actually about to execute the call.  The
            # status guard is the last cancel checkpoint before touching the
            # worker: if a cancel committed while we were selecting/loading,
            # no new call is dispatched and the step is reconciled to cancelled.
            with db.tx(self.db_path) as conn:
                col = "gen" if kind == "generation" else "val"
                state_col = "generation_state" if kind == "generation" else "validation_state"
                cur = conn.execute(
                    f"UPDATE jobs SET {col}_attempts={col}_attempts+1,"
                    f" {col}_started_at=?, {col}_lease_until=?, {state_col}='running',"
                    f" {col}_instance=? WHERE id=? AND status<>'cancelled'",
                    (db.now(), db.now() + LEASE_SECONDS, inst.key, job["id"]),
                )
                if cur.rowcount == 0:
                    db.event(conn, "dispatch_suppressed_cancelled",
                              {"job_id": job["id"], "step": kind, "instance": inst.key})
            if cur.rowcount == 0:
                self._settle_cancelled(job, kind, inst)
                return False
            inst.calls += 1
            with self._active_lock:
                self.active_calls[job["id"]] = inst
                registered = True
            code, body = inst.request("POST", path, req, timeout=120.0)
            if code == 200 and body.get("cancelled"):
                # The worker aborted its slow call at the cancel signal and did
                # not publish a result.  The cancel commit already owns the job.
                self._settle_cancelled(job, kind, inst)
                return True
            if code == 200:
                body["load_performed"] = self._last_load_for.get(inst.key) is True
                if kind == "generation":
                    committed = self._finish_generation(job, inst, body)
                else:
                    committed = self._finish_validation(job, inst, body)
                if not committed:
                    # Cancel beat this completion's commit (CAS lost): settle the
                    # still-'running' step to 'cancelled' and discard the result.
                    self._settle_cancelled(job, kind, inst)
                return True
            self._fail(job, kind, body.get("error", f"http {code}"), retryable=code >= 500)
            return False
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            inst.errors += 1
            self._fail(job, kind, f"instance unreachable: {exc}", retryable=True)
            return False
        finally:
            if registered:
                with self._active_lock:
                    self.active_calls.pop(job["id"], None)
            inst.gate.release()

    def request_cancel(self, job_id: str, reason: str | None = None,
                      by: str = "operator") -> dict[str, Any]:
        """Commit the cancel in SQLite, then best-effort abort the live call.

        The DB transition is the source of truth and happens first; the worker
        signal only makes an in-flight slow call return early so its instance is
        freed before the call's original deadline.  A lost signal is harmless:
        the completion CAS and restart recovery enforce the same terminal state.
        """
        job = control.cancel_job(self.db_path, job_id, reason=reason, by=by)
        with self._active_lock:
            inst = self.active_calls.get(job_id)
        if inst is not None:
            try:
                code, body = inst.request("POST", "/cancel", {"job_id": job_id},
                                          timeout=3.0)
                self.log("cancel_signal", job_id=job_id, instance=inst.key,
                         code=code, matched=body.get("matched"))
            except (urllib.error.URLError, OSError, TimeoutError) as exc:
                self.log("cancel_signal_failed", job_id=job_id,
                         instance=inst.key, error=str(exc))
        return job

    def _ensure_version(self, inst: Instance, version: str) -> bool:
        """Ensure the instance holds `version`, reusing an existing load.

        Returns False when the instance cannot load the version; its previously
        loaded version stays in place, so any earlier behaviour is unaffected.
        """
        # Re-check health under the gate: between the pick and this point the
        # instance may have changed.  An instance that is now busy cannot be
        # used for a new call at all.
        h = inst.health()
        if h is None or h.get("busy"):
            return False
        if h.get("loaded_version") == version:
            self._last_load_for[inst.key] = False
            return True
        t0 = time.time()
        code, body = inst.request("POST", "/load", {"version": version}, timeout=10.0)
        if code != 200:
            inst.errors += 1
            self.log("load_failed", instance=inst.key, version=version,
                     error=body.get("error"))
            return False
        inst.loads += 1
        self._last_load_for[inst.key] = True
        self.log("loaded", instance=inst.key, version=version,
                 seconds=round(time.time() - t0, 3))
        return True

    def _worker(self) -> None:
        while not self.stop.is_set():
            did = False
            for kind in ("generation", "validation"):
                # Avoid claim/release churn when every instance of the service
                # is pinned by an executing call: skip claiming until one frees
                # up.  (Remote-busy instances are filtered in _select_and_attach.)
                service = "generator" if kind == "generation" else "validator"
                if not any(not i.gate.locked() for i in self.instances
                           if i.service == service):
                    continue
                try:
                    job = self._claim(kind)
                except Exception as exc:  # a DB hiccup must not kill the thread
                    self.log("claim_error", error=str(exc))
                    job = None
                if job is not None:
                    did = True
                    try:
                        self._run_step(job, kind)
                    except Exception as exc:
                        self.log("step_crash", job_id=job["id"], step=kind,
                                 error=f"{type(exc).__name__}: {exc}")
                        try:
                            self._release_claim(job, kind, "step crash")
                        except Exception:
                            pass
                    break
            if not did:
                self.stop.wait(self.poll)

    def start(self) -> None:
        db.rewind_incomplete_steps(self.db_path, logger=self.log)
        db.recover_cancelled_steps(self.db_path, logger=self.log)
        for n in range(self.threads):
            t = threading.Thread(target=self._worker, name=f"sched-{n}", daemon=True)
            t.start()
            self.workers.append(t)

    def shutdown(self) -> None:
        self.stop.set()
        for t in self.workers:
            t.join(timeout=2.0)

    def snapshot(self) -> dict[str, Any]:
        from . import control
        data = control.platform_status(self.db_path)
        data["instances"] = []
        for i in self.instances:
            h = i.health()
            data["instances"].append({
                "instance": i.key,
                "service": i.service,
                "port": i.port,
                "reachable": h is not None,
                **(h or {"loaded_version": None, "busy": None, "load_count": None, "calls": None}),
            })
        with db.read(self.db_path) as conn:
            data["events"] = [dict(r) for r in conn.execute(
                "SELECT * FROM events ORDER BY id DESC LIMIT 100")]
        return data


# ---------------------------------------------------------------------------
# HTTP API
# ---------------------------------------------------------------------------

ROUTES = [
    ("GET", r"/health", "health"),
    ("GET", r"/entrypoints", "entrypoints"),
    ("GET", r"/rounds", "rounds"),
    ("GET", r"/jobs", "jobs"),
    ("GET", r"/status", "status"),
    ("GET", r"/events", "events"),
    ("POST", r"/release", "release"),
    ("POST", r"/release/(\d+)", "release_action"),
    ("POST", r"/jobs", "accept"),
    ("POST", r"/jobs/(\w+)/cancel", "job_cancel"),
    ("GET", r"/jobs/(\w+)/artifact", "job_artifact"),
    ("GET", r"/jobs/(\w+)", "job_get"),
]


class ApiHandler(BaseHTTPRequestHandler):
    dispatcher: Dispatcher  # set by factory

    def log_message(self, fmt, *args):
        pass

    def _send(self, code: int, body: Any):
        data = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _route(self, method: str):
        parsed = urlparse(self.path)
        self.query = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        for m, pattern, name in ROUTES:
            if m != method:
                continue
            import re
            match = re.fullmatch(pattern, parsed.path)
            if match:
                return name, match.groups()
        return None, ()

    def _body(self) -> dict:
        n = int(self.headers.get("Content-Length", "0"))
        if not n:
            return {}
        try:
            return json.loads(self.rfile.read(n))
        except ValueError:
            return {}

    def do_GET(self):
        name, args = self._route("GET")
        d = self.dispatcher
        try:
            if name == "health":
                return self._send(200, {"ok": True, "threads": d.threads})
            if name == "entrypoints":
                return self._send(200, {"entrypoints": control.list_entrypoints(d.db_path)})
            if name == "rounds":
                return self._send(200, {"rounds": control.list_rounds(d.db_path),
                                        "detail": control.list_round_details(d.db_path)})
            if name == "jobs":
                return self._send(200, {"jobs": control.list_jobs(d.db_path, self.query)})
            if name == "job_get":
                job = control.get_job(d.db_path, args[0])
                return self._send(200 if job else 404, {"job": job} if job else {"error": "not found"})
            if name == "job_artifact":
                return self._send(200, control.get_job_artifact(d.db_path, args[0]))
            if name == "status":
                return self._send(200, d.snapshot())
            if name == "events":
                with db.read(d.db_path) as conn:
                    rows = [dict(r) for r in conn.execute(
                        "SELECT * FROM events ORDER BY id DESC LIMIT 200")]
                return self._send(200, {"events": rows})
        except control.ControlError as exc:
            return self._send(exc.status, {"error": str(exc)})
        except Exception as exc:  # never drop the connection on a bad request
            return self._send(500, {"error": f"{type(exc).__name__}: {exc}"})
        self._send(404, {"error": "not found"})

    def do_POST(self):
        name, args = self._route("POST")
        d = self.dispatcher
        body = self._body()
        try:
            if name == "release":
                out = control.start_round(
                    d.db_path,
                    target_version=body.get("target_version", ""),
                    entrypoint_ids=body.get("entrypoints", []),
                    batch_size=int(body.get("batch_size", 2)),
                    note=body.get("note"),
                )
                return self._send(201, out)
            if name == "release_action":
                rid = int(args[0])
                action = body.get("action")
                if action == "pause":
                    return self._send(200, control.pause_round(d.db_path, rid))
                if action == "resume":
                    return self._send(200, control.resume_round(d.db_path, rid))
                if action == "next":
                    return self._send(200, control.release_next(d.db_path, rid))
                if action == "rollback":
                    return self._send(200, control.rollback_round(d.db_path, rid))
                return self._send(400, {"error": f"unknown action {action!r}"})
            if name == "accept":
                out = control.accept_job(
                    d.db_path,
                    entrypoint_id=body.get("entrypoint_id", ""),
                    payload=body.get("payload", {}),
                    gen_delay_ms=int(body.get("gen_delay_ms", 0)),
                    val_delay_ms=int(body.get("val_delay_ms", 0)),
                    validation_not_before=body.get("validation_not_before"),
                    hold_ms=int(body.get("hold_ms", -1)),
                )
                return self._send(202, out)
            if name == "job_cancel":
                job = d.request_cancel(
                    args[0],
                    reason=body.get("reason"),
                    by=body.get("by", "operator"),
                )
                return self._send(200, {"ok": True, "cancelled": True, "job": job})
        except control.ControlError as exc:
            return self._send(exc.status, {"error": str(exc)})
        except Exception as exc:  # never drop the connection on a bad request
            return self._send(500, {"error": f"{type(exc).__name__}: {exc}"})
        self._send(404, {"error": "not found"})


def make_api(dispatcher: Dispatcher, port: int) -> ThreadingHTTPServer:
    handler = type("Api", (ApiHandler,), {"dispatcher": dispatcher})
    httpd = ThreadingHTTPServer(("127.0.0.1", port), handler)
    httpd.daemon_threads = True
    httpd.allow_reuse_address = True
    return httpd


def build_instances(config: dict[str, Any]) -> list[Instance]:
    instances = []
    for item in config["instances"]:
        instances.append(Instance(item["key"], item["service"], int(item["port"])))
    return instances


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="artifact platform dispatcher")
    ap.add_argument("--config", required=True)
    ap.add_argument("--db", required=True)
    ap.add_argument("--api-port", type=int, required=True)
    ap.add_argument("--threads", type=int, default=3)
    args = ap.parse_args(argv)
    with open(args.config, "r", encoding="utf-8") as fh:
        config = json.load(fh)
    db.init_db(args.db, config["entrypoints"])
    dispatcher = Dispatcher(args.db, build_instances(config), threads=args.threads)
    api = make_api(dispatcher, args.api_port)
    dispatcher.start()
    threading.Thread(target=api.serve_forever, kwargs={"poll_interval": 0.05},
                     daemon=True).start()
    print(json.dumps({"ready": True, "pid": os.getpid(), "api_port": args.api_port}), flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        dispatcher.shutdown()
        api.shutdown()
    return 0


if __name__ == "__main__":
    main()
