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
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from urllib.parse import parse_qs, quote, urlparse

from . import control, db

LEASE_SECONDS = 120.0
HEARTBEAT_INTERVAL = 1.0
STALE_SECONDS = 3.0
REAPER_INTERVAL = 0.5
INSTANCE_LOST_GRACE = 1.0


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

    def call_records(self, job_id: str | None = None,
                     step: str | None = None) -> list[dict[str, Any]] | None:
        """Fetch the worker's call registry. None when the instance is unreachable."""
        query = []
        if job_id:
            query.append(f"job_id={quote(job_id)}")
        if step:
            query.append(f"step={quote(step)}")
        path = "/calls" + ("?" + "&".join(query) if query else "")
        try:
            code, body = self.request("GET", path, timeout=5.0)
        except (urllib.error.URLError, OSError, TimeoutError):
            return None
        if code != 200:
            return None
        return body.get("calls", [])


# ---------------------------------------------------------------------------
# Guarded result committers
#
# Every result confirmation goes through a compare-and-set UPDATE that only
# wins while the step is still 'running'.  Exactly one caller (the original
# dispatcher's HTTP return, or a peer reaper adopting the worker registry
# record) can confirm a step; a late response from an old/dead call hits zero
# rows and is recorded as 'late_result_ignored' instead of overwriting the
# confirmed state or the merged result.  Artifact files themselves are written
# atomically by the worker under a per-job path and are pure functions of
# (job, bound version, payload), so a duplicate write is byte-identical.
# ---------------------------------------------------------------------------

def commit_generation_result(
    db_path: str, job_id: str, *, version: str, instance_key: str,
    load_performed: bool, artifact_path: str, result: dict[str, Any],
    dispatcher_id: str, adopted: bool = False,
) -> bool:
    with db.tx(db_path) as conn:
        cur = conn.execute(
            """UPDATE jobs SET generation_state='completed', gen_version_used=?,
                   gen_instance=?, gen_load_performed=?, artifact_path=?,
                   result=?, gen_lease_until=NULL, status='generated',
                   updated_at=?
               WHERE id=? AND generation_state='running'""",
            (version, instance_key, 1 if load_performed else 0, artifact_path,
             json.dumps(result, ensure_ascii=False), db.now(), job_id),
        )
        if cur.rowcount != 1:
            db.event(conn, "late_result_ignored", {
                "job_id": job_id, "step": "generation", "version": version,
                "instance": instance_key, "caller": dispatcher_id,
                "adopted": adopted,
            })
            return False
        db.event(conn, "generated", {
            "job_id": job_id, "version": version, "instance": instance_key,
            "dispatcher": dispatcher_id, "adopted": adopted,
        })
        if adopted:
            db.event(conn, "step_adopted", {
                "job_id": job_id, "step": "generation", "version": version,
                "instance": instance_key, "adopter": dispatcher_id,
            })
        return True


def commit_validation_result(
    db_path: str, job_id: str, *, version: str, instance_key: str,
    load_performed: bool, validation_result: dict[str, Any],
    dispatcher_id: str, adopted: bool = False,
) -> bool:
    with db.tx(db_path) as conn:
        row = conn.execute("SELECT result FROM jobs WHERE id=?", (job_id,)).fetchone()
        generation = db.json_load(row["result"]) if row else None
        merged = {"generation": generation, "validation": validation_result}
        cur = conn.execute(
            """UPDATE jobs SET validation_state='completed', val_version_used=?,
                   val_instance=?, val_load_performed=?, result=?,
                   val_lease_until=NULL, status='completed', updated_at=?
               WHERE id=? AND validation_state='running'""",
            (version, instance_key, 1 if load_performed else 0,
             json.dumps(merged, ensure_ascii=False), db.now(), job_id),
        )
        if cur.rowcount != 1:
            db.event(conn, "late_result_ignored", {
                "job_id": job_id, "step": "validation", "version": version,
                "instance": instance_key, "caller": dispatcher_id,
                "adopted": adopted,
            })
            return False
        db.event(conn, "validated", {
            "job_id": job_id, "version": version, "instance": instance_key,
            "dispatcher": dispatcher_id, "adopted": adopted,
        })
        if adopted:
            db.event(conn, "step_adopted", {
                "job_id": job_id, "step": "validation", "version": version,
                "instance": instance_key, "adopter": dispatcher_id,
            })
        return True


class Dispatcher:
    def __init__(self, db_path: str, instances: list[Instance],
                 threads: int = 3, poll: float = 0.1,
                 dispatcher_id: str | None = None, api_port: int | None = None,
                 stale_seconds: float = STALE_SECONDS):
        self.db_path = db_path
        self.instances = instances
        self.threads = threads
        self.poll = poll
        # Stable identity shared with the dispatchers registry.  Two scheduler
        # processes against one DB must use distinct ids (the lab passes
        # --name ha-a / ha-b); a restart of the same named process reuses it.
        self.dispatcher_id = dispatcher_id or f"dispatcher-{os.getpid()}"
        self.api_port = api_port
        self.stale_seconds = stale_seconds
        self.stop = threading.Event()
        self.workers: list[threading.Thread] = []
        self.reaper_thread: threading.Thread | None = None
        self.heartbeat_thread: threading.Thread | None = None
        self.log_lock = threading.Lock()
        self._last_load_for: dict[str, bool] = {}
        # (service, version) -> set of instance keys that refused to load it.
        self._rejected: dict[tuple[str, str], set[str]] = {}
        self._rejected_lock = threading.Lock()
        # Steps this process has claimed and is currently driving.  The reaper
        # uses this to tell its own live calls apart from rows left by a
        # previous incarnation of the same dispatcher id.
        self._inflight: set[tuple[str, str]] = set()
        self._inflight_lock = threading.Lock()
        # (step, job_id) -> first time an orphaned step's instance looked gone.
        self._lost_since: dict[tuple[str, str], float] = {}

    # -- logging -----------------------------------------------------------
    def log(self, msg: str, **fields: Any) -> None:
        entry = {"ts": db.now(), "msg": msg, "dispatcher": self.dispatcher_id,
                 "pid": os.getpid(), **fields}
        with self.log_lock:
            print(json.dumps(entry, ensure_ascii=False), flush=True)

    def _mark_inflight(self, kind: str, job_id: str, active: bool) -> None:
        key = (kind, job_id)
        with self._inflight_lock:
            if active:
                self._inflight.add(key)
            else:
                self._inflight.discard(key)

    def _is_inflight(self, kind: str, job_id: str) -> bool:
        with self._inflight_lock:
            return (kind, job_id) in self._inflight


    # -- scheduler ---------------------------------------------------------
    def _claim(self, kind: str) -> dict[str, Any] | None:
        t = db.now()
        with db.tx(self.db_path) as conn:
            if kind == "generation":
                row = conn.execute(
                    "SELECT * FROM jobs WHERE generation_state='pending'"
                    " AND gen_retry_at<=? ORDER BY accepted_at LIMIT 1", (t,)
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT * FROM jobs WHERE generation_state='completed'"
                    " AND validation_state='pending' AND val_retry_at<=?"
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
            owner_col = "gen_dispatcher" if kind == "generation" else "val_dispatcher"
            # The claim is conditional on the row still being pending inside
            # the BEGIN IMMEDIATE transaction: two scheduler processes cannot
            # both win the same step.  Register inflight *before* commit so the
            # reaper can never mistake this claim for an orphan.
            self._mark_inflight(kind, row["id"], True)
            try:
                cur = conn.execute(
                    f"UPDATE jobs SET {state_col}='running', {owner_col}=?, status=?, "
                    "updated_at=? WHERE id=? AND " + f"{state_col}='pending'",
                    (self.dispatcher_id,
                     "generating" if kind == "generation" else "validating",
                     t, row["id"]),
                )
                if cur.rowcount != 1:
                    self._mark_inflight(kind, row["id"], False)
                    return None
                fresh = conn.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone()
                return dict(fresh)
            except BaseException:
                self._mark_inflight(kind, row["id"], False)
                raise

    def _finish_generation(self, job: dict, instance: Instance, resp_body: dict,
                           adopted: bool = False) -> bool:
        applied = commit_generation_result(
            self.db_path, job["id"],
            version=resp_body["version"], instance_key=instance.key,
            load_performed=bool(resp_body.get("load_performed")),
            artifact_path=resp_body["artifact_path"],
            result=resp_body["result"], dispatcher_id=self.dispatcher_id,
            adopted=adopted,
        )
        if applied:
            self.log("generated", job_id=job["id"], version=resp_body["version"],
                     instance=instance.key, adopted=adopted)
        else:
            self.log("late_result_ignored", job_id=job["id"], step="generation",
                     instance=instance.key)
        return applied

    def _finish_validation(self, job: dict, instance: Instance, resp_body: dict,
                           adopted: bool = False) -> bool:
        applied = commit_validation_result(
            self.db_path, job["id"],
            version=resp_body["version"], instance_key=instance.key,
            load_performed=bool(resp_body.get("load_performed")),
            validation_result=resp_body["result"],
            dispatcher_id=self.dispatcher_id, adopted=adopted,
        )
        if applied:
            self.log("validated", job_id=job["id"], version=resp_body["version"],
                     instance=instance.key, adopted=adopted)
        else:
            self.log("late_result_ignored", job_id=job["id"], step="validation",
                     instance=instance.key)
        return applied

    def _fail(self, job: dict, kind: str, error: str, retryable: bool) -> None:
        col = "gen" if kind == "generation" else "val"
        state_col = "generation_state" if kind == "generation" else "validation_state"
        with db.tx(self.db_path) as conn:
            row = conn.execute(f"SELECT {col}_attempts AS a FROM jobs WHERE id=?",
                               (job["id"],)).fetchone()
            attempts = row["a"] if row else 1
            if retryable and attempts < 4:
                cur = conn.execute(
                    f"UPDATE jobs SET {state_col}='pending', {col}_lease_until=NULL,"
                    f" {col}_retry_at=?, status=?, updated_at=? "
                    f"WHERE id=? AND {state_col}='running'",
                    (db.now() + 0.3, "accepted" if kind == "generation" else "generated",
                     db.now(), job["id"]),
                )
                if cur.rowcount == 1:
                    db.event(conn, "step_error", {"job_id": job["id"], "step": kind,
                                                  "error": error, "retryable": retryable})
            else:
                # Record the version the call was made under even on failure,
                # so the trail always shows what actually ran.  The CAS guard
                # avoids clobbering a state a peer already confirmed.
                cur = conn.execute(
                    f"UPDATE jobs SET {state_col}='failed', {col}_lease_until=NULL,"
                    f" {col}_version_used=?, result=?, status='failed', updated_at=?"
                    f" WHERE id=? AND {state_col}='running'",
                    (job["accepted_version"],
                     json.dumps({"error": error}), db.now(), job["id"]),
                )
                if cur.rowcount == 1:
                    db.event(conn, "step_error", {"job_id": job["id"], "step": kind,
                                                  "error": error, "retryable": retryable})
        self.log("step_error", job_id=job["id"], step=kind, error=error)

    def _release_claim(self, job: dict, kind: str, reason: str) -> None:
        col = "gen" if kind == "generation" else "val"
        state_col = "generation_state" if kind == "generation" else "validation_state"
        with db.tx(self.db_path) as conn:
            conn.execute(
                f"UPDATE jobs SET {state_col}='pending', {col}_lease_until=NULL,"
                f" {col}_retry_at=?, status=?, updated_at=? "
                f"WHERE id=? AND {state_col}='running'",
                (db.now() + 0.15,
                 "accepted" if kind == "generation" else "generated",
                 db.now(), job["id"]),
            )

    def _reset_orphan(self, job: dict, kind: str, reason: str) -> bool:
        """Give an orphaned running step back to the queue for re-dispatch."""
        col = "gen" if kind == "generation" else "val"
        state_col = "generation_state" if kind == "generation" else "validation_state"
        with db.tx(self.db_path) as conn:
            cur = conn.execute(
                f"UPDATE jobs SET {state_col}='pending', {col}_lease_until=NULL,"
                f" {col}_retry_at=?, status=?, updated_at=? "
                f"WHERE id=? AND {state_col}='running'",
                (db.now() + 0.1,
                 "accepted" if kind == "generation" else "generated",
                 db.now(), job["id"]),
            )
            applied = cur.rowcount == 1
            if applied:
                db.event(conn, "step_redispatch", {
                    "job_id": job["id"], "step": kind, "reason": reason,
                    "by": self.dispatcher_id,
                })
        if applied:
            self.log("orphan_redispatch", job_id=job["id"], step=kind, reason=reason)
        return applied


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
            # Count the attempt and record the started/lease/instance only here,
            # at the moment the instance is actually about to execute the call.
            # Recording the instance lets the failover reaper find and adopt
            # the call still running on a surviving worker.
            with db.tx(self.db_path) as conn:
                col = "gen" if kind == "generation" else "val"
                state_col = "generation_state" if kind == "generation" else "validation_state"
                conn.execute(
                    f"UPDATE jobs SET {col}_attempts={col}_attempts+1,"
                    f" {col}_started_at=?, {col}_lease_until=?, {col}_instance=?,"
                    f" {state_col}='running' WHERE id=?",
                    (db.now(), db.now() + LEASE_SECONDS, inst.key, job["id"]),
                )
            inst.calls += 1
            code, body = inst.request("POST", path, req, timeout=120.0)
            if code == 200:
                body["load_performed"] = self._last_load_for.get(inst.key) is True
                if kind == "generation":
                    self._finish_generation(job, inst, body)
                else:
                    self._finish_validation(job, inst, body)
                return True
            self._fail(job, kind, body.get("error", f"http {code}"), retryable=code >= 500)
            return False
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            inst.errors += 1
            self._fail(job, kind, f"instance unreachable: {exc}", retryable=True)
            return False
        finally:
            inst.gate.release()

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
                    finally:
                        self._mark_inflight(kind, job["id"], False)
                    break
            if not did:
                self.stop.wait(self.poll)

    # -- failover reaper ----------------------------------------------------
    def start(self) -> None:
        db.register_dispatcher(self.db_path, self.dispatcher_id,
                               os.getpid(), self.api_port)
        for n in range(self.threads):
            t = threading.Thread(target=self._worker, name=f"sched-{n}", daemon=True)
            t.start()
            self.workers.append(t)
        # Heartbeat runs on its own thread so a slow orphan reconciliation
        # (HTTP calls to workers) can never delay the liveness signal.
        self.heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, name="heartbeat", daemon=True)
        self.heartbeat_thread.start()
        self.reaper_thread = threading.Thread(target=self._reaper_loop,
                                              name="failover-reaper", daemon=True)
        self.reaper_thread.start()

    def shutdown(self) -> None:
        self.stop.set()
        for t in self.workers:
            t.join(timeout=2.0)
        if self.heartbeat_thread is not None:
            self.heartbeat_thread.join(timeout=1.0)
        if self.reaper_thread is not None:
            self.reaper_thread.join(timeout=1.0)
        db.mark_dispatcher_stopped(self.db_path, self.dispatcher_id)

    def _heartbeat_loop(self) -> None:
        while not self.stop.is_set():
            try:
                db.heartbeat_dispatcher(self.db_path, self.dispatcher_id)
            except Exception as exc:  # a DB hiccup must not kill the thread
                self.log("heartbeat_error", error=f"{type(exc).__name__}: {exc}")
            self.stop.wait(HEARTBEAT_INTERVAL)

    def _reaper_loop(self) -> None:
        while not self.stop.is_set():
            try:
                self._scan_orphans(db.now())
            except Exception as exc:  # a reaper hiccup must never kill the thread
                self.log("reaper_error", error=f"{type(exc).__name__}: {exc}")
            self.stop.wait(REAPER_INTERVAL)

    def _scan_orphans(self, now: float) -> None:
        liveness = db.dispatcher_liveness(self.db_path, self.stale_seconds)
        with db.read(self.db_path) as conn:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE generation_state='running'"
                " OR validation_state='running'"
            ).fetchall()
        for r in rows:
            job = dict(r)
            for kind, state_col, owner_col in (
                ("generation", "generation_state", "gen_dispatcher"),
                ("validation", "validation_state", "val_dispatcher"),
            ):
                if job[state_col] != "running":
                    continue
                if self._is_inflight(kind, job["id"]):
                    continue  # this process is actively driving the call
                owner = job[owner_col]
                if owner == self.dispatcher_id:
                    # A running row owned by this id but not in our inflight
                    # set was left by a previous incarnation of this named
                    # dispatcher (restart).  Recover it immediately.
                    pass
                else:
                    peer = liveness.get(owner) if owner else None
                    if peer is not None and peer.get("alive"):
                        continue  # the owning scheduler is still alive
                    # owner missing / stopped / heartbeat stale -> orphan
                try:
                    self._reconcile_step(job, kind)
                except Exception as exc:
                    self.log("reconcile_error", job_id=job["id"], step=kind,
                             error=f"{type(exc).__name__}: {exc}")

    def _reconcile_step(self, job: dict, kind: str) -> None:
        """Recover one orphaned running step without duplicate execution.

        Order of preference:
        1. The worker that received the original call is still alive and has a
           done record -> adopt its result through the CAS committer.
        2. Its call is still running -> keep waiting (the slow call is still
           producing the result on the surviving instance).
        3. The call ended in error -> record the failure/retry.
        4. The instance is unreachable (grace period) or has no record of the
           call (worker restarted/killed) -> return the step to the queue so a
           scheduler re-dispatches it.
        """
        col = "gen" if kind == "generation" else "val"
        inst_key = job.get(f"{col}_instance")
        if not inst_key:
            self._reset_orphan(job, kind, "no instance recorded before stop")
            return
        inst = next((i for i in self.instances if i.key == inst_key), None)
        if inst is None:
            self._reset_orphan(job, kind, f"unknown instance {inst_key}")
            return
        records = inst.call_records(job_id=job["id"], step=kind)
        if records is None:
            # Registry fetch failed: distinguish a briefly unreachable worker
            # from a worker that is gone for good.
            if inst.health() is None:
                key = (kind, job["id"])
                since = self._lost_since.get(key)
                t = db.now()
                if since is None:
                    self._lost_since[key] = t
                    return
                if t - since < INSTANCE_LOST_GRACE:
                    return
                self._lost_since.pop(key, None)
                self._reset_orphan(job, kind, f"instance {inst_key} unreachable")
                return
            records = []
        self._lost_since.pop((kind, job["id"]), None)
        done = next((r for r in records if r.get("status") == "done"), None)
        errored = next((r for r in records if r.get("status") == "error"), None)
        running = next((r for r in records if r.get("status") == "running"), None)
        if done is not None:
            body = done.get("body") or {}
            self.log("adopting_result", job_id=job["id"], step=kind,
                     instance=inst_key, record=done.get("key"),
                     by=self.dispatcher_id)
            if kind == "generation":
                self._finish_generation(job, inst, body, adopted=True)
            else:
                self._finish_validation(job, inst, body, adopted=True)
            return
        if errored is not None:
            self._fail(job, kind, errored.get("error") or "worker call error",
                       retryable=True)
            return
        if running is not None:
            # The original slow call is still executing on the surviving
            # instance; wait for it rather than running the step a second time.
            self.log("orphan_call_in_flight", job_id=job["id"], step=kind,
                     instance=inst_key, by=self.dispatcher_id)
            return
        self._reset_orphan(job, kind,
                            f"no call record on {inst_key} (worker restarted or killed)")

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
    ("GET", r"/dispatchers", "dispatchers"),
    ("GET", r"/entrypoints", "entrypoints"),
    ("GET", r"/rounds", "rounds"),
    ("GET", r"/jobs", "jobs"),
    ("GET", r"/status", "status"),
    ("GET", r"/events", "events"),
    ("POST", r"/release", "release"),
    ("POST", r"/release/(\d+)", "release_action"),
    ("POST", r"/jobs", "accept"),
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
                return self._send(200, {
                    "ok": True, "threads": d.threads,
                    "dispatcher": d.dispatcher_id, "pid": os.getpid(),
                    "api_port": d.api_port,
                })
            if name == "dispatchers":
                return self._send(200, {"dispatchers": db.list_dispatchers(d.db_path)})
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
    ap.add_argument("--name", default="dispatcher",
                    help="stable scheduler id shared with the dispatchers registry")
    ap.add_argument("--stale-seconds", type=float, default=STALE_SECONDS,
                    help="peer heartbeat age after which a scheduler is considered dead")
    args = ap.parse_args(argv)
    with open(args.config, "r", encoding="utf-8") as fh:
        config = json.load(fh)
    db.init_db(args.db, config["entrypoints"])
    dispatcher = Dispatcher(
        args.db, build_instances(config), threads=args.threads,
        dispatcher_id=args.name, api_port=args.api_port,
        stale_seconds=float(config.get("heartbeat_stale_seconds", args.stale_seconds)),
    )
    api = make_api(dispatcher, args.api_port)
    dispatcher.start()
    threading.Thread(target=api.serve_forever, kwargs={"poll_interval": 0.05},
                     daemon=True).start()

    # SIGTERM/SIGINT only wake the main thread; the actual shutdown runs in
    # the finally block and is idempotent, so duplicate signals (e.g. a process
    # supervisor and a shell trap both signalling) cannot interrupt cleanup.
    shutdown_event = threading.Event()

    def _term_handler(_signum, _frame):
        shutdown_event.set()

    try:
        signal.signal(signal.SIGTERM, _term_handler)
        signal.signal(signal.SIGINT, _term_handler)
    except (ValueError, OSError):  # not the main thread / unsupported
        pass

    print(json.dumps({"ready": True, "pid": os.getpid(), "name": args.name,
                      "api_port": args.api_port}), flush=True)
    try:
        shutdown_event.wait()
    finally:
        dispatcher.shutdown()
        api.shutdown()
    return 0


if __name__ == "__main__":
    main()
