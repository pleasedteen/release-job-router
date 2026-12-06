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
* Draining an instance stops *new* calls on it but never interrupts a call that
  already started; the operator is acknowledged immediately, a step that had
  loaded a version but not started is re-routed, and the instance is only
  reported safe to stop once it has no call in flight.  The drain state lives
  in SQLite, so neither a dispatcher restart nor a worker restart re-admits it;
  only an explicit resume does.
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
from typing import Any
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
        # Drain coordination.  `_in_flight` is the step token currently being
        # executed on this instance (None when idle); `drain_acked_sent` makes
        # the acknowledgement to the operator idempotent.
        self._in_flight: str | None = None
        # Held only around the "may a new call start? + mark it in flight"
        # decision.  A drain acknowledgement is committed under this lock, so
        # once the operator gets the ack no new call can begin on the instance;
        # a call marked in flight before the ack keeps running to completion.
        self.admit = threading.Lock()
        self.drain_acked_sent = False
        # Drill/test hook: how long to hold a step after its version load and
        # before its business call starts.  Lets the drill observe "switched
        # load, not started" and request a drain in that window.  0 in normal
        # operation.
        self.pre_start_delay = 0.0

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
        # Persisted drain state (SQLite) is the source of truth across restarts.
        # `_drain_gen` changes on every drain/resume/ack; a scheduler that
        # snapshotted an older value must re-validate before starting a call.
        self._drain_lock = threading.Lock()
        self._drain_gen = 0

    # -- logging -----------------------------------------------------------
    def log(self, msg: str, **fields: Any) -> None:
        entry = {"ts": db.now(), "msg": msg, **fields}
        with self.log_lock:
            print(json.dumps(entry, ensure_ascii=False), flush=True)


    # -- drain / admission -------------------------------------------------
    def _state_row(self, inst: Instance) -> dict[str, Any] | None:
        return db.get_instance_states(self.db_path).get(inst.key)

    def _drain_generation(self) -> int:
        """Monotonic counter bumped on every persisted drain/resume change.

        Selection snapshots the generation before it reads instance rows and
        commits an acknowledgement by moving to the next generation; if the
        generation changed while a scheduler was choosing, the scheduler's
        snapshot is stale and the ack wins.
        """
        with self._drain_lock:
            return self._drain_gen

    def _bump_drain_generation(self) -> None:
        with self._drain_lock:
            self._drain_gen += 1

    def _instance_rows(self) -> dict[str, dict[str, Any]]:
        """Read the persisted drain rows (fresh; no cache)."""
        return db.get_instance_states(self.db_path)

    def _eligible_for_new_call(self, inst: Instance, rows: dict[str, dict[str, Any]],
                               generation: int) -> bool:
        """May this instance begin a new call, given a state snapshot?

        The generation check defeats a stale snapshot: any drain request, ack,
        retirement or resume bumps the counter, so a snapshot taken before such
        a change is never trusted.  A persisted state other than 'active' --
        draining, drained -- always refuses new calls.
        """
        if generation != self._drain_generation():
            return False
        row = rows.get(inst.key)
        if row is None:
            return True
        return row["state"] == "active"

    def _ack_drain_if_possible(self, inst: Instance) -> None:
        """Tell the operator the instance will take no new work.

        This does not wait for an in-flight call: the operator learns
        immediately that the instance is out of rotation, while a call that
        already started is allowed to finish.  Committed under ``inst.admit`` so
        no scheduler can start a new call after the acknowledgement is visible.
        """
        if inst.drain_acked_sent:
            return
        with inst.admit:
            row = self._state_row(inst)
            if not row or row["state"] == "active" or row["drain_acked_at"] is not None:
                return
            token = inst._in_flight
            try:
                control.ack_drain(self.db_path, inst.key, in_flight=token)
            except control.ControlError:
                return
            except Exception as exc:
                self.log("drain_ack_error", instance=inst.key, error=str(exc))
                return
            self._bump_drain_generation()
        inst.drain_acked_sent = True
        self.log("drain_acked", instance=inst.key, in_flight=token)

    def _instance_by_key(self, key: str) -> Instance:
        for inst in self.instances:
            if inst.key == key:
                return inst
        raise control.ControlError(f"unknown instance {key!r}", 404)

    def drain_instance(self, key: str) -> dict[str, Any]:
        """Stop new calls on one instance and acknowledge the operator.

        Persist first, then acknowledge, then (if the instance is idle) record
        it safe to stop.  The acknowledgement is the promise the operator acts
        on: after it returns, no new call can begin on the instance.
        """
        inst = self._instance_by_key(key)
        control.request_drain(self.db_path, key)
        self._ack_drain_if_possible(inst)
        self._maybe_mark_drained(inst)
        row = control.instance_states(self.db_path)[key]
        return {
            "instance": key,
            "state": row["state"],
            "drain_requested_at": row["drain_requested_at"],
            "drain_acked_at": row["drain_acked_at"],
            "drained_at": row["drained_at"],
            "acked": row["drain_acked_at"] is not None,
            "safe_to_stop": row["state"] == "drained",
            "in_flight": inst._in_flight,
            "note": "no new calls start on this instance; in-flight calls finish",
        }

    def resume_instance(self, key: str) -> dict[str, Any]:
        inst = self._instance_by_key(key)
        row = control.resume_instance(self.db_path, key)
        self._bump_drain_generation()
        inst.drain_acked_sent = False
        return {**row, "note": "explicit resume: instance accepts new work again"}

    def _maybe_mark_drained(self, inst: Instance) -> None:
        """Record 'safe to stop' once the instance has no call in flight.

        Only meaningful after the operator was acknowledged.  Checks both the
        dispatcher's own token and the instance's /health, so a call that was
        started outside this dispatcher (e.g. before a restart) also blocks it.
        """
        row = self._state_row(inst)
        if not row or row["state"] != "draining" or row["drain_acked_at"] is None:
            return
        if inst._in_flight is not None:
            return
        try:
            if inst.gate.locked():
                return
            h = inst.health()
            # Only report safe to stop when the instance is reachable *and*
            # reports no call in progress.  An unreachable instance is not
            # confirmed idle, so it stays 'draining'.
            if h is None or h.get("busy"):
                return
            control.mark_instance_drained(self.db_path, inst.key)
            self._bump_drain_generation()
            self.log("drained", instance=inst.key)
        except Exception as exc:
            self.log("drain_check_error", instance=inst.key, error=str(exc))

    def _reap_drains(self) -> None:
        """Maintenance pass: acknowledge requested drains, retire idle ones."""
        for inst in self.instances:
            row = self._state_row(inst)
            if not row or row["state"] == "active":
                inst.drain_acked_sent = False
                continue
            if row["state"] == "draining" and row["drain_acked_at"] is None:
                self._ack_drain_if_possible(inst)
            self._maybe_mark_drained(inst)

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
            conn.execute(
                f"UPDATE jobs SET {state_col}='running', status=?, updated_at=?"
                " WHERE id=?",
                ("generating" if kind == "generation" else "validating",
                 t, row["id"]),
            )
            fresh = conn.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone()
            return dict(fresh)

    def _finish_generation(self, job: dict, instance: Instance, resp_body: dict) -> None:
        result = resp_body["result"]
        artifact_path = resp_body["artifact_path"]
        with db.tx(self.db_path) as conn:
            conn.execute(
                """UPDATE jobs SET generation_state='completed', gen_version_used=?,
                   gen_instance=?, gen_load_performed=?, artifact_path=?,
                   result=?, gen_lease_until=NULL, status='generated', updated_at=?
                   WHERE id=?""",
                (resp_body["version"], instance.key,
                 1 if resp_body.get("load_performed") else 0,
                 artifact_path, json.dumps(result), db.now(), job["id"]),
            )
            db.event(conn, "generated", {
                "job_id": job["id"], "version": resp_body["version"],
                "instance": instance.key,
            })
        self.log("generated", job_id=job["id"], version=resp_body["version"],
                 instance=instance.key)

    def _finish_validation(self, job: dict, instance: Instance, resp_body: dict) -> None:
        result = resp_body["result"]
        with db.tx(self.db_path) as conn:
            row = conn.execute("SELECT result FROM jobs WHERE id=?", (job["id"],)).fetchone()
            generation = db.json_load(row["result"]) if row else None
            conn.execute(
                """UPDATE jobs SET validation_state='completed', val_version_used=?,
                   val_instance=?, val_load_performed=?, result=?, status='completed',
                   val_lease_until=NULL, updated_at=? WHERE id=?""",
                (resp_body["version"], instance.key,
                 1 if resp_body.get("load_performed") else 0,
                 json.dumps({"generation": generation, "validation": result},
                            ensure_ascii=False),
                 db.now(), job["id"]),
            )
            db.event(conn, "validated", {
                "job_id": job["id"], "version": resp_body["version"],
                "instance": instance.key,
            })
        self.log("validated", job_id=job["id"], version=resp_body["version"],
                 instance=instance.key)

    def _fail(self, job: dict, kind: str, error: str, retryable: bool) -> None:
        col = "gen" if kind == "generation" else "val"
        state_col = "generation_state" if kind == "generation" else "validation_state"
        with db.tx(self.db_path) as conn:
            row = conn.execute(f"SELECT {col}_attempts AS a FROM jobs WHERE id=?",
                               (job["id"],)).fetchone()
            attempts = row["a"] if row else 1
            if retryable and attempts < 4:
                conn.execute(
                    f"UPDATE jobs SET {state_col}='pending', {col}_lease_until=NULL,"
                    f" {col}_retry_at=?, status=?, updated_at=? WHERE id=?",
                    (db.now() + 0.3, "accepted" if kind == "generation" else "generated",
                     db.now(), job["id"]),
                )
            else:
                # Record the version the call was made under even on failure,
                # so the trail always shows what actually ran.
                conn.execute(
                    f"UPDATE jobs SET {state_col}='failed', {col}_lease_until=NULL,"
                    f" {col}_version_used=?, result=?, status='failed', updated_at=?"
                    " WHERE id=?",
                    (job["accepted_version"],
                     json.dumps({"error": error}), db.now(), job["id"]),
                )
            db.event(conn, "step_error", {"job_id": job["id"], "step": kind,
                                          "error": error, "retryable": retryable})
        self.log("step_error", job_id=job["id"], step=kind, error=error)

    def _release_claim(self, job: dict, kind: str, reason: str) -> None:
        col = "gen" if kind == "generation" else "val"
        state_col = "generation_state" if kind == "generation" else "validation_state"
        with db.tx(self.db_path) as conn:
            conn.execute(
                f"UPDATE jobs SET {state_col}='pending', {col}_lease_until=NULL,"
                f" {col}_retry_at=?, status=?, updated_at=? WHERE id=?",
                (db.now() + 0.15,
                 "accepted" if kind == "generation" else "generated",
                 db.now(), job["id"]),
            )


    def _run_step(self, job: dict, kind: str) -> bool:
        service = "generator" if kind == "generation" else "validator"
        version = job["accepted_version"]
        inst = self._select_and_attach(service, version)
        if inst is None:
            self._release_claim(job, kind, "no admissible instance")
            return False
        return self._execute(job, kind, service, version, inst)

    def _select_and_attach(self, service: str, version: str) -> Instance | None:
        """Pick an instance that may take a new call now, and pin it.

        The persisted drain state is read once; a generation snapshot catches a
        drain/ack that lands while we are iterating.  The gate is held for the
        whole load+call so no other step can swap the version underneath an
        executing call.
        """
        generation = self._drain_generation()
        rows = self._instance_rows()
        candidates = [i for i in self.instances if i.service == service]
        with self._rejected_lock:
            rejected = set(self._rejected.get((service, version), set()))
        healthy: list[tuple[Instance, dict]] = []
        for inst in candidates:
            if not self._eligible_for_new_call(inst, rows, generation):
                continue
            if inst.key in rejected:
                continue
            h = inst.health()
            if h is None or h.get("busy") or h.get("sleeping"):
                continue
            healthy.append((inst, h))
        healthy.sort(key=lambda pair: 0 if pair[1].get("loaded_version") == version else 1)
        for inst, _ in healthy:
            if not inst.gate.acquire(blocking=False):
                continue
            # A drain may have been committed while we were probing.  Re-read
            # under the gate; the pre-start check in _execute is the final
            # barrier, so giving back the gate here is safe either way.
            if not self._eligible_for_new_call(inst, self._instance_rows(),
                                               generation):
                inst.gate.release()
                continue
            return inst
        return None

    def _is_drained_globally(self, service: str) -> bool:
        """True when every instance of a service is out of rotation.

        In that case a claim would only churn: no step can start.  Jobs stay
        pending in SQLite and resume where they left off after an explicit
        resume or a later dispatcher restart.
        """
        generation = self._drain_generation()
        rows = self._instance_rows()
        if not [i for i in self.instances if i.service == service]:
            return False
        if generation != self._drain_generation():
            return False
        return all(not self._eligible_for_new_call(i, rows, generation)
                   for i in self.instances if i.service == service)

    def _execute(self, job: dict, kind: str, service: str, version: str,
                 inst: Instance) -> bool:
        # The step token is what the operator sees as the in-flight call when a
        # drain acknowledgement arrives; it is cleared once the call returns, so
        # an instance that is draining cleanly reports no call and can be
        # declared safe to stop.
        token = f"{kind}:{job['id']}"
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
            # The version is loaded; attach the step to the instance so the
            # operator can see what is in flight.
            with inst.admit:
                generation = self._drain_generation()
                rows = self._instance_rows()
                if not self._eligible_for_new_call(inst, rows, generation):
                    # The version is loaded but the call must not start: put the
                    # step back to pending so it is re-dispatched, with its
                    # bound version unchanged, to an admissible instance.
                    self._release_claim(job, kind, f"drained before start on {inst.key}")
                    with db.tx(self.db_path) as conn:
                        db.event(conn, "step_rerouted_before_start", {
                            "job_id": job["id"], "step": kind,
                            "instance": inst.key,
                            "version": version,
                            "loaded_version": version,
                        })
                    self.log("rerouted_before_start", instance=inst.key,
                             job_id=job["id"], step=kind)
                    return False
                inst._in_flight = token
            if inst.pre_start_delay:
                time.sleep(inst.pre_start_delay)
            # Final admission check immediately before the business call
            # starts.  If a drain was requested or acknowledged in the window
            # above (version load / test delay), the step is re-routed: it goes
            # back to pending with its accepted-bound version unchanged and is
            # picked up by another admissible instance.  A call whose token was
            # published before the ack is already in flight and keeps running.
            with inst.admit:
                generation = self._drain_generation()
                rows = self._instance_rows()
                if not self._eligible_for_new_call(inst, rows, generation):
                    loaded = (inst.health() or {}).get("loaded_version")
                    inst._in_flight = None
                    self._release_claim(job, kind, f"drained before start on {inst.key}")
                    with db.tx(self.db_path) as conn:
                        db.event(conn, "step_rerouted_before_start", {
                            "job_id": job["id"], "step": kind,
                            "instance": inst.key,
                            "version": version,
                            "loaded_version": loaded,
                        })
                    self.log("rerouted_before_start", instance=inst.key,
                             job_id=job["id"], step=kind)
                    return False
            # Count the attempt and record the started/lease only here, at the
            # moment the instance is actually about to execute the call.
            with db.tx(self.db_path) as conn:
                col = "gen" if kind == "generation" else "val"
                state_col = "generation_state" if kind == "generation" else "validation_state"
                conn.execute(
                    f"UPDATE jobs SET {col}_attempts={col}_attempts+1,"
                    f" {col}_started_at=?, {col}_lease_until=?, {state_col}='running'"
                    " WHERE id=?",
                    (db.now(), db.now() + LEASE_SECONDS, job["id"]),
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
            inst._in_flight = None
            inst.gate.release()
            # A call that finished after a drain request makes the instance
            # eligible for retirement; the scheduler's reap pass records it.
            try:
                self._maybe_mark_drained(inst)
            except Exception:
                pass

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
                if self._is_drained_globally(service):
                    continue
                generation = self._drain_generation()
                rows = self._instance_rows()
                if not any(not i.gate.locked() and self._eligible_for_new_call(i, rows, generation)
                           for i in self.instances if i.service == service):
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
        db.rewind_incomplete_steps(self.db_path)
        # Pick up persisted drain state before the first claim, so a restart
        # never accidentally re-admits an instance that was drained before it.
        self._reap_drains()
        # Drain maintenance runs on its own thread: acknowledgements and
        # "safe to stop" transitions must happen even while every scheduler
        # thread is pinned by a slow call on some other instance.
        reaper = threading.Thread(target=self._drain_loop, name="drain-reaper", daemon=True)
        reaper.start()
        self.workers.append(reaper)
        for n in range(self.threads):
            t = threading.Thread(target=self._worker, name=f"sched-{n}", daemon=True)
            t.start()
            self.workers.append(t)

    def _drain_loop(self) -> None:
        while not self.stop.is_set():
            try:
                self._reap_drains()
            except Exception as exc:
                self.log("drain_reap_error", error=str(exc))
            self.stop.wait(0.1)

    def shutdown(self) -> None:
        self.stop.set()
        for t in self.workers:
            t.join(timeout=2.0)

    def snapshot(self) -> dict[str, Any]:
        from . import control
        data = control.platform_status(self.db_path)
        drain_rows = control.instance_states(self.db_path)
        data["instance_states"] = drain_rows
        data["instances"] = []
        for i in self.instances:
            h = i.health()
            dr = drain_rows.get(i.key, {})
            data["instances"].append({
                "instance": i.key,
                "service": i.service,
                "port": i.port,
                "reachable": h is not None,
                "drain_state": dr.get("state", "active"),
                "drain_acked": dr.get("drain_acked_at") is not None,
                "safe_to_stop": dr.get("state") == "drained",
                "in_flight": i._in_flight,
                **(h or {"loaded_version": None, "busy": None, "load_count": None, "calls": None}),
            })
        data["drainable"] = [
            {"instance": i.key,
             "state": (drain_rows.get(i.key) or {}).get("state", "active"),
             "safe_to_stop": (drain_rows.get(i.key) or {}).get("state") == "drained",
             "in_flight": i._in_flight,
             "reachable": (i.last_health is not None)}
            for i in self.instances
        ]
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
    ("GET", r"/instances", "instances"),
    ("POST", r"/instances/([\w.-]+)/drain", "instance_drain"),
    ("POST", r"/instances/([\w.-]+)/resume", "instance_resume"),
    ("POST", r"/instances/([\w.-]+)/pre-start-delay", "instance_delay"),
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
            if name == "status":
                return self._send(200, d.snapshot())
            if name == "instances":
                rows = dict(control.instance_states(d.db_path))
                for inst in d.instances:
                    h = inst.health()
                    row = rows.setdefault(inst.key, {})
                    row.update({
                        "in_flight": inst._in_flight,
                        "busy": (h or {}).get("busy"),
                        "loaded_version": (h or {}).get("loaded_version"),
                        "reachable": h is not None,
                    })
                return self._send(200, {"instances": rows})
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
            if name == "instance_drain":
                return self._send(202, d.drain_instance(args[0]))
            if name == "instance_resume":
                return self._send(200, d.resume_instance(args[0]))
            if name == "instance_delay":
                inst = d._instance_by_key(args[0])
                inst.pre_start_delay = max(0.0, float(body.get("ms", 0)) / 1000.0)
                return self._send(200, {"instance": args[0],
                                        "pre_start_delay_ms": int(inst.pre_start_delay * 1000)})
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
    args = ap.parse_args(argv)
    with open(args.config, "r", encoding="utf-8") as fh:
        config = json.load(fh)
    db.init_db(args.db, config["entrypoints"])
    instances = build_instances(config)
    db.init_instance_states(args.db, {i.key: i.service for i in instances})
    dispatcher = Dispatcher(args.db, instances, threads=args.threads)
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
