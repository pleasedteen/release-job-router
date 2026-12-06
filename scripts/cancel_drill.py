#!/usr/bin/env python3
"""Offline end-to-end drill for job cancellation.

Verifies, against a fully local platform (dispatcher + 1 generator + 1
validator on dedicated ports 9300/9311/9321):

  C1  cancel a job queued for generation while a slow generation pins the
      only generator; the queued job never runs and the in-flight job keeps
      completing on its accepted version.
  C2  cancel a job waiting for validation after its generation committed;
      the cancelled status is queryable and the already submitted artifact
      stays readable through the API and on disk.
  C3  cancel an in-flight slow generation: the worker aborts the slow call
      early; the SAME instance takes a same-version new task before the
      original call's scheduled end and reuses the loaded rule (no reload).
  C4  cancel an in-flight slow validation and reuse the loaded validator rule
      for the following job.
  C5  cancel-vs-complete ordering #1 (complete first): a completed job rejects
      cancel with 409 and keeps the completed terminal state.
  C6  cancel-vs-complete ordering #2 (concurrent commit arbitration): real
      cancel/complete transactions race on one SQLite store; the first
      committed terminal state always wins and the loser never overwrites it;
      deterministic CAS-loser checks for both steps.
  C7  the operator entry point -- `python3 -m artifact_platform.cli cancel`
      as a subprocess -- works, reports the cancelled stage, and a conflict
      against a completed job exits non-zero; `cli status` renders cancelled.
  C8  dispatcher restart: every cancelled job stays queryable, is never
      re-dispatched (attempt counters frozen), a cancelled job whose step was
      left 'running' is reconciled, and other jobs keep completing on their
      accepted version before and after the restart.
  C9  the whole command stays inside the 80 second budget.

Usage:
    python3 scripts/cancel_drill.py
    python3 scripts/cancel_drill.py --verbose

Exit code 0 = every check passed.  Fully offline; only the Python standard
library and this repository's own package are used.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import traceback
import types
import urllib.error
import urllib.request
import uuid
from typing import Any, Callable

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

from artifact_platform import db, control  # noqa: E402
from artifact_platform.dispatcher import Dispatcher  # noqa: E402
from artifact_platform.lab import Lab  # noqa: E402

STARTED = time.time()
RESULTS: list[tuple[str, bool, str]] = []
CTX: dict[str, Any] = {}

API_PORT = 9300
GEN_PORT = 9311
VAL_PORT = 9321

# Delays are deliberately generous relative to the abort latency (~0.2 s):
# cancellation must cut the slow call far short of its original deadline.
SLOW_GEN_MS = 5000      # C1: pins the generator while another job queues
RACE_GEN_MS = 8000      # C3: the cancelled slow call whose deadline is measured
RACE_VAL_MS = 6000      # C4: cancelled slow validation
RESTART_HOLD_S = 7.0    # C8: validation not-before for the restart probe


def check(name: str):
    def wrap(fn: Callable[[], Any]):
        def inner(*a, **kw):
            t0 = time.time()
            try:
                detail = fn(*a, **kw)
                RESULTS.append((name, True, detail or ""))
                print(f"[PASS] {name} ({time.time() - t0:.2f}s)")
                if detail:
                    print(f"       {detail}")
                return True
            except AssertionError as exc:
                RESULTS.append((name, False, str(exc)))
                print(f"[FAIL] {name}: {exc}")
                return False
            except Exception as exc:
                RESULTS.append((name, False, f"{type(exc).__name__}: {exc}"))
                print(f"[ERR ] {name}: {type(exc).__name__}: {exc}")
                traceback.print_exc()
                return False
        inner.__name__ = fn.__name__
        return inner
    return wrap


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------

def job(lab: Lab, job_id: str) -> dict[str, Any]:
    return lab.api("GET", f"/jobs/{job_id}")["job"]


def api_raw(port: int, method: str, path: str, body: dict | None = None,
            timeout: float = 30.0) -> tuple[int, dict[str, Any]]:
    """HTTP call that returns (status, json) instead of raising on 4xx/5xx."""
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        try:
            payload = json.loads(exc.read() or b"{}")
        except ValueError:
            payload = {"error": str(exc)}
        return exc.code, payload


def worker_health(port: int) -> dict[str, Any] | None:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=3.0) as resp:
            return json.loads(resp.read() or b"{}")
    except (urllib.error.URLError, OSError, TimeoutError, ValueError):
        return None


def wait_state(lab: Lab, job_id: str, predicate: Callable[[dict], bool],
               timeout: float = 30.0, interval: float = 0.08) -> dict[str, Any]:
    deadline = time.time() + timeout
    last: dict[str, Any] | None = None
    while time.time() < deadline:
        last = job(lab, job_id)
        if predicate(last):
            return last
        time.sleep(interval)
    raise AssertionError(f"job {job_id[:8]} did not reach expected state; last={last}")


def wait_worker_idle(port: int, timeout: float = 6.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    h: dict[str, Any] | None = None
    while time.time() < deadline:
        h = worker_health(port)
        if h is not None and not h.get("busy"):
            return h
        time.sleep(0.05)
    raise AssertionError(f"worker on port {port} did not become idle; last={h}")


def cli(args: list[str], timeout: float = 30.0) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "artifact_platform.cli", "--port", str(API_PORT), *args],
        cwd=ROOT, capture_output=True, text=True, timeout=timeout,
    )


# ---------------------------------------------------------------------------
# scenario
# ---------------------------------------------------------------------------

def run(config_path: str, run_dir: str, verbose: bool = False) -> int:
    if os.path.exists(run_dir):
        shutil.rmtree(run_dir)
    os.makedirs(run_dir, exist_ok=True)
    lab = Lab(config_path, run_dir)
    print("=" * 72)
    print("CANCEL DRILL: cancellation / cancel-vs-complete race / restart")
    print(f"config={os.path.relpath(config_path, ROOT)}  run_dir={os.path.relpath(run_dir, ROOT)}")
    print("offline, stdlib-only; dedicated ports "
          f"api={API_PORT} generator={GEN_PORT} validator={VAL_PORT}")
    print("=" * 72)
    try:
        _scenario(lab)
        if verbose:
            try:
                from artifact_platform.cli import render_status
                print()
                print(render_status(lab.status()))
            except Exception as exc:  # noqa: BLE001
                print(f"(verbose status unavailable: {exc})")
    finally:
        lab.stop_all()
        _finish()
    return 0


def _scenario(lab: Lab) -> None:
    artifacts = lab.artifacts

    @check("C0 lab starts: dispatcher + 1 generator + 1 validator (dedicated ports)")
    def _c0() -> str:
        lab.start_instances(reset=True)
        lab.start_dispatcher()
        s = lab.status()
        assert len(s["entrypoints"]) == 3, s["entrypoints"]
        assert len(s["instances"]) == 2, s["instances"]
        assert {i["service"] for i in s["instances"]} == {"generator", "validator"}
        for inst in s["instances"]:
            assert inst["reachable"], inst
        assert worker_health(GEN_PORT)["instance"] == "generator-a"
        assert worker_health(VAL_PORT)["instance"] == "validator-a"
        CTX["t_start"] = time.time()
        return "topology: generator-a@9311, validator-a@9321, api@9300; all entrypoints v1"

    @check("C1 cancel a QUEUED generation job; the slow in-flight job keeps running")
    def _c1() -> str:
        # Slow generation pins the single generator for SLOW_GEN_MS.
        slow = lab.accept("eu-orders", {"case": "cancel-c1-slow"},
                          gen_delay_ms=SLOW_GEN_MS, hold_ms=0)
        CTX["c1_slow"] = slow["job_id"]
        # This second job can only queue behind the pinned generator.
        queued = lab.accept("us-orders", {"case": "cancel-c1-queued"})
        CTX["c1_queued"] = queued["job_id"]
        qd = wait_state(lab, queued["job_id"],
                        lambda j: j["generation_state"] == "pending" and j["status"] == "accepted",
                        timeout=5)
        time.sleep(0.6)  # give the scheduler a chance to wrongly dispatch it
        qd = job(lab, queued["job_id"])
        assert qd["gen_attempts"] == 0, f"queued job was dispatched: {qd['gen_attempts']}"
        assert not os.path.exists(os.path.join(artifacts, f"{queued['job_id']}.json"))

        out = lab.api("POST", f"/jobs/{queued['job_id']}/cancel",
                      {"reason": "C1 queued generation cancel", "by": "drill"})
        assert out["job"]["status"] == "cancelled", out
        qd = job(lab, queued["job_id"])
        assert qd["status"] == "cancelled", qd
        assert qd["generation_state"] == "cancelled", qd
        assert qd["cancel_stage"] == "generation-queue", qd
        assert qd["cancelled_at"] is not None
        time.sleep(0.5)
        qd = job(lab, queued["job_id"])
        assert qd["gen_attempts"] == 0, "cancelled queued job must never get an attempt"
        assert not os.path.exists(os.path.join(artifacts, f"{queued['job_id']}.json")), \
            "no artifact may be published for a cancelled queued job"

        # The unrelated slow job is unaffected and finishes on its bound v1.
        sd = lab.wait_job(slow["job_id"], timeout=25)
        assert sd["status"] == "completed", sd
        assert sd["accepted_version"] == "v1"
        assert sd["gen_version_used"] == "v1" and sd["val_version_used"] == "v1", sd
        assert sd["gen_instance"] == "generator-a" and sd["val_instance"] == "validator-a"
        return (f"queued {queued['job_id'][:8]} cancelled at stage=generation-queue "
                f"(gen_attempts=0, no artifact); slow job {slow['job_id'][:8]} "
                f"completed gen=v1 val=v1")

    @check("C2 cancel a VALIDATION-QUEUE job after generation; committed artifact stays queryable")
    def _c2() -> str:
        hv = lab.accept("apac-orders", {"case": "cancel-c2-artifact-kept"},
                        validation_not_before=time.time() + 15.0)
        CTX["c2_held"] = hv["job_id"]
        hd = wait_state(lab, hv["job_id"],
                        lambda j: j["generation_state"] == "completed", timeout=10)
        assert hd["artifact_path"], hd
        assert os.path.exists(hd["artifact_path"]), hd["artifact_path"]
        art = lab.api("GET", f"/jobs/{hv['job_id']}/artifact")
        assert art["artifact"]["rule_version"] == "v1", art
        assert art["artifact"]["job_id"] == hv["job_id"]

        lab.api("POST", f"/jobs/{hv['job_id']}/cancel",
                {"reason": "C2 validation queue cancel", "by": "drill"})
        hd = wait_state(lab, hv["job_id"], lambda j: j["status"] == "cancelled", timeout=5)
        assert hd["validation_state"] == "cancelled", hd
        assert hd["cancel_stage"] == "validation-queue", hd
        # The already committed artifact remains reachable through the API and disk.
        art2 = lab.api("GET", f"/jobs/{hv['job_id']}/artifact")
        assert art2["artifact"]["rule_version"] == hd["accepted_version"] == "v1"
        assert os.path.exists(hd["artifact_path"])
        full = job(lab, hv["job_id"])
        assert full["result"] is not None, "generation result trail must remain"
        return (f"job {hv['job_id'][:8]} cancelled at validation-queue; artifact still "
                f"readable at {os.path.basename(hd['artifact_path'])} "
                f"(rule_version=v1) via GET /jobs/{{id}}/artifact")

    @check("C3 cancel IN-FLIGHT GENERATION: fast abort, same instance reuses v1 before original deadline")
    def _c3() -> str:
        health0 = worker_health(GEN_PORT)
        loads_before = int(health0["load_count"])
        assert health0["loaded_version"] == "v1", health0

        sc = lab.accept("eu-orders", {"case": "cancel-c3-slow-gen"},
                        gen_delay_ms=RACE_GEN_MS, hold_ms=0)
        CTX["c3_slow"] = sc["job_id"]
        # Wait until the call is really executing on the generator.
        deadline = time.time() + 8
        gh = None
        while time.time() < deadline:
            gh = worker_health(GEN_PORT)
            if gh and gh.get("current_call") == f"generate:{sc['job_id']}":
                break
            time.sleep(0.03)
        assert gh is not None and gh.get("current_call") == f"generate:{sc['job_id']}", gh
        pinned = gh["instance"]
        assert pinned == "generator-a", gh
        sc_row = job(lab, sc["job_id"])
        start_db = float(sc_row["gen_started_at"])
        original_deadline = start_db + RACE_GEN_MS / 1000.0
        loads_at_call = int(gh["load_count"])

        time.sleep(0.8)  # let the slow call enter its delay
        t_cancel = time.time()
        out = api_raw(API_PORT, "POST", f"/jobs/{sc['job_id']}/cancel",
                      {"reason": "C3 abort slow generation", "by": "drill"})
        assert out[0] == 200, out
        gh_free = wait_worker_idle(GEN_PORT, timeout=6)
        abort_latency = time.time() - t_cancel
        assert abort_latency < 2.0, f"abort too slow: {abort_latency:.2f}s"
        scd = wait_state(lab, sc["job_id"],
                        lambda j: j["generation_state"] == "cancelled", timeout=6)
        assert scd["status"] == "cancelled", scd
        assert scd["gen_attempts"] == 1, scd  # the one real call was counted
        assert not os.path.exists(os.path.join(artifacts, f"{sc['job_id']}.json")), \
            "aborted generation must not publish an artifact"
        abort_at = time.time() - start_db
        assert time.time() < original_deadline, (
            f"abort at +{abort_at:.2f}s after dispatch but original end is "
            f"+{RACE_GEN_MS / 1000:.1f}s")

        # Immediately hand a same-version (v1) new task to the SAME instance.
        nc = lab.accept("eu-orders", {"case": "cancel-c3-reuse-new"},
                       gen_delay_ms=200, hold_ms=0)
        CTX["c3_new"] = nc["job_id"]
        ncd = lab.wait_job(nc["job_id"], timeout=20)
        nc_done_wall = time.time()
        assert ncd["status"] == "completed", ncd
        assert ncd["accepted_version"] == "v1" and ncd["gen_version_used"] == "v1", ncd
        assert ncd["gen_instance"] == pinned, (
            f"new task ran on {ncd['gen_instance']}, expected pinned {pinned}")
        assert ncd["gen_load_performed"] == 0, "same version already loaded; must reuse"
        nc_dispatch_offset = float(ncd["gen_started_at"]) - start_db
        assert ncd["gen_started_at"] < original_deadline, (
            f"new task dispatched at +{nc_dispatch_offset:.2f}s; "
            f"original slow call ended at +{RACE_GEN_MS / 1000:.1f}s")
        gh_after = worker_health(GEN_PORT)
        assert int(gh_after["load_count"]) == loads_at_call, (
            f"instance reloaded: load_count {loads_at_call} -> {gh_after['load_count']}")
        assert gh_after["loaded_version"] == "v1"
        return (
            f"slow gen {sc['job_id'][:8]} (delay {RACE_GEN_MS}ms) cancelled and aborted "
            f"{abort_latency:.2f}s after the cancel request (worker free at +{abort_at:.2f}s "
            f"vs original end +{RACE_GEN_MS / 1000:.1f}s); new same-v1 task {nc['job_id'][:8]} "
            f"ran on {pinned}: dispatched +{nc_dispatch_offset:.2f}s, finished wall "
            f"+{nc_done_wall - start_db:.2f}s; load_count {loads_before}->"
            f"{loads_at_call}->{gh_after['load_count']} (rules reused, no reload)")

    @check("C4 cancel IN-FLIGHT VALIDATION; validator reuses loaded v1 for the next job")
    def _c4() -> str:
        hv = lab.accept("us-orders", {"case": "cancel-c4-slow-val"},
                        val_delay_ms=RACE_VAL_MS, hold_ms=0)
        CTX["c4_slow_val"] = hv["job_id"]
        vd = wait_state(lab, hv["job_id"], lambda j: j["status"] == "validating", timeout=10)
        deadline = time.time() + 8
        vh = None
        while time.time() < deadline:
            vh = worker_health(VAL_PORT)
            if vh and vh.get("current_call") == f"validate:{hv['job_id']}":
                break
            time.sleep(0.03)
        assert vh is not None and vh.get("current_call") == f"validate:{hv['job_id']}", vh
        loads_at_call = int(vh["load_count"])
        start_db = float(vd["val_started_at"])
        time.sleep(0.7)
        code, out = api_raw(API_PORT, "POST", f"/jobs/{hv['job_id']}/cancel",
                            {"reason": "C4 abort slow validation", "by": "drill"})
        assert code == 200, out
        wait_worker_idle(VAL_PORT, timeout=6)
        hd = wait_state(lab, hv["job_id"],
                        lambda j: j["validation_state"] == "cancelled", timeout=6)
        assert hd["status"] == "cancelled" and hd["val_attempts"] == 1, hd
        assert time.time() - start_db < RACE_VAL_MS / 1000.0, "validation was not cut short"

        nv = lab.accept("apac-orders", {"case": "cancel-c4-val-reuse"}, hold_ms=0)
        nvd = lab.wait_job(nv["job_id"], timeout=20)
        assert nvd["status"] == "completed", nvd
        assert nvd["val_instance"] == "validator-a", nvd
        assert nvd["val_version_used"] == "v1" and nvd["val_load_performed"] == 0, nvd
        vh_after = worker_health(VAL_PORT)
        assert int(vh_after["load_count"]) == loads_at_call
        return (f"slow validation {hv['job_id'][:8]} aborted early; follow-up "
                f"{nv['job_id'][:8]} validated on validator-a under v1 with no reload "
                f"(load_count stays {loads_at_call})")

    @check("C5 race order 1 - COMPLETE commits first: cancel of a completed job is rejected 409")
    def _c5() -> str:
        fr = lab.accept("eu-orders", {"case": "cancel-c5-complete-first"}, hold_ms=0)
        CTX["c5_completed"] = fr["job_id"]
        fd = lab.wait_job(fr["job_id"], timeout=20)
        assert fd["status"] == "completed", fd
        code, body = api_raw(API_PORT, "POST", f"/jobs/{fr['job_id']}/cancel",
                             {"reason": "C5 too late", "by": "drill"})
        assert code == 409, (code, body)
        assert "already completed" in body.get("error", ""), body
        after = job(lab, fr["job_id"])
        assert after["status"] == "completed" and after["cancelled_at"] is None, after
        return f"completed job {fr['job_id'][:8]}: cancel -> HTTP 409 ({body['error'][:70]}...); terminal completed preserved"

    @check("C6 concurrent cancel vs terminal completion: first committed terminal wins (production code)")
    def _c6() -> str:
        race_db = os.path.join(lab.run_dir, "race-arbitration.db")
        if os.path.exists(race_db):
            for suf in ("", "-wal", "-shm"):
                try:
                    os.remove(race_db + suf)
                except FileNotFoundError:
                    pass
        db.init_db(race_db, lab.entrypoints())
        race_disp = Dispatcher(race_db, instances=[])
        race_disp.log = lambda *a, **k: None  # keep drill output readable
        fake_inst = types.SimpleNamespace(key="validator-a")

        rounds = 24
        tally = {"cancelled_first": 0, "completed_first": 0}
        for i in range(rounds):
            jid = control.accept_job(race_db, "eu-orders", {"race": i}, hold_ms=0)["job_id"]
            t = db.now()
            with db.tx(race_db) as conn:
                conn.execute(
                    "UPDATE jobs SET status='validating', validation_state='running',"
                    " val_started_at=? WHERE id=?", (t, jid))
            barrier = threading.Barrier(2)
            outcome: dict[str, Any] = {}

            def cancel_side() -> None:
                barrier.wait()
                try:
                    control.cancel_job(race_db, jid, reason=f"race-{i}")
                    outcome["cancel"] = "ok"
                except control.ControlError as exc:
                    outcome["cancel"] = f"conflict-{exc.status}"

            def finish_side() -> None:
                barrier.wait()
                outcome["finish"] = race_disp._finish_validation(
                    {"id": jid}, fake_inst,
                    {"version": "v1", "result": {"ok": True, "attempt": 1},
                     "load_performed": False})

            threads = [threading.Thread(target=cancel_side),
                       threading.Thread(target=finish_side)]
            for th in threads:
                th.start()
            for th in threads:
                th.join(15)
                assert not th.is_alive(), "race thread hung"
            final = control.get_job(race_db, jid)
            if outcome.get("cancel") == "ok":
                assert final["status"] == "cancelled", (i, final["status"])
                assert outcome.get("finish") is False, (i, outcome)
                race_disp._settle_cancelled({"id": jid}, "validation", fake_inst)
                assert control.get_job(race_db, jid)["validation_state"] == "cancelled"
                tally["cancelled_first"] += 1
            else:
                assert outcome.get("cancel") == "conflict-409", (i, outcome)
                assert final["status"] == "completed", (i, final["status"])
                assert outcome.get("finish") is True, (i, outcome)
                tally["completed_first"] += 1

        # Deterministic CAS-loser checks for both step completion writes.
        jg = control.accept_job(race_db, "eu-orders", {"race": "gen-cas"}, hold_ms=0)["job_id"]
        with db.tx(race_db) as conn:
            conn.execute("UPDATE jobs SET status='generating', generation_state='running'"
                         " WHERE id=?", (jg,))
        control.cancel_job(race_db, jg, reason="gen cas")
        committed = race_disp._finish_generation(
            {"id": jg}, fake_inst,
            {"version": "v1", "result": {"x": 1}, "artifact_path": "/nonexistent/race.json"})
        assert committed is False
        gj = control.get_job(race_db, jg)
        assert gj["status"] == "cancelled" and gj["artifact_path"] is None, gj
        race_disp._settle_cancelled({"id": jg}, "generation", fake_inst)
        assert control.get_job(race_db, jg)["generation_state"] == "cancelled"

        jv = control.accept_job(race_db, "eu-orders", {"race": "val-cas"}, hold_ms=0)["job_id"]
        with db.tx(race_db) as conn:
            conn.execute("UPDATE jobs SET status='validating', validation_state='running'"
                         " WHERE id=?", (jv,))
        control.cancel_job(race_db, jv, reason="val cas")
        assert race_disp._finish_validation(
            {"id": jv}, fake_inst,
            {"version": "v1", "result": {"ok": True}}) is False
        assert control.get_job(race_db, jv)["status"] == "cancelled"
        return (f"{rounds} barrier races arbitrated atomically: cancel committed first "
                f"{tally['cancelled_first']}x, complete committed first "
                f"{tally['completed_first']}x; every round had exactly one terminal winner; "
                f"generation/validation completion CAS losers discarded")

    @check("C7 operator CLI entry point cancels via `python3 -m artifact_platform.cli cancel`")
    def _c7() -> str:
        cc = lab.accept("apac-orders", {"case": "cancel-c7-cli"},
                        validation_not_before=time.time() + 20.0)
        CTX["c7_cli"] = cc["job_id"]
        wait_state(lab, cc["job_id"], lambda j: j["generation_state"] == "completed", timeout=10)
        proc = cli(["cancel", cc["job_id"], "--reason", "drill-cli-operator", "--by", "ops-oncall"])
        assert proc.returncode == 0, f"CLI cancel failed: rc={proc.returncode}\n{proc.stderr}"
        assert "CANCELLED" in proc.stdout and cc["job_id"][:8] in proc.stdout, proc.stdout
        assert "validation-queue" in proc.stdout, proc.stdout
        cd = job(lab, cc["job_id"])
        assert cd["status"] == "cancelled", cd
        assert cd["cancel_by"] == "ops-oncall" and cd["cancel_reason"] == "drill-cli-operator", cd

        # The same existing entry point surfaces the conflict on a terminal job.
        bad = cli(["cancel", CTX["c5_completed"]])
        assert bad.returncode != 0, f"expected nonzero exit, got {bad.returncode}: {bad.stdout}"
        assert "already completed" in (bad.stderr + bad.stdout), (bad.stdout, bad.stderr)

        # `cli status` renders the cancelled rows in the readable table.
        st = cli(["status"])
        assert st.returncode == 0 and "cancelled" in st.stdout, st.stdout[-500:]
        return ("CLI cancel exit=0 with readable CANCELLED line; CLI cancel on completed "
                "job exits 1 with 409 reason; `cli status` lists cancelled jobs")

    @check("C8 restart preserves cancelled state, stops redispatch, other jobs keep v1")
    def _c8() -> str:
        watched = [CTX["c1_queued"], CTX["c2_held"], CTX["c3_slow"],
                   CTX["c4_slow_val"], CTX["c7_cli"]]
        before_attempts = {
            jid: (job(lab, jid)["gen_attempts"], job(lab, jid)["val_attempts"])
            for jid in watched
        }
        before_cancelled = {
            j["job_id"] for j in lab.api("GET", "/jobs?status=cancelled")["jobs"]
        }
        assert set(watched) <= before_cancelled, before_cancelled

        # A normal job held before validation across the restart: must continue
        # and finish on its bound v1 after the dispatcher comes back.
        rp = lab.accept("eu-orders", {"case": "cancel-c8-restart-other"},
                        hold_ms=0, validation_not_before=time.time() + RESTART_HOLD_S)
        CTX["c8_probe"] = rp["job_id"]

        # Bring the dispatcher down first (worker instances keep running).  While
        # it is down, plant the crash residue: a cancelled job whose generation
        # step was still marked 'running' -- exactly what a cancel commit followed
        # by a dispatcher crash leaves in SQLite.  Writing it while no dispatcher
        # connection is active makes the setup deterministic.
        lab.stop_dispatcher()
        time.sleep(0.5)
        orphan = "orphan" + uuid.uuid4().hex
        t = db.now()
        with db.tx(lab.db_path) as conn:
            conn.execute(
                """INSERT INTO jobs(id, entrypoint_id, accepted_at, accepted_version,
                       payload, status, generation_state, validation_state,
                       validation_not_before, gen_attempts, val_attempts,
                       cancel_requested_at, cancelled_at, cancel_stage, cancel_reason,
                       created_at, updated_at)
                   VALUES (?,?,?,?,?,'cancelled','running','pending',?,0,0,?,?,
                           'generation','restart orphan',?,?)""",
                (orphan, "us-orders", t, "v1", json.dumps({"case": "orphan"}),
                 t + 100.0, t, t, t, t),
            )
        assert control.get_job(lab.db_path, orphan) is not None, "orphan residue insert failed"
        CTX["c8_orphan"] = orphan

        lab.start_dispatcher()
        od = wait_state(lab, orphan,
                         lambda j: j["status"] == "cancelled"
                         and j["generation_state"] == "cancelled", timeout=10)
        assert od["gen_attempts"] == 0, od
        # Startup recovery closes every non-terminal step on a cancelled job,
        # including the 'pending' validation step this residue carried.
        assert od["validation_state"] == "cancelled", od

        # Every previously cancelled job is still queryable with frozen attempts.
        after_cancelled = {
            j["job_id"] for j in lab.api("GET", "/jobs?status=cancelled")["jobs"]
        }
        assert set(watched) <= after_cancelled, (set(watched), after_cancelled)
        for jid in watched:
            jd = job(lab, jid)
            assert jd["status"] == "cancelled", (jid, jd["status"])
            now_att = (jd["gen_attempts"], jd["val_attempts"])
            assert now_att == before_attempts[jid], (jid, before_attempts[jid], now_att)

        # The held other job completes after restart under its accepted version.
        rpd = lab.wait_job(rp["job_id"], timeout=30)
        assert rpd["status"] == "completed", rpd
        assert rpd["accepted_version"] == "v1"
        assert rpd["gen_version_used"] == "v1" and rpd["val_version_used"] == "v1", rpd

        # New work accepted after the restart is served normally.
        ra = lab.accept("apac-orders", {"case": "cancel-c8-after-restart"}, hold_ms=0)
        rad = lab.wait_job(ra["job_id"], timeout=20)
        assert rad["status"] == "completed" and rad["gen_version_used"] == "v1" \
            and rad["val_version_used"] == "v1", rad

        # Wait a beat and prove the cancelled jobs were not redispatched.
        time.sleep(1.5)
        for jid in watched + [orphan]:
            jd = job(lab, jid)
            assert jd["status"] == "cancelled", jd
            assert (jd["gen_attempts"], jd["val_attempts"]) == (
                before_attempts.get(jid, (0, 0))), (jid, jd["gen_attempts"], jd["val_attempts"])

        snap = lab.status()
        cancelled_view = [j for j in snap["jobs"] if j["status"] == "cancelled"]
        assert all(j.get("cancel_stage") for j in cancelled_view), cancelled_view
        return (f"dispatcher restarted; {len(after_cancelled)} cancelled jobs queryable "
                f"with frozen attempts {before_attempts}; orphan running step reconciled; "
                f"probe {rp['job_id'][:8]} completed v1 after restart; new job "
                f"{ra['job_id'][:8]} completed v1")

    @check("C9 command finishes within the 80 second budget")
    def _c9() -> str:
        elapsed = time.time() - STARTED
        assert elapsed < 80.0, f"drill took {elapsed:.1f}s"
        return f"elapsed {elapsed:.1f}s (< 80s budget)"

    for fn in (_c0, _c1, _c2, _c3, _c4, _c5, _c6, _c7, _c8, _c9):
        fn()


def _finish() -> None:
    elapsed = time.time() - STARTED
    ok = sum(1 for _, passed, _ in RESULTS if passed)
    print("\n" + "=" * 72)
    print(f"CANCEL DRILL RESULT: {ok}/{len(RESULTS)} checks passed in {elapsed:.1f}s")
    for name, passed, _ in RESULTS:
        print(f"  {'PASS' if passed else 'FAIL'}  {name}")
    if elapsed > 80:
        print(f"  BUDGET VIOLATION: {elapsed:.1f}s > 80s")
    else:
        print(f"  within the 80 s budget ({elapsed:.1f}s)")
    print("=" * 72)
    if ok != len(RESULTS):
        print("See worker/dispatcher logs under the --run-dir logs/ directory.")
        sys.exit(1)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.path.join(ROOT, "config", "cancel.json"))
    ap.add_argument("--run-dir", default=os.path.join(ROOT, ".run-cancel"))
    ap.add_argument("--verbose", action="store_true",
                    help="print the final platform status table before shutdown")
    args = ap.parse_args()
    return run(args.config, args.run_dir, verbose=args.verbose)


if __name__ == "__main__":
    sys.exit(main())
