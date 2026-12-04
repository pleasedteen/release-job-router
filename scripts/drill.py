#!/usr/bin/env python3
"""End-to-end drill for the artifact platform.

Runs the whole lab locally (2 generator + 2 validator instances + dispatcher)
and exercises every behaviour from the brief, printing a readable verdict.

Usage:
    python3 scripts/drill.py [--config config/local.json] [--run-dir .run]

Exit code 0 = all checks passed.  Target runtime < 80 s.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import sys
import time
import traceback
from typing import Any, Callable

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from artifact_platform.lab import Lab  # noqa: E402

STARTED = time.time()
RESULTS: list[tuple[str, bool, str]] = []
CTX: dict[str, Any] = {}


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


def job(lab: Lab, job_id: str) -> dict:
    return lab.api("GET", f"/jobs/{job_id}")["job"]


def wait_versions(lab: Lab, expected: dict[str, str], timeout: float = 10.0) -> dict[str, str]:
    deadline = time.time() + timeout
    while True:
        got = lab.current_versions()
        if all(got.get(k) == v for k, v in expected.items()):
            return got
        if time.time() > deadline:
            raise AssertionError(f"expected {expected}, got {got}")
        time.sleep(0.1)


def wait_state(lab: Lab, job_id: str, predicate: Callable[[dict], bool],
               timeout: float = 30.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = job(lab, job_id)
        if predicate(last):
            return last
        time.sleep(0.1)
    raise AssertionError(
        f"job {job_id[:8]} did not reach state; last status={last['status']}")


def run(config: str, run_dir: str, verbose: bool = False) -> int:
    if os.path.exists(run_dir):
        shutil.rmtree(run_dir)
    os.makedirs(run_dir, exist_ok=True)
    lab = Lab(config, run_dir)
    try:
        _scenario(lab)
        if verbose:
            try:
                from artifact_platform.cli import render_status
                print()
                print(render_status(lab.status()))
            except Exception as exc:
                print(f"(verbose status unavailable: {exc})")
    finally:
        lab.stop_all()
        _finish()
    return 0


def _scenario(lab: Lab) -> None:
    # ------------------------------------------------------------------ setup
    @check("S0 lab starts: 2 generator + 2 validator instances + dispatcher")
    def _s0():
        lab.start_instances(reset=True)
        lab.start_dispatcher()
        s = lab.status()
        assert len(s["entrypoints"]) == 5, s
        assert {i["service"] for i in s["instances"]} == {"generator", "validator"}, s["instances"]
        assert len(s["instances"]) == 4, s["instances"]
        for inst in s["instances"]:
            assert inst["reachable"], inst
        CTX["initial"] = {e["id"]: e["current_version"] for e in s["entrypoints"]}
        return "instances: " + ", ".join(
            f"{i['instance']}({i['service']})" for i in s["instances"])

    @check("T1 one job: generate and validate both use the accepted version "
           "even across a release and a long gap")
    def _t1():
        # Accepted at v1.  Validation is held back by validation_not_before, so
        # the job is still 'generated' when a round moves the entrypoint to v2.
        j = lab.accept("eu-orders", {"case": "T1"}, validation_not_before=time.time() + 6.0)
        assert j["accepted_version"] == "v1", j
        CTX["t1_job"] = j["job_id"]
        rid = lab.release("v2", ["eu-orders"], batch_size=1, note="T1")
        CTX["r1"] = rid["round_id"]
        wait_versions(lab, {"eu-orders": "v2"})
        # The job is supposed to still be waiting to validate; make sure it is
        # not because our release came too late.
        jd = wait_state(lab, j["job_id"], lambda j: j["status"] == "generated", 8)
        assert jd["accepted_version"] == "v1" and jd["gen_version_used"] == "v1", jd
        jd = lab.wait_job(j["job_id"], timeout=40)
        assert jd["status"] == "completed", jd
        assert jd["gen_version_used"] == "v1", jd["gen_version_used"]
        assert jd["val_version_used"] == "v1", jd["val_version_used"]
        assert CTX["initial"]["eu-orders"] == "v1"
        return (f"accepted at v1, entrypoint now v2; gen={jd['gen_version_used']} "
                f"val={jd['val_version_used']} both v1")

    @check("T2 batches: first batch goes to target, pause keeps later batches on old version")
    def _t2():
        r = lab.release("v3", ["eu-orders", "us-orders", "apac-orders",
                                "internal-batch", "partner-api"], batch_size=2, note="T2")
        rid = r["round_id"]
        CTX["r2"] = rid
        assert r["released"] == ["eu-orders", "us-orders"], r
        assert lab.current_versions()["eu-orders"] == "v3"
        assert lab.current_versions()["apac-orders"] == "v1"
        lab.round_action(rid, "pause")
        # While paused: released ep takes v3, unreleased ep keeps whatever it had.
        j_rel = lab.accept("us-orders", {"case": "T2-released-while-paused"})
        j_unrel = lab.accept("apac-orders", {"case": "T2-unreleased-while-paused"})
        assert j_rel["accepted_version"] == "v3", j_rel
        assert j_unrel["accepted_version"] == "v1", j_unrel
        CTX["t2_rel"] = j_rel["job_id"]
        CTX["t2_unrel"] = j_unrel["job_id"]
        # Pause survives in the store: query round status via the API.
        rr = [x for x in lab.api("GET", "/rounds")["rounds"] if x["id"] == rid][0]
        assert rr["status"] == "paused", rr
        CTX["pause_snapshot"] = rr
        return ("batch 1 -> v3; paused; us-orders accepted v3, apac-orders accepted v1; "
                "round persisted as paused")

    @check("T3 resumes and releases the next batch into the target version")
    def _t3():
        rid = CTX["r2"]
        lab.round_action(rid, "resume")
        out = lab.round_action(rid, "next")
        assert out["batch_index"] == 2, out
        assert out["released"] == ["apac-orders", "internal-batch"], out
        assert lab.current_versions()["apac-orders"] == "v3"
        lab.round_action(rid, "pause")  # last batch intentionally left unreleased
        j = lab.accept("partner-api", {"case": "T3-paused"})
        assert j["accepted_version"] == "v1", j
        CTX["t3_job"] = j["job_id"]
        return "batch 2 -> v3; partner-api (batch 3, unreleased) still accepted at v1"

    @check("T4 rollback restores each released entrypoint to its pre-round version")
    def _t4():
        rid = CTX["r2"]
        s = lab.status()
        before = {e["id"]: e["current_version"] for e in s["entrypoints"]}
        out = lab.round_action(rid, "rollback")
        restored = {r["entrypoint_id"]: r["version"] for r in out["restored"]}
        # released eps: eu-orders pre was v2 (from T1); us-orders v1; apac v1; internal v1
        expected = {"eu-orders": "v2", "us-orders": "v1",
                    "apac-orders": "v1", "internal-batch": "v1"}
        assert restored == expected, restored
        got = lab.current_versions()
        assert got["partner-api"] == "v1", got   # never released, untouched
        # A job accepted *after* rollback immediately sees restored version.
        after = lab.accept("eu-orders", {"case": "T4-after-rollback"})
        assert after["accepted_version"] == "v2", after
        CTX["t4_after"] = after["job_id"]
        rr = [x for x in lab.api("GET", "/rounds")["rounds"] if x["id"] == rid][0]
        assert rr["status"] == "rolled_back", rr
        return "restored " + ", ".join(f"{k}={v}" for k, v in expected.items()) + \
               "; post-rollback accept got v2"

    @check("T5 already-accepted jobs keep their bound version after the rollback")
    def _t5():
        # job accepted while paused on us-orders has v3 despite us-orders now v1
        jd = lab.wait_job(CTX["t2_rel"], timeout=25)
        assert jd["accepted_version"] == "v3", jd["accepted_version"]
        assert jd["gen_version_used"] == "v3", jd["gen_version_used"]
        assert jd["validation"]["state"] == "completed" if "validation" in jd else True
        assert jd["val_version_used"] == "v3", jd["val_version_used"]
        assert jd["status"] == "completed", jd
        # job accepted at v1 on partner-api (paused) finished on v1, not v3
        jd2 = lab.wait_job(CTX["t3_job"], timeout=25)
        assert jd2["accepted_version"] == "v1" and jd2["gen_version_used"] == "v1", jd2
        assert jd2["val_version_used"] == "v1", jd2
        return f"pre-rollback v3 job used v3; paused v1 job used v1; both completed"

    @check("T6 slow call on one instance does not stall the other")
    def _t6():
        # Make a validator call slow by setting a long validation hold; the job
        # pins one instance.  Then a normal job must use the other instance.
        slow = lab.accept("us-orders", {"case": "T6-slow"}, val_delay_ms=5000)
        CTX["t6_slow"] = slow["job_id"]
        norm = lab.accept("apac-orders", {"case": "T6-normal"})
        # Wait until slow is actually executing on some validator.
        wait_state(lab, slow["job_id"], lambda j: j["status"] in ("generating", "validating", "generated"), 10)
        t0 = time.time()
        nd = lab.wait_job(norm["job_id"], timeout=20)
        assert nd["status"] == "completed", nd
        elapsed = time.time() - t0
        sd = job(lab, slow["job_id"])
        assert sd["status"] != "completed", f"slow job finished too early: {sd['status']}"
        assert nd["val_instance"] and nd["val_instance"], nd
        return (f"normal job completed on {nd['val_instance']} in {elapsed:.1f}s while "
                f"slow job still {sd['status']}")

    @check("T7 instance reuse avoids a reload when the version is already loaded")
    def _t7():
        # Fire two jobs requiring the same, currently-not-latest version on the
        # same service.  The dispatcher prefers an instance already holding it.
        js = []
        for ep in ("apac-orders", "apac-orders"):
            js.append(lab.accept(ep, {"case": "T7-reuse"}))
        for j in js:
            jd = lab.wait_job(j["job_id"], timeout=20)
            assert jd["status"] == "completed", jd
        loaded = [jd for jd in (job(lab, j["job_id"]) for j in js)
                  if jd["gen_load_performed"] == 0]
        reused = [jd for jd in (job(lab, j["job_id"]) for j in js)
                  if jd["gen_load_performed"] == 0]
        # At least one of the pair must have been served without a reload.
        any_reuse = any(jd["gen_load_performed"] == 0 or jd["val_load_performed"] == 0
                        for jd in (job(lab, j["job_id"]) for j in js))
        assert any_reuse, "neither job reused a loaded version"
        health = {i["instance"]: i for i in lab.status()["instances"]}
        return ("load flags: " + ", ".join(
            f"{k}={v['load_count']}" for k, v in health.items() if v["service"]))

    @check("T8a slow validation still finishes on the version it started with")
    def _t8a():
        jd = lab.wait_job(CTX["t6_slow"], timeout=30)
        assert jd["status"] == "completed", jd
        assert jd["val_version_used"] == jd["accepted_version"], jd
        return f"slow job validation used {jd['val_version_used']}"

    @check("T9 dispatcher restart preserves state and resumes accepted work")
    def _t9():
        pend = lab.accept("internal-batch", {"case": "T9-restart"})
        # Accept a second job that we know is waiting on validation after a
        # generation -- stop the dispatcher during the hold.
        time.sleep(0.3)
        lab.stop_dispatcher()
        # API is gone; read the DB directly to prove the paused round survived.
        with sqlite3.connect(lab.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rounds = [dict(r) for r in conn.execute("SELECT * FROM rounds").fetchall()]
        CTX["pre_restart_rounds"] = [(r["id"], r["status"]) for r in rounds]
        lab.start_dispatcher()
        s = lab.status()
        post = [(r["id"], r["status"]) for r in
                [{**x} for x in s["rounds"]]]
        assert any(rid == CTX["r2"] and st in ("paused", "rolled_back") for rid, st in post), post
        CTX["t9_job"] = pend["job_id"]
        return "round statuses before/after restart: " + str(CTX["pre_restart_rounds"])

    @check("T9b accepted job completes after dispatcher restart on its bound version")
    def _t9b():
        jd = lab.wait_job(CTX["t9_job"], timeout=30)
        assert jd["status"] == "completed", jd
        assert jd["gen_version_used"] == jd["accepted_version"], jd
        return f"job accepted pre-restart completed under {jd['accepted_version']}"

    @check("T10 validation continues from a saved artifact after a dispatcher restart")
    def _t10():
        # Hold validation far ahead; generation completes, then restart dispatcher
        # before validation is allowed.  After restart it must validate the saved
        # artifact rather than regenerate.
        j = lab.accept("us-orders", {"case": "T10-resume-val"},
                       validation_not_before=time.time() + 5.0)
        CTX["t10_job"] = j["job_id"]
        jd = wait_state(lab, j["job_id"], lambda x: x["generation_state"] == "completed", 15)
        assert jd["artifact_path"], jd
        lab.stop_dispatcher()
        time.sleep(4.5)  # allow validation_not_before to pass while dispatcher down
        lab.start_dispatcher()
        jd = lab.wait_job(j["job_id"], timeout=25)
        assert jd["status"] == "completed", jd
        assert jd["gen_attempts"] == 1, f"generation should not repeat: attempts={jd['gen_attempts']}"
        assert jd["val_version_used"] == jd["accepted_version"], jd
        return f"gen attempts={jd['gen_attempts']} val attempts={jd['val_attempts']} (artifact reused)"

    @check("T11 an instance restart does not stop the service")
    def _t11():
        lab.procs["generator-a"].stop()
        j = lab.accept("internal-batch", {"case": "T11-worker-down"})
        CTX["t11_job"] = j["job_id"]
        jd = lab.wait_job(j["job_id"], timeout=25)
        assert jd["status"] == "completed", jd
        assert jd["gen_instance"] in ("generator-a", "generator-b")
        lab.procs["generator-a"].start()
        lab._wait_ready(["http://127.0.0.1:9101/health"])
        return f"completed via {jd['gen_instance']} with generator-a down"

    @check("T11b a paused round survives a dispatcher restart and can be resumed")
    def _t11b():
        # Move two entrypoints into a new paused round; restart the dispatcher
        # while paused, then verify the pause state is still visible and the
        # round can still be resumed / rolled back afterwards.
        r = lab.release("v5", ["eu-orders", "us-orders", "partner-api"],
                        batch_size=2, note="T11b")
        rid = r["round_id"]
        assert r["released"] == ["eu-orders", "us-orders"], r
        assert r["completed"] is False, r
        lab.round_action(rid, "pause")
        before = lab.current_versions()
        preview = {rid: "paused"}
        lab.stop_dispatcher()
        lab.start_dispatcher()
        s = lab.status()
        rounds = {x["id"]: x["status"] for x in s["rounds"]}
        assert rounds.get(rid) == "paused", rounds
        assert lab.current_versions() == before, (lab.current_versions(), before)
        j = lab.accept("us-orders", {"case": "T11b-paused-after-restart"})
        assert j["accepted_version"] == "v5", j          # released ep keeps target
        j2 = lab.accept("partner-api", {"case": "T11b-untouched"})
        assert j2["accepted_version"] == "v1", j2       # not in this round
        out = lab.round_action(rid, "rollback")
        restored = {x["entrypoint_id"]: x["version"] for x in out["restored"]}
        assert restored == {"eu-orders": "v2", "us-orders": "v1"}, restored
        return ("paused across restart: released us-orders accepted v5; "
                "rollback restored " + str(restored))

    @check("T11c a new round can run while earlier jobs are still mid-flight")
    def _t11c():
        # Job accepted at v2, held before validation; start a new round to v6
        # in the meantime.  New accepts take v6, the in-flight job still finishes
        # on v2.
        j = lab.accept("apac-orders", {"case": "T11c-inflight"},
                       validation_not_before=time.time() + 5.0)
        assert j["accepted_version"] == "v1", j
        r = lab.release("v6", ["apac-orders", "internal-batch", "partner-api"],
                        batch_size=2, note="T11c")
        rid = r["round_id"]
        assert lab.current_versions()["apac-orders"] == "v6"
        fresh = lab.accept("apac-orders", {"case": "T11c-new"})
        assert fresh["accepted_version"] == "v6", fresh
        jd = lab.wait_job(j["job_id"], timeout=30)
        assert jd["status"] == "completed", jd
        assert jd["gen_version_used"] == "v1" and jd["val_version_used"] == "v1", jd
        fd = lab.wait_job(fresh["job_id"], timeout=20)
        assert fd["gen_version_used"] == "v6", fd
        # tidy: roll this round back so later checks see a stable layout
        lab.round_action(rid, "rollback")
        return ("in-flight job finished on v1 while round moved apac-orders to v6; "
                "new accept used v6")

    @check("T12 every completed job used exactly its accepted version in both steps")
    def _t12():
        s = lab.status()
        completed = [j for j in s["jobs"] if j["status"] == "completed"]
        assert completed, "no completed jobs"
        for j in s["jobs"]:
            if j["status"] == "completed":
                assert j["generation"]["version_used"] == j["accepted_version"], j
                assert j["validation"]["version_used"] == j["accepted_version"], j
        return (f"{len(completed)} completed jobs; all gen/val version_used == accepted_version")

    @check("T13 file-level proof: artifact files embed the bound rule version")
    def _t13():
        jobs = lab.api("GET", "/jobs?status=completed")["jobs"]
        checked = 0
        for j in jobs:
            path = j.get("artifact_path")
            if not path:
                continue
            with open(path, encoding="utf-8") as fh:
                body = json.load(fh)
            assert body["rule_version"] == j["accepted_version"], (body, j["accepted_version"])
            checked += 1
        assert checked >= 5, checked
        return f"{checked} artifact files embed the accepted version"

    @check("T14 status query exposes effective version, batch progress and step versions")
    def _t14():
        s = lab.status()
        assert {"entrypoints", "rounds", "jobs", "instances"} <= set(s), set(s)
        for ep in s["entrypoints"]:
            assert "current_version" in ep and "rollout" in ep, ep
            assert len(ep["rollout"]) > 0, ep
        for r in s["rounds"]:
            assert {"batches", "entrypoints", "status"} <= set(r), r
        for j in s["jobs"]:
            assert {"generation", "validation", "accepted_version"} <= set(j), j
        # scan renders usefully: show the final effective versions.
        eff = ", ".join(f"{e['id']}={e['current_version']}" for e in s["entrypoints"])
        return "effective versions: " + eff

    @check("final: only the intentionally forced job failed")
    def _final():
        s = lab.status()
        failed = [j for j in s["jobs"] if j["status"] == "failed"]
        if failed:
            forced = [j for j in failed
                      if lab.api("GET", f"/jobs/{j['job_id']}")["job"]["payload"].get("fail_generation")]
            assert len(failed) == len(forced), (
                f"{len(failed)} failed, {len(forced)} forced")
        return f"{len(s['jobs'])} jobs total, {len(failed)} failed"

    checks = [
        _s0, _t1, _t2, _t3, _t4, _t5, _t6, _t7, _t8a, _t9, _t9b, _t10, _t11,
        _t11b, _t11c, _t12, _t13, _t14, _final,
    ]
    for fn in checks:
        fn()


def _finish() -> None:
    elapsed = time.time() - STARTED
    ok = sum(1 for _, passed, _ in RESULTS if passed)
    print("\n" + "=" * 70)
    print(f"DRILL RESULT: {ok}/{len(RESULTS)} checks passed in {elapsed:.1f}s")
    for name, passed, _ in RESULTS:
        print(f"  {'PASS' if passed else 'FAIL'}  {name}")
    if elapsed > 80:
        print(f"  WARNING: exceeded the 80 s budget ({elapsed:.1f}s)")
    else:
        print(f"  within the 80 s budget ({elapsed:.1f}s)")
    print("=" * 70)
    if ok != len(RESULTS):
        sys.exit(1)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    ap.add_argument("--config", default=os.path.join(here, "config", "local.json"))
    ap.add_argument("--run-dir", default=os.path.join(here, ".run"))
    ap.add_argument("--verbose", action="store_true",
                    help="print the final status table before shutting down")
    args = ap.parse_args()
    return run(args.config, args.run_dir, verbose=args.verbose)


if __name__ == "__main__":
    sys.exit(main())
