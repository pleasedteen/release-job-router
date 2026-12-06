#!/usr/bin/env python3
"""Dual-dispatcher high-availability drill for the local artifact platform.

One offline command that extends the single-dispatcher lab to **two scheduler
processes dispatching at the same time** against one shared SQLite state and
one shared set of generator/validator instances, then verifies, within 80 s:

  1. 并行派单 (parallel dispatch): both scheduler ids own steps of the same
     job set; every step is executed exactly once.
  2. 故障接管 (failover takeover):
       - kill one scheduler mid slow validation; the survivor dispatches a
         fresh job to an idle sibling instance *before the original slow call
         ends*;
       - the survivor adopts the in-flight validation result from the
         still-alive worker via the worker call registry (no duplicate
         execution);
       - restart the killed scheduler, run a slow generation, kill its owner,
         and the other scheduler adopts the in-flight artifact result the same
         way (both kill directions are covered across repeated runs);
       - kill a worker instance mid step; its unfinished step is re-dispatched
         to a surviving instance;
       - a late result carrying a different version is rejected by the
         compare-and-set commit guard and cannot overwrite confirmed state or
         artifacts.
  3. 回退与版本绑定 (rollback & version binding): pause/batch progress is
     visible through both scheduler APIs; rollback restores pre-round
     versions; jobs accepted after rollback bind the restored version while
     earlier bindings (v3) finish on their own version unchanged; a job with a
     saved artifact continues straight to validation without regenerating.

Usage:
    python3 scripts/ha_drill.py [--config config/ha.json]
                                [--run-dir "$TMPDIR/artifact-platform-ha"]
                                [--verbose]

The default state directory lives on the native local filesystem ($TMPDIR);
pass --run-dir to keep state under the repo instead.  Exit code 0 = every
check passed and the run stayed inside the 80 s budget.  The command is fully
local (127.0.0.1 only, Python stdlib + SQLite).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback
from collections import Counter
from typing import Any, Callable

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from artifact_platform.lab import Lab, http_call  # noqa: E402
from artifact_platform.dispatcher import (  # noqa: E402
    commit_generation_result,
    commit_validation_result,
)

STARTED = time.time()
BUDGET_SECONDS = 80.0
SLOW_VAL_MS = 8000      # original slow call pinned on the killed scheduler's worker
WORKER_SLOW_MS = 6000    # in-flight step on the worker we kill
RESULTS: list[tuple[str, bool, str]] = []
CTX: dict[str, Any] = {}


# ---------------------------------------------------------------------------
# tiny check framework
# ---------------------------------------------------------------------------

def check(name: str):
    def wrap(fn: Callable[[], Any]):
        def inner(*a, **kw):
            t0 = time.time()
            try:
                detail = fn(*a, **kw)
                RESULTS.append((name, True, detail or ""))
                print(f"[PASS] {name} ({time.time() - t0:.2f}s)")
                if detail:
                    for line in str(detail).splitlines():
                        print(f"       {line}")
                return True
            except AssertionError as exc:
                RESULTS.append((name, False, str(exc)))
                print(f"[FAIL] {name}: {exc}")
                return False
            except Exception as exc:  # noqa: BLE001
                RESULTS.append((name, False, f"{type(exc).__name__}: {exc}"))
                print(f"[ERR ] {name}: {type(exc).__name__}: {exc}")
                traceback.print_exc()
                return False
        inner.__name__ = fn.__name__
        return inner
    return wrap


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def job_on(lab: Lab, port: int, job_id: str) -> dict[str, Any]:
    return lab.api("GET", f"/jobs/{job_id}", port=port)["job"]


def wait_pred(lab: Lab, port: int, job_id: str,
              predicate: Callable[[dict], bool], timeout: float = 25.0,
              ) -> dict[str, Any]:
    deadline = time.time() + timeout
    last: dict[str, Any] | None = None
    while time.time() < deadline:
        last = job_on(lab, port, job_id)
        if predicate(last):
            return last
        if last.get("status") == "failed":
            raise AssertionError(f"job {job_id[:8]} failed: {last.get('error')}")
        time.sleep(0.1)
    raise AssertionError(f"job {job_id[:8]} did not satisfy predicate; last={last}")


def accept_fast(lab: Lab, port: int, entrypoint: str, case: str,
               gen_ms: int = 150, val_ms: int = 150, ahead: float = 0.15,
               **extra: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "entrypoint_id": entrypoint,
        "payload": {"case": case, **extra},
        "gen_delay_ms": gen_ms,
        "val_delay_ms": val_ms,
        "hold_ms": 0,
        "validation_not_before": time.time() + ahead,
    }
    return lab.api("POST", "/jobs", body, port=port)


def worker_health(lab: Lab, key: str) -> dict[str, Any] | None:
    port = {i["key"]: int(i["port"]) for i in lab.config["instances"]}[key]
    try:
        return http_call(port, "GET", "/health", timeout=3.0)
    except Exception:  # noqa: BLE001
        return None


def wait_step_pinned(lab: Lab, port: int, job_id: str, kind: str,
                      timeout: float = 15.0) -> tuple[dict[str, Any], dict[str, Any]]:
    """Wait until a step is 'running', its instance recorded and the worker
    itself reports the call as busy."""
    col = "val" if kind == "validation" else "gen"
    state_col = f"{kind}_state"
    deadline = time.time() + timeout
    last_j: dict[str, Any] | None = None
    while time.time() < deadline:
        last_j = job_on(lab, port, job_id)
        inst_key = last_j.get(f"{col}_instance")
        if last_j.get(state_col) == "running" and inst_key:
            h = worker_health(lab, inst_key)
            if h is not None and h.get("busy"):
                return last_j, h
        if last_j.get("status") == "failed":
            raise AssertionError(f"pinned job failed: {last_j.get('error')}")
        time.sleep(0.1)
    raise AssertionError(f"step {kind} of {job_id[:8]} never pinned; last={last_j}")


def db_events(db_path: str, job_id: str) -> list[dict[str, Any]]:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT id, ts, kind, detail FROM events ORDER BY id").fetchall()
    finally:
        conn.close()
    out = []
    for r in rows:
        try:
            detail = json.loads(r["detail"])
        except (ValueError, TypeError):
            detail = {"raw": r["detail"]}
        if isinstance(detail, dict) and detail.get("job_id") == job_id:
            out.append({"id": r["id"], "ts": r["ts"], "kind": r["kind"],
                        "detail": detail})
    return out


def db_job_raw(db_path: str, job_id: str) -> dict[str, Any]:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    finally:
        conn.close()
    if row is None:
        raise AssertionError(f"job {job_id} missing from DB")
    return dict(row)


def read_dispatcher_log(lab: Lab, name: str) -> list[dict[str, Any]]:
    path = os.path.join(lab.logs, f"dispatcher-{name}.log")
    entries: list[dict[str, Any]] = []
    if not os.path.exists(path):
        return entries
    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                entries.append(json.loads(line))
            except ValueError:
                continue
    return entries


def cleanup_stale_lab(config_path: str, run_dir: str) -> None:
    """Best-effort removal of HA processes left by a previously killed run."""
    pkill = shutil.which("pkill")
    if not pkill:
        return
    patterns = [
        r"artifact_platform[.]dispatcher.*" + re.escape(os.path.basename(config_path)),
        r"artifact_platform[.]worker_server.*" + re.escape(os.path.abspath(run_dir))
        + r"/artifacts",
        r"artifact_platform[.]worker_server.*--port (9111|9112|9211|9212)( |$)",
    ]
    for pat in patterns:
        try:
            subprocess.run([pkill, "-f", pat], capture_output=True, timeout=5)
        except (subprocess.SubprocessError, OSError):
            pass
    time.sleep(0.8)


# ---------------------------------------------------------------------------
# scenario
# ---------------------------------------------------------------------------

def scenario(lab: Lab, verbose: bool) -> None:
    pa = int(lab.config["dispatcher_ports"]["ha-a"])
    pb = int(lab.config["dispatcher_ports"]["ha-b"])
    names = ["ha-a", "ha-b"]
    ports = {"ha-a": pa, "ha-b": pb}
    CTX["ports"] = ports

    # ------------------------------------------------------------- H0 setup
    @check("H0 环境就绪: 4 个共用处理实例 + 2 个同时在线的调度进程")
    def _h0() -> str:
        lab.start_instances(reset=True)
        lab.start_dispatcher("ha-a", port=pa, threads=2)
        lab.start_dispatcher("ha-b", port=pb, threads=2)
        ha = http_call(pa, "GET", "/health", timeout=5)
        hb = http_call(pb, "GET", "/health", timeout=5)
        assert ha["dispatcher"] == "ha-a" and ha["ok"], ha
        assert hb["dispatcher"] == "ha-b" and hb["ok"], hb
        reg_a = lab.api("GET", "/dispatchers", port=pa)["dispatchers"]
        ids = {d["id"] for d in reg_a}
        assert {"ha-a", "ha-b"} <= ids, reg_a
        inst = lab.status(port=pa)["instances"]
        assert len(inst) == 4 and all(i["reachable"] for i in inst), inst
        CTX["h0_t"] = time.time()
        return ("schedulers ha-a=:{} pid={} / ha-b=:{} pid={}; "
                "shared workers generator-a/b:9111/9112 validator-a/b:9211/9212"
                ).format(pa, ha.get("pid"), pb, hb.get("pid"))

    # --------------------------------------------- H1 parallel dispatch
    @check("H1 并行派单: 6 个作业被两个调度进程同时派发, 每步只执行一次")
    def _h1() -> str:
        t0 = time.time()
        ids = []
        for i in range(3):
            ids.append(accept_fast(lab, pa, "eu-orders", f"H1-parallel-eu-{i}")["job_id"])
        for i in range(3):
            ids.append(accept_fast(lab, pb, "apac-orders", f"H1-parallel-apac-{i}")["job_id"])
        jobs = [lab.wait_job(jid, timeout=25, port=pa) for jid in ids]
        assert all(j["status"] == "completed" for j in jobs), [
            (j["job_id"][:8], j["status"]) for j in jobs]
        for j in jobs:
            assert j["gen_attempts"] == 1, (j["job_id"][:8], j["gen_attempts"])
            assert j["val_attempts"] == 1, (j["job_id"][:8], j["val_attempts"])
        raw = [db_job_raw(lab.db_path, j["job_id"]) for j in jobs]
        gen_owners = Counter(r["gen_dispatcher"] for r in raw)
        val_owners = Counter(r["val_dispatcher"] for r in raw)
        assert set(gen_owners) == {"ha-a", "ha-b"}, gen_owners
        assert set(val_owners) == {"ha-a", "ha-b"}, val_owners
        log_counts = {}
        for name in names:
            entries = read_dispatcher_log(lab, name)
            done = [e for e in entries if e.get("msg") in ("generated", "validated")]
            log_counts[name] = Counter(e.get("msg") for e in done)
            assert any(e.get("dispatcher") == name for e in done), name
        CTX["h1_jobs"] = ids
        CTX["h1_gen_owners"] = dict(gen_owners)
        CTX["h1_val_owners"] = dict(val_owners)
        return (
            f"6 jobs completed in {time.time() - t0:.1f}s, each step attempts=1\n"
            f"       DB 派单归属 generation={dict(gen_owners)} validation={dict(val_owners)}\n"
            f"       调度日志完成步数 ha-a={dict(log_counts['ha-a'])} "
            f"ha-b={dict(log_counts['ha-b'])}")

    # ------------------------------- H2 shared pause / batch / versions
    @check("H2 共享控制面: 暂停与批次进度经两个调度 API 和 SQLite 保持一致")
    def _h2() -> str:
        r = lab.release("v3", ["eu-orders", "us-orders", "apac-orders"],
                        batch_size=2, note="HA-shared-pause", port=pa)
        rid = r["round_id"]
        CTX["round_id"] = rid
        assert r["released"] == ["eu-orders", "us-orders"], r
        lab.round_action(rid, "pause", port=pa)
        # Read the paused round through the *other* scheduler's API.
        rounds_b = {x["id"]: x for x in lab.api("GET", "/rounds", port=pb)["rounds"]}
        assert rounds_b[rid]["status"] == "paused", rounds_b.get(rid)
        with sqlite3.connect(lab.db_path) as conn:
            conn.row_factory = sqlite3.Row
            db_status = conn.execute("SELECT status FROM rounds WHERE id=?", (rid,)).fetchone()["status"]
        assert db_status == "paused"
        je = accept_fast(lab, pb, "eu-orders", "HA2-paused-released-eu")
        ja = accept_fast(lab, pb, "apac-orders", "HA2-paused-unreleased-apac")
        assert je["accepted_version"] == "v3", je
        assert ja["accepted_version"] == "v1", ja
        CTX["h2_eu_v3_job"] = je["job_id"]
        CTX["h2_apac_v1_job"] = ja["job_id"]
        jed = lab.wait_job(je["job_id"], timeout=20, port=pb)
        jad = lab.wait_job(ja["job_id"], timeout=20, port=pb)
        assert jed["status"] == "completed" and jad["status"] == "completed"
        return (f"round {rid} target=v3 batch1=[eu-orders,us-orders]->v3, 已暂停\n"
                f"       经 :{pb} 读到 status=paused（SQLite 一致）；"
                f":{pb} 受理 eu={je['accepted_version']}（已放行批次）、"
                f"apac={ja['accepted_version']}（批次2未放行）")

    # ----------------- H3 scheduler kill: survivor dispatches to idle inst
    @check("H3 接管-派单: 杀掉一个调度进程后, 另一端在慢调用结束前派新作业到空闲实例")
    def _h3() -> str:
        sid = accept_fast(lab, pa, "eu-orders", "HA3-slow-validation-takeover",
                          gen_ms=150, val_ms=SLOW_VAL_MS, ahead=0.5)["job_id"]
        assert job_on(lab, pa, sid)["accepted_version"] == "v3"
        CTX["slow_job"] = sid
        sj, health = wait_step_pinned(lab, pa, sid, "validation", timeout=15)
        owner = sj["val_dispatcher"]
        pin_inst = sj["val_instance"]
        assert owner in names, sj
        CTX["slow_owner"] = owner
        CTX["slow_pin_instance"] = pin_inst
        slow_end_est = float(sj["val_started_at"]) + SLOW_VAL_MS / 1000.0
        CTX["slow_end_est"] = slow_end_est
        survivor = "ha-b" if owner == "ha-a" else "ha-a"
        sp = ports[survivor]
        CTX["survivor"] = survivor
        CTX["survivor_port"] = sp
        CTX["killed_port"] = ports[owner]
        CTX["h3_owner"] = owner
        CTX["h3_survivor"] = survivor
        print(f"       慢作业 {sid[:8]} 校验在 {pin_inst} 上执行 "
              f"(busy={health['current_call']}), 归属调度 {owner}; 立即 kill -9 {owner}")
        kill_t = time.time()
        CTX["h3_kill_t"] = kill_t
        lab.kill_dispatcher(owner)
        # Fresh ordinary job submitted to the survivor's API immediately.
        fid = accept_fast(lab, sp, "apac-orders", "HA3-fresh-to-idle-instance",
                           gen_ms=150, val_ms=150, ahead=0.1)["job_id"]
        CTX["fresh_job"] = fid
        fd = lab.wait_job(fid, timeout=20, port=sp)
        done_wall = time.time()
        assert fd["status"] == "completed", fd
        kill_to_done = done_wall - kill_t
        slack = slow_end_est - float(fd["updated_at"])
        assert kill_to_done < 6.0, f"survivor dispatch too slow: {kill_to_done:.1f}s"
        assert slack > 1.0, f"fresh job not before slow call end: slack={slack:.1f}s"
        assert fd["val_instance"] != pin_inst, (fd["val_instance"], pin_inst)
        assert fd["val_attempts"] == 1 and fd["gen_attempts"] == 1, fd
        entries = read_dispatcher_log(lab, survivor)
        assert any(e.get("job_id") == fid and e.get("msg") in
                   ("generated", "validated") and e.get("dispatcher") == survivor
                   for e in entries), "survivor log has no dispatch for fresh job"
        CTX["h3_kill_to_fresh_done"] = kill_to_done
        CTX["h3_slack"] = slack
        CTX["h3_fresh_val_instance"] = fd["val_instance"]
        return (
            f"停机后 {kill_to_done:.1f}s 新作业 {fid[:8]} 已完成于 {fd['val_instance']}"
            f"（慢调用钉住 {pin_inst}，两个校验实例一忙一闲）\n"
            f"       原慢调用预计在 {SLOW_VAL_MS/1000:.0f}s 处结束，新作业确认时间提前 "
            f"{slack:.1f}s；新作业 gen/val attempts=1，由 {survivor} 派单")

    # ----------------- H4 adopt in-flight result from surviving worker
    @check("H4 接管-接回结果: 存活实例上的在途校验被 survivor 接回, 全程不重复执行")
    def _h4() -> str:
        sid = CTX["slow_job"]
        sp = CTX["survivor_port"]
        pin = CTX["slow_pin_instance"]
        survivor = CTX["survivor"]
        sd = lab.wait_job(sid, timeout=25, port=sp)
        assert sd["status"] == "completed", sd
        assert sd["accepted_version"] == "v3"
        assert sd["gen_version_used"] == "v3" and sd["val_version_used"] == "v3", sd
        assert sd["val_attempts"] == 1, f"validation re-executed: {sd['val_attempts']}"
        assert sd["gen_attempts"] == 1, f"generation repeated: {sd['gen_attempts']}"
        evs = db_events(lab.db_path, sid)
        adopts = [e["detail"] for e in evs
                  if e["kind"] == "step_adopted" and e["detail"].get("step") == "validation"]
        assert adopts, f"no step_adopted event; kinds={[e['kind'] for e in evs]}"
        ad = adopts[-1]
        assert ad["adopter"] == survivor, ad
        assert ad["instance"] == pin, ad
        recs = http_call(
            {i["key"]: int(i["port"]) for i in lab.config["instances"]}[pin],
            "GET", f"/calls?job_id={sid}&step=validation", timeout=5)["calls"]
        assert len(recs) == 1 and recs[0]["status"] == "done", recs
        assert recs[0]["version"] == "v3" and recs[0]["body"]["result"], recs
        CTX["h4_adopt"] = ad
        return (
            f"慢作业 {sid[:8]} 由 {survivor} 从 {pin} 调用注册表接回结果并确认完成\n"
            f"       step_adopted: adopter={ad['adopter']} instance={ad['instance']}\n"
            f"       该作业 validation 实际调用次数 val_attempts=1；{pin} 的 /calls 中"
            f"只有 1 条 done 记录 -> 没有重复执行")

    # ----------------- H4b adopt an in-flight GENERATION result
    @check("H4b 接管-生成结果: 重启被停调度后, 慢生成的在途制品被另一端接回且只执行一次")
    def _h4b() -> str:
        # Bring the scheduler killed in H3 back under its original name/port so
        # the cluster is dual-active again; the next slow GENERATION may be
        # owned by either scheduler, and whichever owns it is then killed.
        h3_owner = CTX["h3_owner"]
        h3_port = CTX["ports"][h3_owner]
        lab.start_dispatcher(h3_owner, port=h3_port, threads=2)
        g = accept_fast(lab, CTX["survivor_port"], "partner-api",
                        "H4b-slow-generation-adoption",
                        gen_ms=8000, val_ms=150, ahead=0.2)["job_id"]
        assert job_on(lab, CTX["survivor_port"], g)["accepted_version"] == "v1"
        CTX["h4g_job"] = g
        gj, gh = wait_step_pinned(lab, CTX["survivor_port"], g, "generation", timeout=15)
        g_owner = gj["gen_dispatcher"]
        g_inst = gj["gen_instance"]
        assert g_owner in ("ha-a", "ha-b"), gj
        g_survivor = "ha-b" if g_owner == "ha-a" else "ha-a"
        g_sp = CTX["ports"][g_survivor]
        CTX["h4g_owner"] = g_owner
        CTX["h4g_survivor"] = g_survivor
        CTX["h4g_instance"] = g_inst
        print(f"       慢生成作业 {g[:8]} 在 {g_inst} 上执行 "
              f"(busy={gh['current_call']}), 归属 {g_owner}; kill -9 {g_owner}，"
              f"由 {g_survivor} 接回")
        lab.kill_dispatcher(g_owner)
        gd = lab.wait_job(g, timeout=30, port=g_sp)
        assert gd["status"] == "completed", gd
        assert gd["accepted_version"] == "v1"
        assert gd["gen_version_used"] == "v1" and gd["val_version_used"] == "v1", gd
        assert gd["gen_attempts"] == 1, f"generation re-executed: {gd['gen_attempts']}"
        assert gd["val_attempts"] == 1, f"validation re-executed: {gd['val_attempts']}"
        evs = db_events(lab.db_path, g)
        adopts = [e["detail"] for e in evs
                  if e["kind"] == "step_adopted" and e["detail"].get("step") == "generation"]
        assert adopts, f"no generation step_adopted event; kinds={[e['kind'] for e in evs]}"
        ad = adopts[-1]
        assert ad["adopter"] == g_survivor and ad["instance"] == g_inst, ad
        wport = {i["key"]: int(i["port"]) for i in lab.config["instances"]}[g_inst]
        recs = http_call(wport, "GET", f"/calls?job_id={g}&step=generation", timeout=5)["calls"]
        assert len(recs) == 1 and recs[0]["status"] == "done" and recs[0]["version"] == "v1", recs
        assert gd["artifact_path"] and os.path.exists(gd["artifact_path"])
        with open(gd["artifact_path"], encoding="utf-8") as fh:
            artifact = json.load(fh)
        assert artifact["rule_version"] == "v1" and artifact["job_id"] == g
        CTX["h4g_adopt"] = ad
        # From here on the sole live scheduler is g_survivor; point the rest
        # of the scenario (H5-H8 and the summary) at it.
        CTX["survivor"] = g_survivor
        CTX["survivor_port"] = g_sp
        CTX["killed_port"] = CTX["ports"][g_owner]
        return (
            f"慢生成 {g[:8]} 的制品由 {g_survivor} 从 {g_inst} 注册表接回并落库，"
            f"随后同一作业直接完成校验\n"
            f"       step_adopted(generation): adopter={ad['adopter']} instance={ad['instance']}；"
            f"gen_attempts=1、/calls 仅 1 条 done；制品内嵌 rule_version=v1")

    # ----------------- H5 worker instance death -> re-dispatch
    @check("H5 实例停机: 在途步骤随实例死亡后重派到存活实例完成")
    def _h5() -> str:
        sp = CTX["survivor_port"]
        s2 = accept_fast(lab, sp, "us-orders", "HA5-worker-kill-redispatch",
                         gen_ms=150, val_ms=WORKER_SLOW_MS, ahead=0.5)["job_id"]
        assert job_on(lab, sp, s2)["accepted_version"] == "v3"
        CTX["worker_down_job"] = s2
        j, h = wait_step_pinned(lab, sp, s2, "validation", timeout=15)
        vkilled = j["val_instance"]
        assert j["val_dispatcher"] == CTX["survivor"], j
        CTX["killed_worker"] = vkilled
        print(f"       作业 {s2[:8]} 校验在实例 {vkilled} 上慢执行 "
              f"({WORKER_SLOW_MS}ms)，kill -9 该处理实例")
        lab.kill_instance(vkilled)
        d = lab.wait_job(s2, timeout=30, port=sp)
        assert d["status"] == "completed", d
        assert d["val_instance"] != vkilled, (d["val_instance"], vkilled)
        assert d["val_attempts"] == 2, f"expected one died call + one retry, got {d['val_attempts']}"
        assert d["val_version_used"] == "v3" and d["accepted_version"] == "v3", d
        ev_kinds = [e["kind"] for e in db_events(lab.db_path, s2)]
        assert "step_error" in ev_kinds and "validated" in ev_kinds, ev_kinds
        CTX["h5_new_instance"] = d["val_instance"]
        return (f"被杀实例 {vkilled} 的在途校验中断；作业重派到 {d['val_instance']} "
                f"并完成\n       val_attempts=2（第1次随实例死亡，第2次为真实重派），"
                f"两步仍使用受理绑定版本 v3")

    # ----------------- H6 late result must not overwrite
    @check("H6 迟到结果防护: CAS 拒绝已确认作业的异版迟到结果, 状态与制品不变")
    def _h6() -> str:
        sid = CTX["slow_job"]
        sd = job_on(lab, CTX["survivor_port"], sid)
        art_path = sd["artifact_path"]
        assert art_path and os.path.exists(art_path), art_path
        with open(art_path, "rb") as fh:
            art_before = fh.read()
        st_before = os.stat(art_path)
        row_before = db_job_raw(lab.db_path, sid)
        # Simulate a late, contradictory result arriving from a stale caller.
        applied_v = commit_validation_result(
            lab.db_path, sid, version="v9-LATE", instance_key="ghost-instance",
            load_performed=True, validation_result={"bogus": True, "late": True},
            dispatcher_id="late-checker", adopted=False)
        applied_g = commit_generation_result(
            lab.db_path, sid, version="v9-LATE", instance_key="ghost-instance",
            load_performed=True, artifact_path=art_path,
            result={"bogus": True}, dispatcher_id="late-checker", adopted=False)
        assert applied_v is False and applied_g is False, (applied_v, applied_g)
        row_after = db_job_raw(lab.db_path, sid)
        for col in ("result", "val_version_used", "val_instance", "updated_at",
                    "generation_state", "validation_state", "status"):
            assert row_after[col] == row_before[col], (col, row_before[col], row_after[col])
        with open(art_path, "rb") as fh:
            art_after = fh.read()
        st_after = os.stat(art_path)
        assert hashlib.sha256(art_after).hexdigest() == hashlib.sha256(art_before).hexdigest()
        assert st_after.st_mtime_ns == st_before.st_mtime_ns
        ignored = [e["detail"] for e in db_events(lab.db_path, sid)
                   if e["kind"] == "late_result_ignored"]
        assert len(ignored) >= 2, ignored
        CTX["h6_ignored"] = len(ignored)
        return (f"对已确认的 {sid[:8]} 注入 v9-LATE 迟到结果: 两个 CAS 提交均返回 applied=False\n"
                f"       作业状态/结果/版本/updated_at 未变；制品 {os.path.basename(art_path)} "
                f"sha256 与 mtime 均未变；记录 {len(ignored)} 条 late_result_ignored 事件")

    # ----------------- H7 rollback sharing + bindings
    @check("H7 回退: 共享回退进度; 回退后新受理用恢复版本; 既有 v3 绑定不变")
    def _h7() -> str:
        rid = CTX["round_id"]
        sp = CTX["survivor_port"]
        rb = lab.round_action(rid, "rollback", port=sp)
        restored = {x["entrypoint_id"]: x["version"] for x in rb["restored"]}
        assert restored == {"eu-orders": "v1", "us-orders": "v1"}, restored
        vers = lab.current_versions(port=sp)
        assert vers["eu-orders"] == "v1" and vers["us-orders"] == "v1", vers
        assert vers["apac-orders"] == "v1", vers  # batch2 cancelled, never moved
        with sqlite3.connect(lab.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rstatus = conn.execute("SELECT status FROM rounds WHERE id=?", (rid,)).fetchone()["status"]
        assert rstatus == "rolled_back"
        n = accept_fast(lab, sp, "eu-orders", "HA7-after-rollback-restored-v1")
        assert n["accepted_version"] == "v1", n
        nd = lab.wait_job(n["job_id"], timeout=20, port=sp)
        assert nd["status"] == "completed"
        assert nd["accepted_version"] == "v1"
        assert nd["gen_version_used"] == "v1" and nd["val_version_used"] == "v1", nd
        # Existing bindings from before/during the rollback stay on v3.
        je = job_on(lab, sp, CTX["h2_eu_v3_job"])
        assert je["accepted_version"] == "v3"
        assert je["gen_version_used"] == "v3" and je["val_version_used"] == "v3", je
        s = job_on(lab, sp, CTX["slow_job"])
        assert s["val_version_used"] == "v3", s
        s2 = job_on(lab, sp, CTX["worker_down_job"])
        assert s2["val_version_used"] == "v3", s2
        CTX["h7_new_job"] = n["job_id"]
        return (f"经存活调度 :{sp} 回退 round {rid}: eu-orders/us-orders 恢复 pre 版本 v1，"
                f"apac 未放行批次取消仍 v1；round=rolled_back（共享 SQLite）\n"
                f"       回退后新作业 {n['job_id'][:8]} 受理即绑定 v1 且 gen/val=v1\n"
                f"       既有绑定保持不变: H2 暂停期 eu 作业、H4 接管慢作业、H5 重派作业 "
                f"全部按 v3 完成")

    # ----------------- H8 artifact saved -> validate directly
    @check("H8 制品接续: 已保存生成制品的作业直接校验, 不重复生成")
    def _h8() -> str:
        sp = CTX["survivor_port"]
        a = lab.api("POST", "/jobs", {
            "entrypoint_id": "internal-batch",
            "payload": {"case": "HA8-artifact-continuation"},
            "gen_delay_ms": 150, "val_delay_ms": 100, "hold_ms": 0,
            "validation_not_before": time.time() + 3.0,
        }, port=sp)
        aid = a["job_id"]
        assert a["accepted_version"] == "v1"
        gd = wait_pred(lab, sp, aid, lambda j: j["generation_state"] == "completed", 15)
        assert gd["artifact_path"] and os.path.exists(gd["artifact_path"]), gd
        assert gd["gen_attempts"] == 1, gd
        with open(gd["artifact_path"], encoding="utf-8") as fh:
            artifact = json.load(fh)
        assert artifact["rule_version"] == "v1", artifact
        final = lab.wait_job(aid, timeout=20, port=sp)
        assert final["status"] == "completed", final
        assert final["gen_attempts"] == 1, f"generation repeated: {final['gen_attempts']}"
        assert final["val_version_used"] == "v1", final
        vresult = final["result"]["validation"] if isinstance(final.get("result"), dict) else None
        assert vresult and vresult.get("artifact_digest"), final.get("result")
        CTX["h8_job"] = aid
        return (f"作业 {aid[:8]} 生成完成并原子落盘 {os.path.basename(gd['artifact_path'])}"
                f"（制品内 rule_version=v1）后，到点直接校验\n"
                f"       最终 gen_attempts=1（未重复生成），val 使用 v1 并读取了同一制品 digest")

    checks = [_h0, _h1, _h2, _h3, _h4, _h4b, _h5, _h6, _h7, _h8]
    for fn in checks:
        fn()

    if verbose:
        try:
            from artifact_platform.cli import render_status
            print("\n" + render_status(lab.status(port=CTX["survivor_port"])))
        except Exception as exc:  # noqa: BLE001
            print(f"(verbose status unavailable: {exc})")


def print_theme_summary() -> None:
    ok = sum(1 for _, passed, _ in RESULTS if passed)
    elapsed = time.time() - STARTED
    print("\n" + "=" * 78)
    print("能力验证摘要（并行派单 / 故障接管 / 回退与版本）")
    print("-" * 78)
    h1g = CTX.get("h1_gen_owners", {})
    h1v = CTX.get("h1_val_owners", {})
    print(f"  ① 并行派单  {'PASS' if set(h1g) == {'ha-a','ha-b'} and set(h1v) == {'ha-a','ha-b'} else 'CHECK'}")
    print(f"     两个调度进程同时派单: gen 归属 {h1g} / val 归属 {h1v}")
    print(f"  ② 接管      {'PASS' if CTX.get('h4_adopt') and CTX.get('h4g_adopt') else 'CHECK'}")
    if CTX.get("h3_kill_to_fresh_done") is not None:
        print(f"     调度 {CTX.get('h3_owner')} 停机后, 存活方 {CTX.get('h3_survivor')} "
              f"{CTX['h3_kill_to_fresh_done']:.1f}s 内把新作业派到空闲实例 "
              f"{CTX.get('h3_fresh_val_instance')}（比原慢调用结束提前 "
              f"{CTX.get('h3_slack', 0):.1f}s）")
    if CTX.get("h4_adopt"):
        print(f"     在途【校验】由 {CTX['h4_adopt']['adopter']} 从存活实例 "
              f"{CTX['h4_adopt']['instance']} 接回, val_attempts=1 无重复执行")
    if CTX.get("h4g_adopt"):
        print(f"     在途【生成】(重启对端后再次杀调度) 由 {CTX['h4g_adopt']['adopter']} "
              f"从 {CTX['h4g_adopt']['instance']} 接回制品, gen_attempts=1 且接续校验完成")
    if CTX.get("h5_new_instance"):
        print(f"     处理实例 {CTX.get('killed_worker')} 停机后, 未完成步骤重派到 "
              f"{CTX['h5_new_instance']} 完成（attempts=2）；迟到异版结果被 CAS 拒绝 "
              f"({CTX.get('h6_ignored', 0)} 条记录)")
    print(f"  ③ 回退/版本 {'PASS' if CTX.get('h7_new_job') else 'CHECK'}")
    print("     暂停/批次/回退进度共用 SQLite；回退 eu/us -> v1；回退后新作业绑定 v1；"
          "既有 v3 绑定(S/H2/H5)全部按 v3 完成；已存制品作业 gen_attempts=1 直接校验")
    print("-" * 78)
    print(f"HA DRILL RESULT: {ok}/{len(RESULTS)} checks passed in {elapsed:.1f}s")
    for name, passed, _ in RESULTS:
        print(f"  {'PASS' if passed else 'FAIL'}  {name}")
    if elapsed > BUDGET_SECONDS:
        print(f"  BUDGET FAILURE: exceeded the {BUDGET_SECONDS:.0f} s offline budget "
              f"({elapsed:.1f}s)")
    else:
        print(f"  within the {BUDGET_SECONDS:.0f} s budget ({elapsed:.1f}s)")
    print("=" * 78)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    ap.add_argument("--config", default=os.path.join(here, "config", "ha.json"))
    # State defaults to the local native filesystem (the OS temp dir).  The
    # /workspace tree in this lab is a host-shared 'fakeowner' mount whose
    # locking is unreliable for two processes hammering SQLite/WAL; the drill
    # itself is fully offline and only needs a private, fast state dir.
    ap.add_argument("--run-dir",
                     default=os.path.join(tempfile.gettempdir(),
                                          "artifact-platform-ha"),
                     help="state/log/artifact directory (default: "
                          "$TMPDIR/artifact-platform-ha)")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    cleanup_stale_lab(args.config, args.run_dir)
    if os.path.exists(args.run_dir):
        shutil.rmtree(args.run_dir)
    os.makedirs(args.run_dir, exist_ok=True)

    lab = Lab(args.config, args.run_dir)
    fatal: Exception | None = None
    try:
        scenario(lab, args.verbose)
    except Exception as exc:  # noqa: BLE001 - report and still clean up
        fatal = exc
        print(f"[FATAL] scenario aborted: {type(exc).__name__}: {exc}")
        traceback.print_exc()
    finally:
        lab.stop_all()
        print(f"\nlogs and state kept under {args.run_dir} "
              f"(logs in {os.path.join(args.run_dir, 'logs')})")

    print_theme_summary()
    ok = sum(1 for _, passed, _ in RESULTS if passed)
    elapsed = time.time() - STARTED
    if fatal is not None or ok != len(RESULTS) or elapsed > BUDGET_SECONDS:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
