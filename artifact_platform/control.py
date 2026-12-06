"""Release / pause / resume / rollback state machine.

A *round* releases one target version across a selected set of entrypoints,
in batches.  Each entrypoint remembers the version it held when the round
started (pre_version); rollback restores exactly that.

Semantics implemented here:

* accept a new job: atomically read the entrypoint's current version and insert
  the job bound to it (single BEGIN IMMEDIATE transaction, so a concurrent
  batch release cannot interleave between the read and the insert).
* pause: no further batches are released; already-released entrypoints keep
  accepting the target version, later batches keep accepting their old version.
* resume: release the next batch.
* rollback round: every entrypoint the round had already moved returns to its
  own pre_version; unreleased ones are cancelled untouched.  New jobs accepted
  after the rollback commit immediately see the restored versions.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from typing import Any

from . import db


class ControlError(Exception):
    def __init__(self, message: str, status: int = 409):
        super().__init__(message)
        self.status = status


def _entrypoint_versions(conn, ids: list[str]) -> dict[str, dict[str, str]]:
    rows = conn.execute(
        "SELECT id, name, current_version FROM entrypoints WHERE id IN (%s)"
        % ",".join("?" * len(ids)),
        ids,
    ).fetchall()
    return {
        r["id"]: {"id": r["id"], "name": r["name"], "current_version": r["current_version"]}
        for r in rows
    }


def accept_job(
    path: str,
    entrypoint_id: str,
    payload: Any,
    gen_delay_ms: int = 0,
    val_delay_ms: int = 0,
    validation_not_before: float | None = None,
    hold_ms: int = -1,
) -> dict[str, Any]:
    from .worker_server import choose_hold_ms

    hold = hold_ms if hold_ms >= 0 else choose_hold_ms(val_delay_ms)
    job_id = uuid.uuid4().hex
    t = db.now()
    not_before = validation_not_before if validation_not_before is not None else t + hold / 1000.0
    with db.tx(path) as conn:
        ep = conn.execute(
            "SELECT current_version FROM entrypoints WHERE id=?", (entrypoint_id,)
        ).fetchone()
        if ep is None:
            raise ControlError(f"unknown entrypoint {entrypoint_id!r}", 400)
        version = ep["current_version"]
        conn.execute(
            """INSERT INTO jobs(
                id, entrypoint_id, accepted_at, accepted_version, payload, status,
                generation_state, validation_state, validation_not_before,
                gen_delay_ms, val_delay_ms, hold_ms, created_at, updated_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                job_id, entrypoint_id, t, version,
                json.dumps(payload, ensure_ascii=False), "accepted",
                "pending", "pending", not_before,
                int(gen_delay_ms), int(val_delay_ms), int(hold), t, t,
            ),
        )
        db.event(conn, "job_accepted", {
            "job_id": job_id, "entrypoint_id": entrypoint_id, "version": version,
            "hold_ms": hold,
        })
    return {
        "job_id": job_id,
        "entrypoint_id": entrypoint_id,
        "accepted_version": version,
        "hold_ms": hold,
    }


def _round_status(conn, round_id: int) -> dict[str, Any]:
    r = conn.execute("SELECT * FROM rounds WHERE id=?", (round_id,)).fetchone()
    if r is None:
        return {}
    eps = conn.execute(
        "SELECT * FROM round_entrypoints WHERE round_id=? ORDER BY batch_index, entrypoint_id",
        (round_id,),
    ).fetchall()
    batches = conn.execute(
        "SELECT * FROM batches WHERE round_id=? ORDER BY batch_index", (round_id,)
    ).fetchall()
    return {
        "round": dict(r),
        "entrypoints": [dict(e) for e in eps],
        "batches": [dict(b) for b in batches],
    }


def start_round(
    path: str,
    target_version: str,
    entrypoint_ids: list[str],
    batch_size: int = 2,
    note: str | None = None,
) -> dict[str, Any]:
    if not target_version:
        raise ControlError("target_version is required", 400)
    if batch_size < 1:
        raise ControlError("batch_size must be >= 1", 400)
    ids = list(dict.fromkeys(entrypoint_ids))
    if not ids:
        raise ControlError("select at least one entrypoint", 400)
    t = db.now()
    with db.tx(path) as conn:
        active = conn.execute(
            "SELECT id, status FROM rounds WHERE status IN ('running','paused')"
            " ORDER BY id LIMIT 1"
        ).fetchone()
        if active is not None:
            raise ControlError(
                f"round {active['id']} is still {active['status']}; resume and finish it "
                "or roll it back before starting a new round"
            )
        found = _entrypoint_versions(conn, ids)
        missing = [i for i in ids if i not in found]
        if missing:
            raise ControlError(f"unknown entrypoints: {missing}", 400)
        cur = conn.execute(
            "INSERT INTO rounds(target_version, status, batch_size, note, created_at, updated_at)"
            " VALUES (?,?,?,?,?,?)",
            (target_version, "running", batch_size, note, t, t),
        )
        round_id = cur.lastrowid
        for index, ep_id in enumerate(ids):
            pre = found[ep_id]["current_version"]
            batch_index = (index // batch_size) + 1
            conn.execute(
                "INSERT INTO round_entrypoints(round_id, entrypoint_id, pre_version,"
                " target_version, status, batch_index) VALUES (?,?,?,?, 'pending', ?)",
                (round_id, ep_id, pre, target_version, batch_index),
            )
            conn.execute(
                "INSERT OR IGNORE INTO batches(round_id, batch_index, status) VALUES (?,?, 'pending')",
                (round_id, batch_index),
            )
        db.event(conn, "round_started", {
            "round_id": round_id, "target_version": target_version,
            "entrypoints": ids, "batch_size": batch_size,
        })
        released = _release_next_batch_locked(conn, round_id)
        db.event(conn, "batch_released", released)
        return {"round_id": round_id, **released}


def _release_next_batch_locked(conn, round_id: int) -> dict[str, Any]:
    r = conn.execute("SELECT * FROM rounds WHERE id=?", (round_id,)).fetchone()
    if r is None:
        raise ControlError(f"round {round_id} not found", 404)
    if r["status"] == "paused":
        raise ControlError("round is paused; resume before releasing", 409)
    if r["status"] not in ("running",):
        raise ControlError(f"round is {r['status']}; nothing to release", 409)
    batch = conn.execute(
        "SELECT batch_index FROM batches WHERE round_id=? AND status='pending'"
        " ORDER BY batch_index LIMIT 1",
        (round_id,),
    ).fetchone()
    if batch is None:
        conn.execute(
            "UPDATE rounds SET status='completed', updated_at=? WHERE id=?",
            (db.now(), round_id),
        )
        return {"round_id": round_id, "released": [], "batch_index": None, "completed": True}
    bindex = batch["batch_index"]
    t = db.now()
    eps = conn.execute(
        "SELECT entrypoint_id FROM round_entrypoints WHERE round_id=? AND batch_index=?"
        " AND status='pending'",
        (round_id, bindex),
    ).fetchall()
    for ep in eps:
        conn.execute(
            "UPDATE entrypoints SET current_version=?, updated_at=? WHERE id=?",
            (r["target_version"], t, ep["entrypoint_id"]),
        )
        conn.execute(
            "UPDATE round_entrypoints SET status='released', released_at=?"
            " WHERE round_id=? AND entrypoint_id=?",
            (t, round_id, ep["entrypoint_id"]),
        )
    conn.execute(
        "UPDATE batches SET status='released', released_at=? WHERE round_id=? AND batch_index=?",
        (t, round_id, bindex),
    )
    remaining = conn.execute(
        "SELECT COUNT(*) AS n FROM batches WHERE round_id=? AND status='pending'",
        (round_id,),
    ).fetchone()["n"]
    if remaining == 0:
        conn.execute(
            "UPDATE rounds SET status='completed', updated_at=? WHERE id=?",
            (t, round_id),
        )
    else:
        conn.execute("UPDATE rounds SET updated_at=? WHERE id=?", (t, round_id))
    return {
        "round_id": round_id,
        "batch_index": bindex,
        "released": [e["entrypoint_id"] for e in eps],
        "completed": remaining == 0,
    }


def release_next(path: str, round_id: int) -> dict[str, Any]:
    with db.tx(path) as conn:
        out = _release_next_batch_locked(conn, round_id)
        db.event(conn, "batch_released", out)
        return out


def pause_round(path: str, round_id: int) -> dict[str, Any]:
    with db.tx(path) as conn:
        r = conn.execute("SELECT * FROM rounds WHERE id=?", (round_id,)).fetchone()
        if r is None:
            raise ControlError(f"round {round_id} not found", 404)
        if r["status"] != "running":
            raise ControlError(f"round is {r['status']}; only running can be paused", 409)
        conn.execute(
            "UPDATE rounds SET status='paused', updated_at=? WHERE id=?", (db.now(), round_id)
        )
        db.event(conn, "round_paused", {"round_id": round_id})
        return _round_status(conn, round_id)


def resume_round(path: str, round_id: int) -> dict[str, Any]:
    with db.tx(path) as conn:
        r = conn.execute("SELECT * FROM rounds WHERE id=?", (round_id,)).fetchone()
        if r is None:
            raise ControlError(f"round {round_id} not found", 404)
        if r["status"] != "paused":
            raise ControlError(f"round is {r['status']}; only paused can be resumed", 409)
        conn.execute(
            "UPDATE rounds SET status='running', updated_at=? WHERE id=?", (db.now(), round_id)
        )
        db.event(conn, "round_resumed", {"round_id": round_id})
        return _round_status(conn, round_id)


def rollback_round(path: str, round_id: int) -> dict[str, Any]:
    t = db.now()
    with db.tx(path) as conn:
        r = conn.execute("SELECT * FROM rounds WHERE id=?", (round_id,)).fetchone()
        if r is None:
            raise ControlError(f"round {round_id} not found", 404)
        if r["status"] not in ("running", "paused", "completed"):
            raise ControlError(f"round is {r['status']}; cannot roll back", 409)
        latest = conn.execute("SELECT MAX(id) AS m FROM rounds").fetchone()["m"]
        if round_id != latest:
            raise ControlError(
                "only the most recent round can be rolled back; a newer round has "
                "already changed these entrypoints", 409)
        released = conn.execute(
            "SELECT entrypoint_id, pre_version FROM round_entrypoints"
            " WHERE round_id=? AND status='released'",
            (round_id,),
        ).fetchall()
        restored = []
        for ep in released:
            conn.execute(
                "UPDATE entrypoints SET current_version=?, updated_at=? WHERE id=?",
                (ep["pre_version"], t, ep["entrypoint_id"]),
            )
            conn.execute(
                "UPDATE round_entrypoints SET status='rolled_back'"
                " WHERE round_id=? AND entrypoint_id=?",
                (round_id, ep["entrypoint_id"]),
            )
            restored.append({"entrypoint_id": ep["entrypoint_id"], "version": ep["pre_version"]})
        cancelled = conn.execute(
            "SELECT entrypoint_id FROM round_entrypoints"
            " WHERE round_id=? AND status='pending'",
            (round_id,),
        ).fetchall()
        conn.execute(
            "UPDATE round_entrypoints SET status='cancelled'"
            " WHERE round_id=? AND status='pending'",
            (round_id,),
        )
        conn.execute(
            "UPDATE batches SET status='cancelled' WHERE round_id=? AND status='pending'",
            (round_id,),
        )
        conn.execute(
            "UPDATE rounds SET status='rolled_back', rolled_back_at=?, updated_at=? WHERE id=?",
            (t, t, round_id),
        )
        db.event(conn, "round_rolled_back", {
            "round_id": round_id,
            "restored": restored,
            "cancelled": [e["entrypoint_id"] for e in cancelled],
        })
        return {
            "round_id": round_id,
            "restored": restored,
            "cancelled": [e["entrypoint_id"] for e in cancelled],
        }


# ---------------------------------------------------------------------------
# Instance drain / explicit re-admission
# ---------------------------------------------------------------------------

def _instance_row(conn, key: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM instance_states WHERE key=?", (key,)).fetchone()
    if row is None:
        raise ControlError(f"unknown instance {key!r}", 404)
    return row


def request_drain(path: str, key: str) -> dict[str, Any]:
    """Persist 'draining' for an instance.  Idempotent per instance.

    The dispatcher turns this into an acknowledgement (``ack_drain``) once it
    can guarantee no *new* call will be started on the instance; any call that
    already started is left alone to finish.
    """
    t = db.now()
    with db.tx(path) as conn:
        row = _instance_row(conn, key)
        if row["state"] == "active":
            conn.execute(
                "UPDATE instance_states SET state='draining', drain_requested_at=?,"
                " drained_at=NULL, updated_at=? WHERE key=?",
                (t, t, key),
            )
            db.event(conn, "instance_drain_requested", {"instance": key})
        else:
            conn.execute(
                "UPDATE instance_states SET drain_requested_at="
                "COALESCE(drain_requested_at, ?), updated_at=? WHERE key=?",
                (t, t, key),
            )
        return dict(_instance_row(conn, key))


def ack_drain(path: str, key: str, in_flight: str | None = None) -> dict[str, Any]:
    """Record that the dispatcher has stopped placing new calls on the instance.

    Deliberately independent of whether a call is still running: the operator
    gets the confirmation immediately, and the same instance is never used for a
    new call afterwards.
    """
    t = db.now()
    with db.tx(path) as conn:
        row = _instance_row(conn, key)
        if row["state"] == "active":
            raise ControlError(
                f"instance {key!r} is still active; request a drain before acking", 409)
        if row["drain_acked_at"] is None:
            conn.execute(
                "UPDATE instance_states SET drain_acked_at=?, updated_at=? WHERE key=?",
                (t, t, key),
            )
            db.event(conn, "instance_drain_acked", {
                "instance": key, "in_flight": in_flight, "state": row["state"],
            })
        return dict(_instance_row(conn, key))


def mark_instance_drained(path: str, key: str) -> dict[str, Any]:
    """The instance has no call in flight and will receive none: safe to stop."""
    t = db.now()
    with db.tx(path) as conn:
        row = _instance_row(conn, key)
        if row["state"] != "draining":
            return dict(row)
        conn.execute(
            "UPDATE instance_states SET state='drained', drained_at=?, updated_at=?"
            " WHERE key=?",
            (t, t, key),
        )
        db.event(conn, "instance_drained", {"instance": key})
        return dict(_instance_row(conn, key))


def resume_instance(path: str, key: str) -> dict[str, Any]:
    """Explicitly put an instance back into rotation.

    This is the *only* transition that re-admits a drained instance: neither a
    dispatcher restart nor a worker process restart changes the persisted state.
    """
    t = db.now()
    with db.tx(path) as conn:
        row = _instance_row(conn, key)
        if row["state"] != "active":
            conn.execute(
                "UPDATE instance_states SET state='active', resumed_at=?, updated_at=?"
                " WHERE key=?",
                (t, t, key),
            )
            db.event(conn, "instance_resumed", {"instance": key})
        return dict(_instance_row(conn, key))


def instance_states(path: str) -> dict[str, dict[str, Any]]:
    with db.read(path) as conn:
        return {r["key"]: dict(r)
                for r in conn.execute("SELECT * FROM instance_states ORDER BY key")}


def list_entrypoints(path: str) -> list[dict[str, Any]]:
    with db.read(path) as conn:
        rows = conn.execute("SELECT * FROM entrypoints ORDER BY id").fetchall()
        return [dict(r) for r in rows]


def list_rounds(path: str) -> list[dict[str, Any]]:
    with db.read(path) as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM rounds ORDER BY id").fetchall()]


def list_round_details(path: str) -> list[dict[str, Any]]:
    with db.read(path) as conn:
        out = []
        for r in conn.execute("SELECT * FROM rounds ORDER BY id").fetchall():
            detail = dict(r)
            st = _round_status(conn, r["id"])
            detail["entrypoints"] = st["entrypoints"]
            detail["batches"] = st["batches"]
            out.append(detail)
        return out


def list_jobs(path: str, query: dict[str, str] | None = None) -> list[dict[str, Any]]:
    query = query or {}
    sql = "SELECT * FROM jobs"
    where, params = [], []
    for field in ("entrypoint_id", "status", "accepted_version", "gen_version_used",
                  "val_version_used"):
        if field in query:
            where.append(f"{field}=?")
            params.append(query[field])
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY accepted_at ASC"
    with db.read(path) as conn:
        return [_job_row(r) for r in conn.execute(sql, params)]


def get_job(path: str, job_id: str) -> dict[str, Any] | None:
    with db.read(path) as conn:
        row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    return _job_row(row) if row else None


def _job_row(row) -> dict[str, Any]:
    job = dict(row)
    job["job_id"] = job["id"]
    job["payload"] = db.json_load(job.get("payload"), {})
    job["result"] = db.json_load(job.get("result"))
    return job


def platform_status(path: str) -> dict[str, Any]:
    """Human-facing view: effective versions, batch progress, per-job step versions."""
    details = list_round_details(path)
    jobs = list_jobs(path)
    with db.read(path) as conn:
        eps = [dict(r) for r in conn.execute("SELECT * FROM entrypoints ORDER BY id")]
    by_ep: dict[str, dict[str, Any]] = {}
    for rnd in details:
        for e in rnd["entrypoints"]:
            by_ep.setdefault(e["entrypoint_id"], []).append({
                "round_id": rnd["id"],
                "target_version": e["target_version"],
                "pre_version": e["pre_version"],
                "status": e["status"],
                "batch_index": e["batch_index"],
            })
    for ep in eps:
        ep["rollout"] = by_ep.get(ep["id"], [])
    return {
        "entrypoints": eps,
        "rounds": details,
        "jobs": [{
            "job_id": j["job_id"],
            "entrypoint_id": j["entrypoint_id"],
            "status": j["status"],
            "accepted_version": j["accepted_version"],
            "generation": {"state": j["generation_state"], "version_used": j["gen_version_used"],
                           "instance": j["gen_instance"]},
            "validation": {"state": j["validation_state"], "version_used": j["val_version_used"],
                           "instance": j["val_instance"]},
        } for j in jobs],
    }
