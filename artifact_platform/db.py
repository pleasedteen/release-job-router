"""SQLite persistence for the artifact platform.

Everything the platform needs to survive a restart lives here: entrypoint
versions, release rounds and batch progress, job acceptance bindings, per-step
state/results, and the event log.  SQLite runs in WAL mode so the dispatcher's
scheduler thread, API threads, and status readers can work concurrently.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
from contextlib import contextmanager
from typing import Any, Iterable, Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS entrypoints (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL,
    current_version TEXT NOT NULL,
    updated_at      REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS rounds (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    target_version TEXT NOT NULL,
    status         TEXT NOT NULL,          -- running|paused|rolled_back|completed
    batch_size     INTEGER NOT NULL,
    note           TEXT,
    created_at     REAL NOT NULL,
    updated_at     REAL NOT NULL,
    rolled_back_at REAL
);

CREATE TABLE IF NOT EXISTS round_entrypoints (
    round_id       INTEGER NOT NULL REFERENCES rounds(id),
    entrypoint_id  TEXT NOT NULL REFERENCES entrypoints(id),
    pre_version    TEXT NOT NULL,
    target_version TEXT NOT NULL,
    status         TEXT NOT NULL,          -- pending|released|rolled_back|cancelled
    batch_index    INTEGER NOT NULL,
    released_at    REAL,
    PRIMARY KEY (round_id, entrypoint_id)
);

CREATE TABLE IF NOT EXISTS batches (
    round_id   INTEGER NOT NULL REFERENCES rounds(id),
    batch_index INTEGER NOT NULL,
    status     TEXT NOT NULL,              -- pending|released|rolled_back|cancelled
    released_at REAL,
    PRIMARY KEY (round_id, batch_index)
);

CREATE TABLE IF NOT EXISTS jobs (
    id                    TEXT PRIMARY KEY,
    entrypoint_id         TEXT NOT NULL,
    accepted_at           REAL NOT NULL,
    accepted_version      TEXT NOT NULL,
    payload               TEXT NOT NULL,
    status                TEXT NOT NULL,   -- accepted|generating|generated|validating|completed|failed
    generation_state      TEXT NOT NULL,   -- pending|running|completed|failed
    validation_state      TEXT NOT NULL,   -- pending|running|completed|failed
    validation_not_before REAL NOT NULL,
    gen_delay_ms          INTEGER NOT NULL DEFAULT 0,
    val_delay_ms          INTEGER NOT NULL DEFAULT 0,
    hold_ms               INTEGER NOT NULL DEFAULT -1,
    gen_attempts          INTEGER NOT NULL DEFAULT 0,
    val_attempts          INTEGER NOT NULL DEFAULT 0,
    gen_lease_until       REAL,
    val_lease_until       REAL,
    gen_retry_at          REAL NOT NULL DEFAULT 0,
    val_retry_at          REAL NOT NULL DEFAULT 0,
    gen_started_at        REAL,
    val_started_at        REAL,
    gen_version_used      TEXT,
    val_version_used      TEXT,
    gen_instance          TEXT,
    val_instance          TEXT,
    gen_load_performed    INTEGER,
    val_load_performed    INTEGER,
    artifact_path         TEXT,
    result                TEXT,
    error                 TEXT,
    cancel_requested_at   REAL,
    cancelled_at          REAL,
    cancel_stage          TEXT,          -- generation-queue|generation|validation-queue|validation
    cancel_reason         TEXT,
    cancel_by             TEXT,
    created_at            REAL NOT NULL,
    updated_at            REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id     INTEGER PRIMARY KEY AUTOINCREMENT,
    ts     REAL NOT NULL,
    kind   TEXT NOT NULL,
    detail TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_entrypoint ON jobs(entrypoint_id);
CREATE INDEX IF NOT EXISTS idx_round_eps_round ON round_entrypoints(round_id);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
"""


def now() -> float:
    return time.time()


# Columns added after the first release of the schema.  CREATE TABLE IF NOT
# EXISTS does not upgrade an existing database, so init_db applies these.
JOB_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("cancel_requested_at", "REAL"),
    ("cancelled_at", "REAL"),
    ("cancel_stage", "TEXT"),
    ("cancel_reason", "TEXT"),
    ("cancel_by", "TEXT"),
)


def migrate(conn: sqlite3.Connection) -> None:
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
    for column, decl in JOB_MIGRATIONS:
        if column not in cols:
            conn.execute(f"ALTER TABLE jobs ADD COLUMN {column} {decl}")


def connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=10.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=10000")
    conn.execute("PRAGMA synchronous=FULL")
    return conn


@contextmanager
def tx(path: str) -> Iterator[sqlite3.Connection]:
    """An immediate write transaction.  BEGIN IMMEDIATE serialises writers,
    which makes "read entrypoint version + insert job" atomic relative to a
    concurrent release/rollback batch."""
    conn = connect(path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


@contextmanager
def read(path: str) -> Iterator[sqlite3.Connection]:
    conn = connect(path)
    try:
        yield conn
    finally:
        conn.close()


def init_db(path: str, entrypoints: Iterable[dict[str, Any]], reset: bool = False) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    if reset:
        for suffix in ("", "-wal", "-shm"):
            try:
                os.remove(path + suffix)
            except FileNotFoundError:
                pass
    conn = connect(path)
    try:
        conn.executescript(SCHEMA)
        migrate(conn)
        conn.execute("BEGIN IMMEDIATE")
        existing = {
            row["id"]: row["current_version"]
            for row in conn.execute("SELECT id, current_version FROM entrypoints")
        }
        for ep in entrypoints:
            ep_id = ep["id"]
            name = ep.get("name", ep_id)
            if ep_id in existing:
                # Never reset an entrypoint that already has rollout history.
                conn.execute(
                    "UPDATE entrypoints SET name=? WHERE id=?", (name, ep_id)
                )
                continue
            initial = ep.get("initial_version", "v0")
            conn.execute(
                "INSERT INTO entrypoints(id, name, current_version, updated_at) VALUES (?,?,?,?)",
                (ep_id, name, initial, now()),
            )
        conn.execute("COMMIT")
        event(conn, "db_init", {"db": os.path.abspath(path)})
    finally:
        conn.close()


def event(conn: sqlite3.Connection, kind: str, detail: Any) -> None:
    if not isinstance(detail, str):
        detail = json.dumps(detail, ensure_ascii=False, sort_keys=True)
    conn.execute(
        "INSERT INTO events(ts, kind, detail) VALUES (?,?,?)", (now(), kind, detail)
    )


def json_load(value: str | None, default: Any = None) -> Any:
    if value is None:
        return default
    try:
        return json.loads(value)
    except (ValueError, TypeError):
        return default


def rewind_incomplete_steps(path: str, logger=None) -> dict[str, int]:
    """After a dispatcher restart, no dispatcher-owned call is in flight any more.

    Steps that were 'running' in the DB are re-dispatched.  This is safe because
    generation and validation are idempotent for a given (job, bound version):
    the artifact/validation result is a pure function of the version, payload and
    attempt number.  Artifact writes are atomic (temp file + rename).  A generation
    that had already committed 'completed' is left alone, so validation continues
    from the saved artifact and is not repeated.

    Cancelled jobs are never rewound: their terminal state is 'cancelled' and the
    scheduler claim queries only look at 'pending' step states.  A cancelled job
    whose step was still marked 'running' (cancel committed while a call was in
    flight and the dispatcher died before reconciling it) is fixed up by
    :func:`recover_cancelled_steps`.
    """
    counts = {"generation": 0, "validation": 0}
    with tx(path) as conn:
        cur = conn.execute(
            "UPDATE jobs SET generation_state='pending', gen_lease_until=NULL, "
            "status=CASE WHEN generation_state='running' THEN 'accepted' ELSE status END, "
            "updated_at=? WHERE generation_state='running' AND status<>'cancelled'",
            (now(),),
        )
        counts["generation"] = cur.rowcount
        cur = conn.execute(
            "UPDATE jobs SET validation_state='pending', val_lease_until=NULL, "
            "status=CASE WHEN validation_state='running' THEN 'generated' ELSE status END, "
            "updated_at=? WHERE validation_state='running' AND status<>'cancelled'",
            (now(),),
        )
        counts["validation"] = cur.rowcount
        if counts["generation"] or counts["validation"]:
            event(conn, "dispatcher_recovery", counts)
    if logger and (counts["generation"] or counts["validation"]):
        logger("recovered in-flight steps: {}".format(counts))
    return counts


def recover_cancelled_steps(path: str, logger=None) -> dict[str, int]:
    """Make every step of an already-cancelled job terminal ('cancelled').

    Runs at dispatcher startup and is the restart guarantee for the
    cancel/complete race.  A cancel through :func:`control.cancel_job` flips
    pending steps in the same transaction that commits 'cancelled'; only a step
    that was 'running' (a worker call in flight) can be left behind if the old
    dispatcher dies before reconciliation.  We nevertheless close over both
    'running' and 'pending' here so no cancelled job can ever be claimed or
    re-dispatched, regardless of how the residue arose.
    """
    counts = {"generation": 0, "validation": 0}
    with tx(path) as conn:
        cur = conn.execute(
            "UPDATE jobs SET generation_state='cancelled', gen_lease_until=NULL,"
            " updated_at=? WHERE status='cancelled'"
            " AND generation_state IN ('running','pending')",
            (now(),),
        )
        counts["generation"] = cur.rowcount
        cur = conn.execute(
            "UPDATE jobs SET validation_state='cancelled', val_lease_until=NULL,"
            " updated_at=? WHERE status='cancelled'"
            " AND validation_state IN ('running','pending')",
            (now(),),
        )
        counts["validation"] = cur.rowcount
        if counts["generation"] or counts["validation"]:
            event(conn, "cancelled_steps_recovered", counts)
    if logger and (counts["generation"] or counts["validation"]):
        logger("reconciled cancelled steps: {}".format(counts))
    return counts
