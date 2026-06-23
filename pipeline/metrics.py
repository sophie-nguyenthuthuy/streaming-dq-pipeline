"""Tiny SQLite metrics sink shared between the consumer (writer) and the
Streamlit dashboard (reader). WAL mode lets them run concurrently."""
from __future__ import annotations

import sqlite3
from pathlib import Path

from .config import METRICS_DB, ensure_dirs

_SCHEMA = """
CREATE TABLE IF NOT EXISTS batch_metrics (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    ts        REAL NOT NULL,
    n_total   INTEGER NOT NULL,
    n_passed  INTEGER NOT NULL,
    n_failed  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS check_failures (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    ts        REAL NOT NULL,
    label     TEXT NOT NULL,
    count     INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS violations (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         REAL NOT NULL,
    vehicle_id TEXT,
    errors     TEXT,
    payload    TEXT
);
CREATE TABLE IF NOT EXISTS alerts (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    ts        REAL NOT NULL,
    severity  TEXT NOT NULL,
    message   TEXT NOT NULL
);
"""


def connect(db: Path | None = None) -> sqlite3.Connection:
    ensure_dirs()
    conn = sqlite3.connect(str(db or METRICS_DB), timeout=10)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.row_factory = sqlite3.Row
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(_SCHEMA)
    conn.commit()


def reset_db(conn: sqlite3.Connection) -> None:
    for t in ("batch_metrics", "check_failures", "violations", "alerts"):
        conn.execute(f"DELETE FROM {t}")
    conn.commit()


def record_batch(
    conn: sqlite3.Connection,
    ts: float,
    n_total: int,
    n_passed: int,
    n_failed: int,
    check_counts: dict[str, int],
) -> None:
    conn.execute(
        "INSERT INTO batch_metrics(ts, n_total, n_passed, n_failed) VALUES (?,?,?,?)",
        (ts, n_total, n_passed, n_failed),
    )
    conn.executemany(
        "INSERT INTO check_failures(ts, label, count) VALUES (?,?,?)",
        [(ts, label, cnt) for label, cnt in check_counts.items()],
    )
    conn.commit()


def record_violations(conn: sqlite3.Connection, ts: float, bad: list[dict]) -> None:
    import json

    rows = []
    for rec in bad:
        errs = ",".join(rec.get("_dq_errors", []))
        payload = {k: v for k, v in rec.items() if k != "_dq_errors"}
        rows.append((ts, rec.get("vehicle_id"), errs, json.dumps(payload, default=str)))
    conn.executemany(
        "INSERT INTO violations(ts, vehicle_id, errors, payload) VALUES (?,?,?,?)",
        rows,
    )
    conn.commit()


def record_alert(conn: sqlite3.Connection, ts: float, severity: str, message: str) -> None:
    conn.execute(
        "INSERT INTO alerts(ts, severity, message) VALUES (?,?,?)",
        (ts, severity, message),
    )
    conn.commit()
