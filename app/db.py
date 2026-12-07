"""SQLite storage for the NodeDrainPolicy migration drill.

One connection per operation (check_same_thread=False) plus a process-wide
write lock keeps multi-threaded workers and request handlers from ever
seeing SQLITE_BUSY.  Every write runs in an explicit IMMEDIATE transaction so
the "is legacy write still allowed?" gate is checked atomically with the
write itself.
"""
from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

DEFAULT_DB_PATH = str(Path(__file__).resolve().parent.parent / "data" / "drain.db")

# Serializes all writers inside this process.
_write_lock = threading.RLock()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_db_path() -> str:
    return os.environ.get("DRAIN_DB_PATH", DEFAULT_DB_PATH)


def connect(db_path: str | None = None) -> sqlite3.Connection:
    path = db_path or get_db_path()
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, check_same_thread=False, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


SCHEMA = """
CREATE TABLE IF NOT EXISTS policies (
    name             TEXT PRIMARY KEY,
    spec_json        TEXT NOT NULL,           -- always stored in v2 shape
    is_legacy        INTEGER NOT NULL DEFAULT 0,
    resource_version INTEGER NOT NULL DEFAULT 1,
    generation       INTEGER NOT NULL DEFAULT 1,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    migrated_at      TEXT
);

CREATE TABLE IF NOT EXISTS nodes (
    name        TEXT PRIMARY KEY,
    labels_json TEXT NOT NULL DEFAULT '{}',
    generation  INTEGER NOT NULL DEFAULT 1,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS migration_state (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    running    INTEGER NOT NULL DEFAULT 0,
    batch_size INTEGER NOT NULL DEFAULT 2,
    last_name TEXT,
    last_run_at TEXT
);

INSERT OR IGNORE INTO migration_state (id, running, batch_size)
VALUES (1, 0, 2);

CREATE TABLE IF NOT EXISTS feature_flags (
    flag        TEXT PRIMARY KEY,
    enabled     INTEGER NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS migration_runs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    kind        TEXT NOT NULL,                -- batch | full
    candidates  INTEGER NOT NULL,
    migrated    INTEGER NOT NULL,
    conflicts   INTEGER NOT NULL,
    remaining   INTEGER NOT NULL,
    finished_at TEXT NOT NULL
);
"""


def init_db(db_path: str | None = None) -> None:
    with connect(db_path) as conn:
        conn.executescript(SCHEMA)
        conn.execute(
            "INSERT OR IGNORE INTO feature_flags (flag, enabled, updated_at) "
            "VALUES ('legacy_write_allowed', 1, ?)",
            (utc_now(),),
        )
        conn.commit()


@contextmanager
def write_tx(db_path: str | None = None) -> Iterator[sqlite3.Connection]:
    """Serialize writers and open an explicit IMMEDIATE transaction."""
    with _write_lock:
        conn = connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


@contextmanager
def read_tx(db_path: str | None = None) -> Iterator[sqlite3.Connection]:
    conn = connect(db_path)
    try:
        yield conn
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# Typed row helpers
# --------------------------------------------------------------------------- #

def row_to_policy(row: sqlite3.Row) -> dict[str, Any]:
    spec = json.loads(str(row["spec_json"]))
    return {
        "name": row["name"],
        "spec": spec,
        "is_legacy": bool(row["is_legacy"]),
        "resource_version": row["resource_version"],
        "generation": row["generation"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "migrated_at": row["migrated_at"],
    }


def row_to_node(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "name": row["name"],
        "labels": json.loads(str(row["labels_json"])),
        "generation": row["generation"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def legacy_write_allowed(conn: sqlite3.Connection) -> bool:
    r = conn.execute(
        "SELECT enabled FROM feature_flags WHERE flag = 'legacy_write_allowed'"
    ).fetchone()
    return bool(r and r["enabled"])


def set_feature_flag(conn: sqlite3.Connection, flag: str, enabled: bool) -> None:
    conn.execute(
        "INSERT INTO feature_flags (flag, enabled, updated_at) VALUES (?, ?, ?) "
        "ON CONFLICT(flag) DO UPDATE SET enabled = excluded.enabled, "
        "updated_at = excluded.updated_at",
        (flag, 1 if enabled else 0, utc_now()),
    )
