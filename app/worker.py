"""Background migration worker.

The worker is deliberately dumb about restarts: its only durable state lives
in SQLite (``migration_state`` + the ``is_legacy`` flags).  On startup it
re-reads that state and continues with whatever rows are still legacy, so a
process restart simply resumes the migration.
"""
from __future__ import annotations

import logging
import os
import threading

from app import db, repository

log = logging.getLogger("migration.worker")


class MigrationWorker:
    def __init__(self, db_path: str | None = None) -> None:
        self.db_path = db_path or db.get_db_path()
        self.batch_size = int(os.environ.get("MIGRATION_BATCH_SIZE", "2"))
        self.interval = float(os.environ.get("MIGRATION_INTERVAL", "0.25"))
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._wake = threading.Event()

    # ------------------------------------------------------------------ #
    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="migration-worker", daemon=True
        )
        self._thread.start()
        log.info("migration worker started (batch_size=%s)", self.batch_size)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread:
            self._thread.join(timeout=timeout)

    def kick(self) -> None:
        """Wake the loop immediately after a manual start/batch request."""
        self._wake.set()

    # ------------------------------------------------------------------ #
    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                with db.write_tx(self.db_path) as conn:
                    state = repository.get_migration_state(conn)
                    running = bool(state["running"])
                    batch_size = state["batch_size"] or self.batch_size
                    if running and repository.count_legacy(conn) > 0:
                        result = repository.batch_migrate(conn, batch_size)
                        log.info(
                            "batch done: migrated=%s conflicts=%s remaining=%s",
                            result["migrated"], result["conflicts"],
                            result["remaining_legacy"],
                        )
                        if result["remaining_legacy"] == 0:
                            repository.set_migration_running(conn, False)
            except Exception:  # pragma: no cover - worker must not die
                log.exception("migration batch failed; will retry")
            self._wake.clear()
            self._wake.wait(timeout=self.interval)
