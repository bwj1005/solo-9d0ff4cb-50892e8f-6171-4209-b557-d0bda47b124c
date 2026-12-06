"""Batched re-storage, concurrent-writer protection and restart resumption."""
import threading
import time

from app import db, normalizer, repository
from app.worker import MigrationWorker


def _seed_legacy(count: int = 6) -> None:
    import seed as seed_mod
    seed_mod.main()
    with db.read_tx() as conn:
        assert repository.count_legacy(conn) == count


def test_batch_migration_converts_shape_and_clears_flag(client):
    _seed_legacy()
    r = client.post("/admin/migration/batch", params={"batchSize": 2})
    body = r.json()
    assert len(body["migrated"]) == 2
    assert body["conflicts"] == []
    assert body["remainingLegacy"] == 4
    assert body["running"] is True

    # Re-stored rows are v2 with cap nested, keep their name and bump version.
    r = client.get("/api/v2/nodedrainpolicies/drain-critical")
    row = r.json()
    assert row["isLegacy"] is False
    assert row["migratedAt"] is not None
    assert row["resourceVersion"] == 2
    assert row["spec"]["drainConfig"]["maxWaitSeconds"] == 60

    # v1 projection still works after migration.
    r = client.get("/api/v1/nodedrainpolicies/drain-critical")
    assert r.json()["spec"]["maxWaitSeconds"] == 60

    # Audit row persisted.
    r = client.get("/admin/migration/status")
    assert r.json()["runs"][0]["migrated"] == 2


def test_concurrent_api_write_during_batch_is_not_clobbered(client):
    _seed_legacy()

    barrier = threading.Barrier(2)
    results: dict = {}

    def api_writer() -> None:
        # Hold an open IMMEDIATE tx until the batch attempt has queued up.
        with db.write_tx() as conn:
            barrier.wait()
            spec = normalizer.seed_v2_spec(777, {"pool": "edge"})
            results["write"] = repository.upsert_policy(
                conn, "drain-pool-edge", spec
            )
            time.sleep(0.2)

    t = threading.Thread(target=api_writer)
    t.start()
    barrier.wait()
    time.sleep(0.05)  # let the writer commit first-ish; lock serializes anyway
    with db.write_tx() as conn:
        batch = repository.batch_migrate(conn, 6)
    t.join()

    # The row rewritten by the API is either migrated by it or reported as a
    # conflict; in neither case may the batch restore its old waiting cap.
    final = client.get("/api/v2/nodedrainpolicies/drain-pool-edge").json()
    assert final["spec"]["drainConfig"]["maxWaitSeconds"] == 777
    assert final["isLegacy"] is False
    assert "drain-pool-edge" not in batch["migrated"] or batch["conflicts"] == []
    # Every remaining row is still consistent v2 after the dust settles.
    with db.read_tx() as conn:
        for row in repository.list_policies(conn):
            assert "maxWaitSeconds" not in row["spec"]


def test_mixed_concurrent_workers_and_writers(tmp_db):
    """Two migration workers plus v1/v2 writers hammering the same DB."""
    _seed_legacy()
    stop = threading.Event()
    errors: list[Exception] = []

    def worker_loop() -> None:
        try:
            while not stop.is_set():
                with db.write_tx() as conn:
                    if repository.count_legacy(conn) == 0:
                        break
                    repository.batch_migrate(conn, 2)
                time.sleep(0.01)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    def writer_loop() -> None:
        i = 0
        try:
            while not stop.is_set():
                name = f"concurrent-p-{threading.get_ident()}-{i}"
                spec = normalizer.seed_v2_spec(100 + i)
                with db.write_tx() as conn:
                    repository.upsert_policy(conn, name, spec)
                i += 1
                time.sleep(0.005)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker_loop) for _ in range(2)]
    threads += [threading.Thread(target=writer_loop) for _ in range(3)]
    for t in threads:
        t.start()

    deadline = time.time() + 15
    while time.time() < deadline:
        with db.read_tx() as conn:
            if repository.count_legacy(conn) == 0:
                break
        time.sleep(0.05)
    stop.set()
    for t in threads:
        t.join(timeout=10)

    assert errors == []
    with db.read_tx() as conn:
        assert repository.count_legacy(conn) == 0
        rows = repository.list_policies(conn)
        for row in rows:
            assert "maxWaitSeconds" not in row["spec"], row["name"]
            assert row["spec"]["drainConfig"]["maxWaitSeconds"] >= 1


def test_restart_resumes_unfinished_migration(tmp_db):
    _seed_legacy()

    # First "process": run a couple of batches then die without finishing.
    with db.write_tx() as conn:
        repository.set_migration_running(conn, True, 2)
        repository.batch_migrate(conn, 2)
        repository.batch_migrate(conn, 2)
    with db.read_tx() as conn:
        assert repository.count_legacy(conn) == 2
        state_before = repository.get_migration_state(conn)
    assert state_before["running"] == 1

    # Simulate restart: brand-new worker instance against the same DB file.
    w = MigrationWorker(tmp_db)
    w.interval = 0.02
    w.start()
    try:
        deadline = time.time() + 10
        while time.time() < deadline:
            with db.read_tx() as conn:
                if repository.count_legacy(conn) == 0:
                    break
            time.sleep(0.05)
        with db.read_tx() as conn:
            assert repository.count_legacy(conn) == 0
            assert repository.get_migration_state(conn)["running"] == 0
            for row in repository.list_policies(conn):
                assert "maxWaitSeconds" not in row["spec"]
    finally:
        w.stop()


def test_worker_picks_up_newly_seeded_legacy_rows(tmp_db):
    w = MigrationWorker(tmp_db)
    w.interval = 0.02
    with db.write_tx() as conn:
        repository.set_migration_running(conn, True, 3)
    w.start()
    try:
        _seed_legacy()
        deadline = time.time() + 10
        while time.time() < deadline:
            with db.read_tx() as conn:
                if repository.count_legacy(conn) == 0:
                    break
            time.sleep(0.05)
        with db.read_tx() as conn:
            assert repository.count_legacy(conn) == 0
    finally:
        w.stop()
