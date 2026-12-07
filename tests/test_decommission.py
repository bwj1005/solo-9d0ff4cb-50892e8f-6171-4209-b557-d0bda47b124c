"""Decommission gate: precheck lists legacy rows; late v1 writes are refused."""
from app import db, normalizer, repository
from tests.conftest import V1_POLICY, V2_POLICY


def _seed_and_finish_migration(client) -> None:
    import seed as seed_mod
    seed_mod.main()
    # Drive batches until no legacy row remains.
    for _ in range(10):
        r = client.post("/admin/migration/batch", params={"batchSize": 3})
        if r.json()["remainingLegacy"] == 0:
            break
    assert client.get("/admin/decommission/status").json()["legacyPolicyCount"] == 0


def test_decommission_refused_while_legacy_rows_exist_and_lists_them(client):
    import seed as seed_mod
    seed_mod.main()
    r = client.post("/admin/decommission/legacy")
    assert r.status_code == 409
    body = r.json()
    assert body["error"] == "LegacyPoliciesRemaining"
    assert body["count"] == 6
    assert body["legacyPolicies"][0] == "drain-critical"
    # Gate stays open.
    assert client.get("/admin/decommission/status").json()["legacyWriteAllowed"] is True


def test_decommission_succeeds_after_migration_and_blocks_late_v1(client):
    _seed_and_finish_migration(client)

    r = client.post("/admin/decommission/legacy")
    assert r.status_code == 200
    assert r.json() == {
        "legacyWriteAllowed": False,
        "legacyPolicyCount": 0,
        "legacyPolicies": [],
    }

    # A v1 write that arrives after decommission — even one that was parsed
    # earlier and only now reaches the transaction — is rejected at commit.
    r = client.post("/api/v1/nodedrainpolicies", json=V1_POLICY)
    assert r.status_code == 410
    assert r.json()["error"] == "LegacyEntryDecommissioned"

    r = client.put("/api/v1/nodedrainpolicies/drain-critical", json={
        "apiVersion": "drain.platform.example.com/v1",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": "drain-critical"},
        "spec": {
            "nodeSelector": {},
            "maxWaitSeconds": 999,
            "drainConfig": {"gracePeriodSeconds": 1},
            "evictPVCs": True,
        },
    })
    assert r.status_code == 410

    # v1 reads still work; v2 writes still work.  (Use a selector that no
    # seeded policy duplicates, otherwise the new tie check would reject it.)
    assert client.get("/api/v1/nodedrainpolicies/drain-critical").status_code == 200
    fresh_v2 = {
        **V2_POLICY,
        "metadata": {"name": "p-v2-after-decommission"},
        "spec": {**V2_POLICY["spec"], "nodeSelector": {"pool": "fresh"}},
    }
    r = client.post("/api/v2/nodedrainpolicies", json=fresh_v2)
    assert r.status_code == 201


def test_inflight_v1_request_that_commits_after_decommission_is_rejected(tmp_db):
    """Deterministic 'late write' scenario.

    The v1 request body is parsed and normalized BEFORE the gate closes, but
    it only reaches the write transaction afterwards.  The gate is re-checked
    inside that transaction, so the write must be rejected and rolled back.
    """
    import pytest
    from app.schemas import SpecV1

    # 1) Request arrives and is parsed while the gate is still open.
    spec_model = SpecV1.model_validate(V1_POLICY["spec"])
    spec_v2 = normalizer.normalize_v1(spec_model)

    # 2) Admin closes the legacy entry before the handler writes anything.
    with db.write_tx(tmp_db) as conn:
        status = repository.disable_legacy_writes(conn)
    assert status["legacy_write_allowed"] is False

    # 3) Handler finally opens its write transaction -> rejected, not stored.
    with pytest.raises(repository.LegacyDecommissionedError):
        with db.write_tx(tmp_db) as conn:
            repository.upsert_policy(
                conn, "late-v1-policy", spec_v2, legacy_source=True
            )

    with db.read_tx(tmp_db) as conn:
        with pytest.raises(repository.NotFoundError):
            repository.get_policy(conn, "late-v1-policy")


def test_gate_is_checked_inside_the_write_transaction(tmp_db):
    """Flag flips within the same transaction before the write -> still denied."""
    import pytest
    from app.schemas import SpecV1

    spec_v2 = normalizer.normalize_v1(SpecV1.model_validate(V1_POLICY["spec"]))
    with pytest.raises(repository.LegacyDecommissionedError):
        with db.write_tx(tmp_db) as conn:
            assert db.legacy_write_allowed(conn) is True
            db.set_feature_flag(conn, "legacy_write_allowed", False)
            repository.upsert_policy(
                conn, "same-tx-policy", spec_v2, legacy_source=True
            )
    with db.read_tx(tmp_db) as conn:
        with pytest.raises(repository.NotFoundError):
            repository.get_policy(conn, "same-tx-policy")


def test_legacy_write_allowed_until_decommission(client):
    r = client.post("/api/v1/nodedrainpolicies", json=V1_POLICY)
    assert r.status_code == 201
    assert r.json()["isLegacy"] is False  # new writes are always stored as v2
