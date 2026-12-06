"""Dual-version read/write behavior and storage invariants."""
from app import db, repository
from tests.conftest import V1_POLICY, V2_POLICY


def test_v1_write_is_normalized_to_v2_storage(client):
    r = client.post("/api/v1/nodedrainpolicies", json=V1_POLICY)
    assert r.status_code == 201, r.text
    body = r.json()
    assert body["isLegacy"] is False
    spec = body["spec"]
    assert "maxWaitSeconds" not in spec  # no top-level cap in v2 shape
    assert spec["drainConfig"]["maxWaitSeconds"] == 120
    assert spec["drainConfig"]["gracePeriodSeconds"] == 15
    assert spec["drainConfig"]["forceAfterGrace"] is True
    assert spec["evictPVCs"] is False

    # On-disk shape is v2 as well.
    with db.read_tx() as conn:
        row = repository.get_policy(conn, "p-v1")
    assert "maxWaitSeconds" not in row["spec"]
    assert row["spec"]["drainConfig"]["maxWaitSeconds"] == 120


def test_v1_read_projects_cap_back_to_top_level(client):
    client.post("/api/v1/nodedrainpolicies", json=V1_POLICY)
    r = client.get("/api/v1/nodedrainpolicies/p-v1")
    assert r.status_code == 200
    spec = r.json()["spec"]
    assert spec["maxWaitSeconds"] == 120
    assert "maxWaitSeconds" not in spec["drainConfig"]


def test_v2_roundtrip_and_rejects_top_level_cap(client):
    r = client.post("/api/v2/nodedrainpolicies", json=V2_POLICY)
    assert r.status_code == 201, r.text
    assert r.json()["spec"]["drainConfig"]["maxWaitSeconds"] == 240

    bad = {
        "apiVersion": "drain.platform.example.com/v2",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": "bad"},
        "spec": {"maxWaitSeconds": 99, "drainConfig": {"maxWaitSeconds": 99}},
    }
    r = client.post("/api/v2/nodedrainpolicies", json=bad)
    assert r.status_code == 422


def test_v1_endpoint_rejects_v2_shape_missing_cap(client):
    bad = dict(V1_POLICY)
    bad = {**bad, "metadata": {"name": "bad-v1"},
           "spec": {"nodeSelector": {}, "drainConfig": {"maxWaitSeconds": 5}}}
    r = client.post("/api/v1/nodedrainpolicies", json=bad)
    assert r.status_code == 422  # v1 requires the top-level waiting cap


def test_put_upsert_and_generation_optimistic_lock(client):
    client.post("/api/v2/nodedrainpolicies", json=V2_POLICY)
    gen = client.get("/api/v2/nodedrainpolicies/p-v2").json()["generation"]

    stale = dict(V2_POLICY)
    stale["spec"]["drainConfig"]["maxWaitSeconds"] = 300
    r = client.put("/api/v2/nodedrainpolicies/p-v2", json=stale,
                   params={"expectedGeneration": gen + 1})
    assert r.status_code == 409

    r = client.put("/api/v2/nodedrainpolicies/p-v2", json=stale,
                   params={"expectedGeneration": gen})
    assert r.status_code == 200
    assert r.json()["generation"] == gen + 1
    assert r.json()["spec"]["drainConfig"]["maxWaitSeconds"] == 300


def test_seed_rows_are_legacy_and_listed(client):
    import seed as seed_mod
    seed_mod.main()
    r = client.get("/admin/decommission/status")
    status = r.json()
    assert status["legacyPolicyCount"] == 6
    assert "drain-pool-edge" in status["legacyPolicies"]
    # Seeded v2 policy coexists and is not counted.
    r = client.get("/api/v2/nodedrainpolicies/drain-new-default")
    assert r.status_code == 200
    assert r.json()["isLegacy"] is False


def test_v2_endpoint_emits_v2_shape_even_before_row_is_migrated(client):
    import seed as seed_mod
    seed_mod.main()
    r = client.get("/api/v2/nodedrainpolicies/drain-pool-edge")
    spec = r.json()["spec"]
    assert r.json()["isLegacy"] is True          # still flagged pending re-store
    assert "maxWaitSeconds" not in spec          # but v2 output never leaks old shape
    assert spec["drainConfig"]["maxWaitSeconds"] == 120

    # v1 read of the same row keeps the old projection.
    r = client.get("/api/v1/nodedrainpolicies/drain-pool-edge")
    assert r.json()["spec"]["maxWaitSeconds"] == 120
