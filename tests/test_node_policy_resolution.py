"""Node registry + unique NodeDrainPolicy resolution and tie rejection."""
import threading

import pytest

from app import db, repository


def _node(name, labels):
    return {"name": name, "labels": labels}


def _policy(name, selector, cap=60, version=2):
    spec = {
        "nodeSelector": selector,
        "drainConfig": {
            "maxWaitSeconds": cap,
            "gracePeriodSeconds": 30,
            "forceAfterGrace": False,
        },
        "evictPVCs": True,
    }
    if version == 2:
        return {
            "apiVersion": "drain.platform.example.com/v2",
            "kind": "NodeDrainPolicy",
            "metadata": {"name": name},
            "spec": spec,
        }
    legacy_spec = dict(spec)
    cap_value = legacy_spec.pop("drainConfig")["maxWaitSeconds"]
    legacy_spec["maxWaitSeconds"] = cap_value
    legacy_spec["drainConfig"] = {"gracePeriodSeconds": 30, "forceAfterGrace": False}
    return {
        "apiVersion": "drain.platform.example.com/v1",
        "kind": "NodeDrainPolicy",
        "metadata": {"name": name},
        "spec": legacy_spec,
    }


def _register(client, name, labels):
    r = client.post("/api/v2/nodes", json=_node(name, labels))
    assert r.status_code == 201, r.text
    return r.json()


def _write(client, payload, version=2):
    api = "v1" if version == 1 else "v2"
    return client.post(f"/api/{api}/nodedrainpolicies", json=payload)


def test_node_crud_and_effective_policy_resolution(client):
    _register(client, "node-a", {"pool": "edge", "zone": "a"})
    _register(client, "node-b", {"pool": "gpu", "zone": "b"})

    _write(client, _policy("p-edge", {"pool": "edge", "zone": "a"}, cap=111))
    _write(client, _policy("p-a", {"zone": "a"}, cap=222))       # fewer conditions
    _write(client, _policy("p-gpu", {"pool": "gpu"}, cap=333))

    # node-a: both p-edge (2 conditions) and p-a (1) match -> p-edge wins.
    eff = client.get("/api/v2/nodes/node-a/effective-policy").json()
    assert eff["matched"] is True
    assert eff["policyName"] == "p-edge"
    assert eff["matchCount"] == 2
    assert eff["matchedSelector"] == {"pool": "edge", "zone": "a"}
    assert eff["spec"]["drainConfig"]["maxWaitSeconds"] == 111
    assert "maxWaitSeconds" not in eff["spec"]           # always v2 shape
    assert eff["ambiguousPolicies"] == []

    # node-b: only p-gpu matches.
    eff = client.get("/api/v2/nodes/node-b/effective-policy").json()
    assert eff["policyName"] == "p-gpu"

    # Every selector entry must match: pool=gpu alone doesn't match node-b
    # if the selector also required zone=a.
    assert client.get("/api/v2/nodes/node-b").json()["labels"] == {
        "pool": "gpu", "zone": "b"
    }

    # Label update replaces the label set and is immediately visible.
    r = client.put("/api/v2/nodes/node-a/labels",
                   json={"labels": {"zone": "a"}})
    assert r.status_code == 200, r.text
    assert r.json()["labels"] == {"zone": "a"}
    # p-edge (pool=edge,zone=a) no longer matches; only p-a (zone=a) does.
    eff = client.get("/api/v2/nodes/node-a/effective-policy").json()
    assert eff["policyName"] == "p-a"
    assert eff["matchCount"] == 1
    # node-b is untouched.
    assert client.get("/api/v2/nodes/node-b/effective-policy").json()[
        "policyName"] == "p-gpu"


def test_effective_policy_reports_no_match_explicitly(client):
    _register(client, "node-x", {"pool": "other"})
    r = client.get("/api/v2/nodes/node-x/effective-policy")
    assert r.status_code == 200
    body = r.json()
    assert body["matched"] is False
    assert body["policyName"] is None
    assert body["spec"] is None
    assert body["reason"] == "no-matching-policy"

    # Unregistered node -> 404 NodeNotFound.
    r = client.get("/api/v2/nodes/ghost/effective-policy")
    assert r.status_code == 404
    assert r.json()["error"] == "NodeNotFound"


def test_create_policy_that_ties_is_rejected_and_rolled_back(client):
    _register(client, "node-a", {"tier": "gold"})
    _write(client, _policy("p-gold", {"tier": "gold"}))

    r = _write(client, _policy("p-gold-2", {"tier": "gold"}))
    assert r.status_code == 409, r.text
    body = r.json()
    assert body["error"] == "PolicyAmbiguity"
    assert body["count"] == 1
    assert body["ambiguousNodes"] == [
        {"node": "node-a", "policies": ["p-gold", "p-gold-2"], "matchCount": 1}
    ]
    # The rejected policy did not land at all.
    assert client.get("/api/v2/nodedrainpolicies/p-gold-2").status_code == 404
    # The effective policy is still the original one.
    assert client.get("/api/v2/nodes/node-a/effective-policy").json()[
        "policyName"] == "p-gold"


@pytest.mark.parametrize("version", [1, 2])
def test_v1_and_v2_policy_writes_both_enforce_tie_check(client, version):
    _register(client, "node-a", {"tier": "gold"})
    _write(client, _policy("p-gold", {"tier": "gold"}))

    r = _write(client, _policy("p-gold-2", {"tier": "gold"}, version=version),
               version=version)
    assert r.status_code == 409, r.text
    body = r.json()
    assert body["ambiguousNodes"][0]["node"] == "node-a"
    assert body["ambiguousNodes"][0]["policies"] == ["p-gold", "p-gold-2"]
    assert client.get("/api/v2/nodedrainpolicies/p-gold-2").status_code == 404


def test_registering_node_that_would_tie_is_rejected(client):
    _write(client, _policy("p-gold", {"tier": "gold"}))
    _write(client, _policy("p-gold-2", {"tier": "gold"}))

    r = client.post("/api/v2/nodes", json=_node("node-a", {"tier": "gold"}))
    assert r.status_code == 409, r.text
    body = r.json()
    assert body["ambiguousNodes"] == [
        {"node": "node-a", "policies": ["p-gold", "p-gold-2"], "matchCount": 1}
    ]
    # Registration rolled back: the node does not exist.
    assert client.get("/api/v2/nodes/node-a").status_code == 404


def test_label_update_that_would_tie_is_rejected_and_labels_kept(client):
    _register(client, "node-a", {"tier": "gold"})
    _write(client, _policy("p-gold", {"tier": "gold"}))
    _write(client, _policy("p-silver", {"tier": "silver"}))
    # silver was not tied at that point; make it tied through a direct edit
    # (the API would refuse it while node-a sits on gold and resolves uniquely).
    with db.write_tx() as conn:
        repository.upsert_policy(
            conn, "p-silver-2", _v2_spec({"tier": "silver"}),
            check_ambiguity=False,
        )

    r = client.put("/api/v2/nodes/node-a/labels", json={"labels": {"tier": "silver"}})
    # silver is tied, so moving there must be rejected and gold kept.
    assert r.status_code == 409, r.text
    assert client.get("/api/v2/nodes/node-a").json()["labels"] == {"tier": "gold"}
    assert client.get("/api/v2/nodes/node-a/effective-policy").json()[
        "policyName"] == "p-gold"

    # Make gold ambiguous too (direct edit), so no label move can resolve it
    # via a single request; a non-matching label set is still accepted.
    with db.write_tx() as conn:
        repository.upsert_policy(
            conn, "p-gold-2", _v2_spec({"tier": "gold"}),
            check_ambiguity=False,
        )
    r = client.get("/api/v2/nodes/node-a/effective-policy")
    assert r.status_code == 409 and r.json()["error"] == "PolicyAmbiguity"

    r = client.put("/api/v2/nodes/node-a/labels", json={"labels": {"tier": "bronze"}})
    assert r.status_code == 200, r.text
    assert client.get("/api/v2/nodes/node-a/effective-policy").json()["matched"] is False


def test_old_winner_stops_matching_then_remaining_tie_is_detected(client):
    _register(client, "node-a", {"a": "1", "b": "2"})
    _write(client, _policy("p-ab", {"a": "1", "b": "2"}, cap=10))  # count 2, winner
    _write(client, _policy("p-a", {"a": "1"}, cap=20))             # count 1
    _write(client, _policy("p-b", {"b": "2"}, cap=30))             # count 1

    assert client.get("/api/v2/nodes/node-a/effective-policy").json()[
        "policyName"] == "p-ab"

    # Move the winner's selector away: remaining p-a and p-b tie at count 1.
    payload = _policy("p-ab", {"c": "9"}, cap=10)
    r = client.put("/api/v2/nodedrainpolicies/p-ab", json=payload)
    assert r.status_code == 409, r.text
    body = r.json()
    assert body["ambiguousNodes"] == [
        {"node": "node-a", "policies": ["p-a", "p-b"], "matchCount": 1}
    ]
    # Whole update rolled back: the old winner still matches.
    assert client.get("/api/v2/nodedrainpolicies/p-ab").json()["spec"][
        "nodeSelector"] == {"a": "1", "b": "2"}
    assert client.get("/api/v2/nodes/node-a/effective-policy").json()[
        "policyName"] == "p-ab"


def test_old_winner_stops_matching_with_unique_remaining_succeeds(client):
    _register(client, "node-a", {"a": "1", "b": "2"})
    _write(client, _policy("p-ab", {"a": "1", "b": "2"}, cap=10))
    _write(client, _policy("p-a", {"a": "1"}, cap=20))

    r = client.put("/api/v2/nodedrainpolicies/p-ab",
                   json=_policy("p-ab", {"c": "9"}, cap=10))
    assert r.status_code == 200, r.text
    eff = client.get("/api/v2/nodes/node-a/effective-policy").json()
    assert eff["policyName"] == "p-a"
    assert eff["matchCount"] == 1


def test_concurrent_changes_that_only_tie_together_keep_first_commit(tmp_db):
    """Label change + policy create tie only when combined.

    The write lock serialises them; whichever commits second sees the first
    change inside its transaction and is rejected.  Exactly one must fail and
    the database must never end up ambiguous.
    """
    with db.write_tx(tmp_db) as conn:
        repository.create_node(conn, "node-a", {})
        repository.upsert_policy(conn, "p-gold", _v2_spec({"tier": "gold"}))

    barrier = threading.Barrier(2)
    outcomes: dict[str, str] = {}

    def change_labels(name):
        try:
            barrier.wait()
            with db.write_tx(tmp_db) as conn:
                repository.update_node_labels(conn, name, {"tier": "gold"})
            outcomes["labels"] = "ok"
        except repository.PolicyAmbiguityError:
            outcomes["labels"] = "ambiguous"

    def create_policy():
        try:
            barrier.wait()
            with db.write_tx(tmp_db) as conn:
                repository.upsert_policy(conn, "p-gold-2", _v2_spec({"tier": "gold"}))
            outcomes["policy"] = "ok"
        except repository.PolicyAmbiguityError:
            outcomes["policy"] = "ambiguous"

    t1 = threading.Thread(target=change_labels, args=("node-a",))
    t2 = threading.Thread(target=create_policy)
    t1.start(); t2.start()
    t1.join(timeout=10); t2.join(timeout=10)

    assert sorted(outcomes.values()) == ["ambiguous", "ok"], outcomes

    # Whichever order happened, the committed state is unambiguous.
    with db.read_tx(tmp_db) as conn:
        node_row = repository.get_node(conn, "node-a")
        repository.resolve_effective_policy(conn, "node-a")  # must not raise
    policies = {
        "p-gold": None, "p-gold-2": None,
    }
    with db.read_tx(tmp_db) as conn:
        for name in policies:
            row = conn.execute(
                "SELECT name FROM policies WHERE name = ?", (name,)
            ).fetchone()
            policies[name] = row is not None
    # If labels won: node has tier=gold and p-gold-2 does not exist.
    # If policy won: p-gold-2 exists but the node still has empty labels.
    if node_row["labels"] == {"tier": "gold"}:
        assert policies["p-gold-2"] is False
    else:
        assert policies["p-gold-2"] is True


def test_concurrent_non_conflicting_changes_both_commit(tmp_db):
    barrier = threading.Barrier(2)
    outcomes: dict[str, str] = {}

    def change_labels():
        try:
            barrier.wait()
            with db.write_tx(tmp_db) as conn:
                repository.update_node_labels(conn, "node-a", {"tier": "gold"})
            outcomes["labels"] = "ok"
        except repository.PolicyAmbiguityError:
            outcomes["labels"] = "ambiguous"

    def create_policy():
        try:
            barrier.wait()
            with db.write_tx(tmp_db) as conn:
                repository.upsert_policy(conn, "p-zone", _v2_spec({"zone": "z"}))
            outcomes["policy"] = "ok"
        except repository.PolicyAmbiguityError:
            outcomes["policy"] = "ambiguous"

    with db.write_tx(tmp_db) as conn:
        repository.create_node(conn, "node-a", {})
        repository.upsert_policy(conn, "p-gold", _v2_spec({"tier": "gold"}))

    t1 = threading.Thread(target=change_labels)
    t2 = threading.Thread(target=create_policy)
    t1.start(); t2.start()
    t1.join(timeout=10); t2.join(timeout=10)

    assert outcomes == {"labels": "ok", "policy": "ok"}, outcomes


def _v2_spec(selector, cap=60):
    return {
        "nodeSelector": selector,
        "drainConfig": {
            "maxWaitSeconds": cap,
            "gracePeriodSeconds": 30,
            "forceAfterGrace": False,
        },
        "evictPVCs": True,
    }
