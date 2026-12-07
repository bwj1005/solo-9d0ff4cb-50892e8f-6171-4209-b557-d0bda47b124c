"""Transactional repository: CRUD, batched migration and the v1 gate.

All mutating helpers receive an open IMMEDIATE transaction (see
``app.db.write_tx``), so the legacy-write flag and the row they touch are
checked in the same transaction as the write itself.  A request that arrives
after decommission cannot slip through even if it was parsed beforehand.
"""
from __future__ import annotations

from typing import Any, Optional

from app import db, normalizer


class NotFoundError(Exception):
    pass


class GenerationConflictError(Exception):
    pass


class LegacyDecommissionedError(Exception):
    """Raised when a v1 write reaches the API after the gate was closed."""


class LegacyPoliciesRemainingError(Exception):
    def __init__(self, names: list[str]):
        self.names = names
        super().__init__(f"{len(names)} legacy policy(ies) remain: {names}")


class NodeNotFoundError(Exception):
    pass


class NodeExistsError(Exception):
    pass


class PolicyAmbiguityError(Exception):
    """One or more nodes have tied top-count policies.

    ``nodes`` lists each affected node together with the policy names that
    share the highest selector-condition count for that node.  The whole write
    is rolled back when this is raised, so none of the requested changes apply.
    """

    def __init__(self, nodes: list[dict]):
        self.nodes = nodes
        super().__init__(f"ambiguous node/policy match: {nodes}")


# --------------------------------------------------------------------------- #
# Reads
# --------------------------------------------------------------------------- #

def get_policy(conn, name: str) -> dict[str, Any]:
    row = conn.execute("SELECT * FROM policies WHERE name = ?", (name,)).fetchone()
    if row is None:
        raise NotFoundError(name)
    return db.row_to_policy(row)


def list_policies(conn) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM policies ORDER BY name").fetchall()
    return [db.row_to_policy(r) for r in rows]


def list_legacy_policies(conn) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM policies WHERE is_legacy = 1 ORDER BY name"
    ).fetchall()
    return [db.row_to_policy(r) for r in rows]


def count_legacy(conn) -> int:
    return conn.execute(
        "SELECT COUNT(*) AS c FROM policies WHERE is_legacy = 1"
    ).fetchone()["c"]


def get_migration_state(conn) -> dict[str, Any]:
    row = conn.execute("SELECT * FROM migration_state WHERE id = 1").fetchone()
    return dict(row)


def list_runs(conn, limit: int = 20) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT * FROM migration_runs ORDER BY id DESC LIMIT ?", (limit,)
    ).fetchall()
    return [dict(r) for r in rows]


def decommission_status(conn) -> dict[str, Any]:
    legacy = [r["name"] for r in conn.execute(
        "SELECT name FROM policies WHERE is_legacy = 1 ORDER BY name"
    ).fetchall()]
    return {
        "legacy_write_allowed": db.legacy_write_allowed(conn),
        "legacy_policy_count": len(legacy),
        "legacy_policies": legacy,
    }


# --------------------------------------------------------------------------- #
# Nodes: registry and unique effective-policy resolution
# --------------------------------------------------------------------------- #

def get_node(conn, name: str) -> dict[str, Any]:
    row = conn.execute("SELECT * FROM nodes WHERE name = ?", (name,)).fetchone()
    if row is None:
        raise NodeNotFoundError(name)
    return db.row_to_node(row)


def list_nodes(conn) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM nodes ORDER BY name").fetchall()
    return [db.row_to_node(r) for r in rows]


def create_node(conn, name: str, labels: dict[str, str]) -> dict[str, Any]:
    if conn.execute("SELECT 1 FROM nodes WHERE name = ?", (name,)).fetchone():
        raise NodeExistsError(name)
    now = db.utc_now()
    conn.execute(
        "INSERT INTO nodes (name, labels_json, generation, created_at, updated_at) "
        "VALUES (?, ?, 1, ?, ?)",
        (name, __dumps(dict(labels)), now, now),
    )
    _assert_no_ambiguity(conn, {name})
    return get_node(conn, name)


def update_node_labels(conn, name: str, labels: dict[str, str]) -> dict[str, Any]:
    if conn.execute("SELECT 1 FROM nodes WHERE name = ?", (name,)).fetchone() is None:
        raise NodeNotFoundError(name)
    conn.execute(
        "UPDATE nodes SET labels_json = ?, generation = generation + 1, "
        "updated_at = ? WHERE name = ?",
        (__dumps(dict(labels)), db.utc_now(), name),
    )
    _assert_no_ambiguity(conn, {name})
    return get_node(conn, name)


def _policy_candidates(conn) -> list[dict[str, Any]]:
    """Every policy with its selector and condition count."""
    rows = conn.execute(
        "SELECT name, spec_json FROM policies ORDER BY name"
    ).fetchall()
    candidates: list[dict[str, Any]] = []
    for row in rows:
        spec = __loads(row["spec_json"])
        selector = normalizer.selector_of(spec)
        candidates.append(
            {
                "name": row["name"],
                "spec": spec,
                "selector": selector,
                "condition_count": len(selector),
            }
        )
    return candidates


def _matching_candidates(node: dict[str, Any],
                         candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        c for c in candidates
        if normalizer.selector_matches(c["selector"], node["labels"])
    ]


def _ambiguity_for_node(node: dict[str, Any],
                        candidates: list[dict[str, Any]]) -> Optional[dict[str, Any]]:
    """Return a tied-at-top description, or None when the node is unambiguous.

    A node with no matching policy is not ambiguous.  Among matching policies
    the ones carrying the most selector conditions are "first place"; two or
    more of them means the controller could not pick a unique policy.
    """
    matches = _matching_candidates(node, candidates)
    if not matches:
        return None
    top = max(c["condition_count"] for c in matches)
    tied = sorted(c["name"] for c in matches if c["condition_count"] == top)
    if len(tied) > 1:
        return {"node": node["name"], "policies": tied, "match_count": top}
    return None


def _assert_no_ambiguity(conn, node_names: Optional[set[str]] = None) -> None:
    """Reject if any inspected node has two policies tied at the top count.

    Called inside the write transaction right after the proposed change has
    been applied, so a raise rolls the *whole* write back.
    """
    nodes = list_nodes(conn)
    if node_names is not None:
        nodes = [n for n in nodes if n["name"] in node_names]
    candidates = _policy_candidates(conn)
    ambiguous = []
    for node in nodes:
        found = _ambiguity_for_node(node, candidates)
        if found is not None:
            ambiguous.append(found)
    if ambiguous:
        raise PolicyAmbiguityError(ambiguous)


def resolve_effective_policy(conn, node_name: str) -> dict[str, Any]:
    """Resolve a registered node name to its single winning policy.

    Returns ``matched=false`` + a reason when nothing selects the node.  A tie
    left behind outside the API is reported via ``PolicyAmbiguityError``.
    """
    node = get_node(conn, node_name)
    candidates = _policy_candidates(conn)
    matches = _matching_candidates(node, candidates)
    if not matches:
        return {
            "node": node_name,
            "matched": False,
            "reason": "no-matching-policy",
            "ambiguous_policies": [],
        }
    top = max(c["condition_count"] for c in matches)
    top_matches = [c for c in matches if c["condition_count"] == top]
    if len(top_matches) > 1:
        names = sorted(c["name"] for c in top_matches)
        raise PolicyAmbiguityError(
            [{"node": node_name, "policies": names, "match_count": top}]
        )
    winner = top_matches[0]
    return {
        "node": node_name,
        "matched": True,
        "policy_name": winner["name"],
        "spec": normalizer.spec_to_v2(winner["spec"]),
        "match_count": top,
        "matched_selector": winner["selector"],
        "reason": None,
        "ambiguous_policies": [],
    }


# --------------------------------------------------------------------------- #
# Writes
# --------------------------------------------------------------------------- #

def upsert_policy(
    conn,
    name: str,
    spec_v2: dict[str, Any],
    *,
    expected_generation: Optional[int] = None,
    legacy_source: bool = False,
    check_ambiguity: bool = True,
) -> dict[str, Any]:
    """Create or update a policy.  Storage shape is always v2.

    After the INSERT/UPDATE, *every* registered node is re-resolved (a raise
    here rolls back the INSERT/UPDATE above as well).  Checking all nodes --
    not only those selected by this policy -- also covers the case where the
    previous winner stops matching and the remaining candidates now tie.
    """
    if legacy_source and not db.legacy_write_allowed(conn):
        # Checked inside the write transaction: a request parsed before
        # decommission still sees the fresh flag when it commits.
        raise LegacyDecommissionedError(name)

    now = db.utc_now()
    row = conn.execute("SELECT * FROM policies WHERE name = ?", (name,)).fetchone()

    if row is None:
        if expected_generation is not None:
            raise GenerationConflictError(
                f"policy {name} does not exist; expected generation {expected_generation}"
            )
        conn.execute(
            "INSERT INTO policies (name, spec_json, is_legacy, resource_version, "
            "generation, created_at, updated_at) VALUES (?, ?, 0, 1, 1, ?, ?)",
            (name, __dumps(spec_v2), now, now),
        )
    else:
        if expected_generation is not None and row["generation"] != expected_generation:
            raise GenerationConflictError(
                f"policy {name}: expected generation {expected_generation}, "
                f"stored generation {row['generation']}"
            )
        migrated_at = row["migrated_at"]
        if row["is_legacy"] == 1:
            # A concurrent v1/v2 write finishes the migration for this row.
            migrated_at = now
        conn.execute(
            "UPDATE policies SET spec_json = ?, is_legacy = 0, "
            "resource_version = resource_version + 1, generation = generation + 1, "
            "updated_at = ?, migrated_at = ? WHERE name = ?",
            (__dumps(spec_v2), now, migrated_at, name),
        )

    # Every registered node is covered: the affected rows include the nodes
    # this policy selects now, and a node whose previous winner stopped
    # matching may now have a tie among the remaining candidates.
    if check_ambiguity:
        _assert_no_ambiguity(conn)
    return get_policy(conn, name)


def batch_migrate(conn, batch_size: int) -> dict[str, Any]:
    """Re-store up to ``batch_size`` legacy rows in the v2 shape.

    Rows that were rewritten by a concurrent API write between selection and
    update are reported as conflicts and left alone; their data is already v2.
    """
    rows = conn.execute(
        "SELECT name, spec_json, resource_version FROM policies "
        "WHERE is_legacy = 1 ORDER BY name LIMIT ?",
        (batch_size,),
    ).fetchall()

    migrated: list[str] = []
    conflicts: list[str] = []
    now = db.utc_now()

    for row in rows:
        name = row["name"]
        fresh = conn.execute(
            "SELECT spec_json, resource_version FROM policies WHERE name = ?",
            (name,),
        ).fetchone()
        if fresh is None:
            conflicts.append(name)
            continue
        if fresh["resource_version"] != row["resource_version"]:
            # Concurrent writer already moved this row to v2 — do not clobber.
            conflicts.append(name)
            continue

        spec_v2 = normalizer.normalize_any(__loads(fresh["spec_json"]))
        affected = conn.execute(
            "UPDATE policies SET spec_json = ?, is_legacy = 0, "
            "resource_version = resource_version + 1, updated_at = ?, "
            "migrated_at = ? WHERE name = ? AND resource_version = ?",
            (__dumps(spec_v2), now, now, name, row["resource_version"]),
        ).rowcount
        if affected == 0:
            conflicts.append(name)
        else:
            migrated.append(name)

    remaining = count_legacy(conn)
    last_name = migrated[-1] if migrated else (rows[-1]["name"] if rows else None)
    conn.execute(
        "UPDATE migration_state SET running = ?, batch_size = ?, last_name = ?, "
        "last_run_at = ? WHERE id = 1",
        (1 if remaining > 0 else 0, batch_size, last_name, now),
    )
    conn.execute(
        "INSERT INTO migration_runs (kind, candidates, migrated, conflicts, "
        "remaining, finished_at) VALUES ('batch', ?, ?, ?, ?, ?)",
        (len(rows), len(migrated), len(conflicts), remaining, now),
    )
    return {
        "migrated": migrated,
        "conflicts": conflicts,
        "remaining_legacy": remaining,
        "running": remaining > 0,
    }


def decommission_precheck(conn) -> None:
    """Refuse to switch off the v1 entry while legacy rows still exist."""
    names = [r["name"] for r in conn.execute(
        "SELECT name FROM policies WHERE is_legacy = 1 ORDER BY name"
    ).fetchall()]
    if names:
        raise LegacyPoliciesRemainingError(names)


def disable_legacy_writes(conn) -> dict[str, Any]:
    decommission_precheck(conn)
    db.set_feature_flag(conn, "legacy_write_allowed", False)
    conn.execute(
        "UPDATE migration_state SET running = 0, last_run_at = ? WHERE id = 1",
        (db.utc_now(),),
    )
    return decommission_status(conn)


def set_migration_running(conn, running: bool, batch_size: int | None = None) -> None:
    if batch_size is None:
        conn.execute(
            "UPDATE migration_state SET running = ? WHERE id = 1",
            (1 if running else 0,),
        )
    else:
        conn.execute(
            "UPDATE migration_state SET running = ?, batch_size = ? WHERE id = 1",
            (1 if running else 0, batch_size),
        )


# --------------------------------------------------------------------------- #

def __dumps(obj: Any) -> str:
    import json
    return json.dumps(obj, ensure_ascii=False, sort_keys=True)


def __loads(text: str) -> Any:
    import json
    return json.loads(text)
