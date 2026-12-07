"""Seed the SQLite database with sample NodeDrainPolicy rows.

Most samples are inserted in the *old* v1 shape (top-level waiting cap) and
flagged is_legacy=1, mimicking policies written before the platform upgrade.
One v2 policy is inserted to prove both shapes coexist.  A few nodes are
registered with labels so the drain-controller demo can resolve an effective
policy immediately (and show the explicit "no matching policy" answer).
Idempotent: existing names are left untouched unless --reset is given.

Policy selectors are deliberately non-conflicting (no two policies tie at the
top selector-condition count for any seeded node).
"""
from __future__ import annotations

import argparse
import json

from app import db, normalizer

SEED_LEGACY = [
    ("drain-pool-edge", 120, {"pool": "edge"}),
    ("drain-pool-gpu", 600, {"pool": "gpu"}),
    ("drain-pool-batch", 900, {"pool": "batch"}),
    ("drain-zone-a", 300, {"zone": "a"}),
    ("drain-zone-b", 300, {"zone": "b"}),
    ("drain-critical", 60, {"tier": "critical"}),
]
SEED_V2 = [
    ("drain-new-default", 180, {"pool": "default"}),
]
SEED_NODES = [
    ("node-edge-1", {"pool": "edge", "zone": "east"}),
    ("node-gpu-1", {"pool": "gpu", "zone": "west"}),
    ("node-batch-1", {"pool": "batch", "zone": "east"}),
    ("node-critical-1", {"tier": "critical"}),
]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reset", action="store_true",
                        help="delete all policies before seeding")
    parser.add_argument("--db", default=None, help="override DRAIN_DB_PATH")
    args, _ = parser.parse_known_args()

    db.init_db(args.db)
    now = db.utc_now()

    with db.write_tx(args.db) as conn:
        if args.reset:
            conn.execute("DELETE FROM policies")
            conn.execute("DELETE FROM nodes")
            conn.execute("DELETE FROM migration_runs")
            conn.execute("UPDATE migration_state SET running=0, last_name=NULL")
            db.set_feature_flag(conn, "legacy_write_allowed", True)

        inserted: list[str] = []
        for name, cap, selector in SEED_LEGACY:
            exists = conn.execute(
                "SELECT 1 FROM policies WHERE name=?", (name,)
            ).fetchone()
            if exists:
                continue
            # Seed rows keep their ORIGINAL v1 shape in spec_json plus the
            # is_legacy flag; the migration job re-stores them as v2.
            spec = normalizer.seed_legacy_spec(cap, selector)
            conn.execute(
                "INSERT INTO policies (name, spec_json, is_legacy, "
                "resource_version, generation, created_at, updated_at) "
                "VALUES (?, ?, 1, 1, 1, ?, ?)",
                (name, json.dumps(spec, ensure_ascii=False, sort_keys=True), now, now),
            )
            inserted.append(name)

        for name, cap, selector in SEED_V2:
            exists = conn.execute(
                "SELECT 1 FROM policies WHERE name=?", (name,)
            ).fetchone()
            if exists:
                continue
            spec = normalizer.seed_v2_spec(cap, selector)
            conn.execute(
                "INSERT INTO policies (name, spec_json, is_legacy, "
                "resource_version, generation, created_at, updated_at) "
                "VALUES (?, ?, 0, 1, 1, ?, ?)",
                (name, json.dumps(spec, ensure_ascii=False, sort_keys=True), now, now),
            )
            inserted.append(name)

        nodes_inserted: list[str] = []
        for name, labels in SEED_NODES:
            exists = conn.execute(
                "SELECT 1 FROM nodes WHERE name=?", (name,)
            ).fetchone()
            if exists:
                continue
            conn.execute(
                "INSERT INTO nodes (name, labels_json, generation, created_at, "
                "updated_at) VALUES (?, ?, 1, ?, ?)",
                (name, json.dumps(labels, ensure_ascii=False, sort_keys=True),
                 now, now),
            )
            nodes_inserted.append(name)

        legacy = repository_count_legacy(conn)

    print(f"inserted={len(inserted)} {inserted}")
    print(f"nodes={len(nodes_inserted)} {nodes_inserted}")
    print(f"legacy_rows_remaining={legacy}")


def repository_count_legacy(conn) -> int:
    return conn.execute(
        "SELECT COUNT(*) AS c FROM policies WHERE is_legacy=1"
    ).fetchone()["c"]


if __name__ == "__main__":
    main()
