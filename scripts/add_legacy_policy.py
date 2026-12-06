"""Insert (or replace) one policy row in the OLD v1 shape, flagged legacy.

Used by the end-to-end demo to guarantee un-migrated rows exist right before
a simulated restart.  Kept out of the HTTP API on purpose: the API never
writes legacy-shaped storage, only the migration seeding path does.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app import db, normalizer  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("name")
    parser.add_argument("cap", type=int)
    parser.add_argument("--db", default=None)
    args = parser.parse_args()

    db.init_db(args.db)
    spec = normalizer.seed_legacy_spec(args.cap)
    now = db.utc_now()
    with db.write_tx(args.db) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO policies (name, spec_json, is_legacy, "
            "resource_version, generation, created_at, updated_at, migrated_at) "
            "VALUES (?, ?, 1, 1, 1, ?, ?, NULL)",
            (args.name, json.dumps(spec, sort_keys=True), now, now),
        )
    print(f"inserted legacy row {args.name} cap={args.cap}")


if __name__ == "__main__":
    main()
