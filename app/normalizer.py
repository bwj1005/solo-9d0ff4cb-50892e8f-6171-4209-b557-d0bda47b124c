"""Normalization between the legacy (v1) and current (v2) policy shapes.

Storage invariant: the ``policies.spec_json`` column is *always* a v2 spec.
A row only stays flagged ``is_legacy=1`` until the background migration has
re-written it (seed data starts in that state).
"""
from __future__ import annotations

from typing import Any

from app.schemas import SpecV1, SpecV2

# Top-level waiting cap => old format.  v2 forbids this field outright.
LEGACY_CAP_KEY = "maxWaitSeconds"


def is_legacy_spec(spec: dict[str, Any]) -> bool:
    return isinstance(spec, dict) and LEGACY_CAP_KEY in spec


def normalize_v1(spec: SpecV1) -> dict[str, Any]:
    """Move the top-level waiting cap into drainConfig (v2 storage shape)."""
    drain: dict[str, Any] = {"maxWaitSeconds": spec.max_wait_seconds}
    if spec.drain_config is not None:
        drain.update(
            spec.drain_config.model_dump(by_alias=True, exclude_none=True)
        )
    return {
        "nodeSelector": dict(spec.node_selector),
        "drainConfig": drain,
        "evictPVCs": spec.evict_pvcs,
    }


def normalize_v2(spec: SpecV2) -> dict[str, Any]:
    return spec.model_dump(by_alias=True)


def normalize_any(spec: dict[str, Any]) -> dict[str, Any]:
    """Accept a raw spec dict in either shape and return the v2 shape."""
    if is_legacy_spec(spec):
        return normalize_v1(SpecV1.model_validate(spec))
    return SpecV2.model_validate(spec).model_dump(by_alias=True)


def project_v1(spec_v2: dict[str, Any]) -> dict[str, Any]:
    """Hoist the waiting cap back to the top level for v1 readers."""
    drain = dict(spec_v2.get("drainConfig", {}))
    cap = drain.pop(LEGACY_CAP_KEY, None)
    projected: dict[str, Any] = dict(spec_v2)
    projected["drainConfig"] = drain
    if cap is not None:
        projected[LEGACY_CAP_KEY] = cap
    return projected


def selector_of(spec: dict[str, Any]) -> dict[str, str]:
    """Return the node selector of either a stored v1 or v2 spec."""
    raw = spec.get("nodeSelector") if isinstance(spec, dict) else None
    if not isinstance(raw, dict):
        return {}
    return {str(k): str(v) for k, v in raw.items()}


def spec_to_v2(spec: dict[str, Any]) -> dict[str, Any]:
    """Normalize a stored spec (v1 or v2 shape) to the v2 output shape."""
    if is_legacy_spec(spec):
        return normalize_any(spec)
    return dict(spec)


def selector_matches(selector: dict[str, str], labels: dict[str, str]) -> bool:
    """Every label in the selector must be present on the node with the value."""
    return all(labels.get(k) == v for k, v in selector.items())


def seed_legacy_spec(cap: int, selector: dict[str, str] | None = None) -> dict[str, Any]:
    """Build an old-format raw spec (used by the seeding script)."""
    return {
        "nodeSelector": selector or {"pool": "default"},
        "maxWaitSeconds": cap,
        "drainConfig": {"gracePeriodSeconds": 30, "forceAfterGrace": False},
        "evictPVCs": True,
    }


def seed_v2_spec(cap: int, selector: dict[str, str] | None = None) -> dict[str, Any]:
    return {
        "nodeSelector": selector or {"pool": "default"},
        "drainConfig": {
            "maxWaitSeconds": cap,
            "gracePeriodSeconds": 30,
            "forceAfterGrace": False,
        },
        "evictPVCs": True,
    }
