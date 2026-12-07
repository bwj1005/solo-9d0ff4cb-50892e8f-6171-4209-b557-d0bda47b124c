"""Pydantic models for the two NodeDrainPolicy API versions.

Old format (v1): ``maxWaitSeconds`` lives at the top level of the spec.
New format (v2): it lives inside ``drainConfig`` and the top-level field is
rejected.  Both versions are accepted on read; every write is normalized to
v2 before it hits SQLite.
"""
from __future__ import annotations

from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field

ALIAS = ConfigDict(populate_by_name=True, alias_generator=lambda s: _camel(s),
                    extra="forbid", protected_namespaces=())


def _camel(snake: str) -> str:
    head, *tail = snake.split("_")
    return head + "".join(part.title() for part in tail)


class DrainConfig(BaseModel):
    model_config = ALIAS

    max_wait_seconds: int = Field(ge=1, description="等待上限（秒），新版放入排空配置")
    grace_period_seconds: int = Field(default=30, ge=0)
    force_after_grace: bool = False


class SpecV2(BaseModel):
    """New format: waiting cap nested under drainConfig."""

    model_config = ALIAS

    node_selector: dict[str, str] = Field(default_factory=dict)
    drain_config: DrainConfig
    evict_pvcs: bool = Field(default=True, alias="evictPVCs")


class LegacyDrainConfig(BaseModel):
    """v1 payloads may already carry a partial drainConfig (without the cap)."""

    model_config = ALIAS

    grace_period_seconds: int = Field(default=30, ge=0)
    force_after_grace: bool = False


class SpecV1(BaseModel):
    """Old format: waiting cap at the top level of the spec."""

    model_config = ALIAS

    node_selector: dict[str, str] = Field(default_factory=dict)
    max_wait_seconds: int = Field(ge=1, description="等待上限（秒），旧版顶层字段")
    drain_config: Optional[LegacyDrainConfig] = None
    evict_pvcs: bool = Field(default=True, alias="evictPVCs")


class ObjectMeta(BaseModel):
    model_config = ALIAS

    name: str = Field(min_length=1, max_length=128)
    labels: dict[str, str] = Field(default_factory=dict)


class PolicyEnvelopeV1(BaseModel):
    model_config = ALIAS

    api_version: str = "drain.platform.example.com/v1"
    kind: str = "NodeDrainPolicy"
    metadata: ObjectMeta
    spec: SpecV1


class PolicyEnvelopeV2(BaseModel):
    model_config = ALIAS

    api_version: str = "drain.platform.example.com/v2"
    kind: str = "NodeDrainPolicy"
    metadata: ObjectMeta
    spec: SpecV2


class PolicyView(BaseModel):
    """Serialized view of a stored row (spec always v2)."""

    model_config = ALIAS

    name: str
    spec: dict[str, Any]
    is_legacy: bool
    resource_version: int
    generation: int
    created_at: str
    updated_at: str
    migrated_at: Optional[str] = None


class LegacyPolicyView(BaseModel):
    """v1 projection: the waiting cap is hoisted back to the top level."""

    model_config = ALIAS

    name: str
    spec: dict[str, Any]
    is_legacy: bool
    resource_version: int
    generation: int
    created_at: str
    updated_at: str
    migrated_at: Optional[str] = None


class DecommissionStatus(BaseModel):
    model_config = ALIAS

    legacy_write_allowed: bool
    legacy_policy_count: int
    legacy_policies: list[str]


class BatchResult(BaseModel):
    model_config = ALIAS

    migrated: list[str]
    conflicts: list[str]
    remaining_legacy: int
    running: bool


# --------------------------------------------------------------------------- #
# Nodes: registry, label updates and effective-policy resolution
# --------------------------------------------------------------------------- #

class NodeCreate(BaseModel):
    model_config = ALIAS

    name: str = Field(min_length=1, max_length=128)
    labels: dict[str, str] = Field(default_factory=dict)


class NodeLabelsUpdate(BaseModel):
    model_config = ALIAS

    labels: dict[str, str] = Field(default_factory=dict)


class NodeView(BaseModel):
    model_config = ALIAS

    name: str
    labels: dict[str, str]
    generation: int
    created_at: str
    updated_at: str


class EffectivePolicy(BaseModel):
    """Result of resolving one node name to its unique NodeDrainPolicy.

    ``matched=false`` explicitly tells the drain controller that no policy
    selects this node; ``spec`` is always the v2 shape when a match exists.
    A tie is rejected at write time, so a stored policy set can never be
    ambiguous; if a tie is nevertheless present (for example after a direct
    DB edit), resolution answers with HTTP 409 + ``PolicyAmbiguity`` listing
    the tied policy names instead of silently picking one.
    """

    model_config = ALIAS

    node: str
    matched: bool
    policy_name: Optional[str] = None
    spec: Optional[dict[str, Any]] = None
    match_count: Optional[int] = None
    matched_selector: Optional[dict[str, str]] = None
    reason: Optional[str] = None
    ambiguous_policies: list[str] = Field(default_factory=list)


class AmbiguousNode(BaseModel):
    model_config = ALIAS

    node: str
    policies: list[str]
    match_count: int
