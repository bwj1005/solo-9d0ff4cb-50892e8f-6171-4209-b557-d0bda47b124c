"""FastAPI application: dual-version NodeDrainPolicy API with migration ops.

Routes
------
GET/POST  /api/v1/nodedrainpolicies            legacy read/write entry
GET/PUT   /api/v1/nodedrainpolicies/{name}     (v1 projection on read)
GET/POST  /api/v2/nodedrainpolicies            current read/write entry
GET/PUT   /api/v2/nodedrainpolicies/{name}
POST      /admin/migration/batch               one re-store batch
POST      /admin/migration/start|pause         background worker control
GET       /admin/migration/status
POST      /admin/decommission/legacy           close the v1 write entry
GET       /admin/decommission/status
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from app import db, normalizer, repository, worker
from app.schemas import (
    BatchResult,
    DecommissionStatus,
    EffectivePolicy,
    NodeCreate,
    NodeLabelsUpdate,
    NodeView,
    PolicyEnvelopeV1,
    PolicyEnvelopeV2,
    PolicyView,
)

worker_handle: Optional["worker.MigrationWorker"] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_db()
    global worker_handle
    worker_handle = worker.MigrationWorker()
    if os.environ.get("MIGRATION_AUTOSTART", "1") == "1":
        with db.write_tx() as conn:
            if repository.count_legacy(conn) > 0:
                repository.set_migration_running(conn, True)
    # The thread always runs; it simply idles while migration_state.running=0,
    # so /admin/migration/start can wake it at any time (also after restart).
    worker_handle.start()
    yield
    worker_handle.stop()


app = FastAPI(
    title="NodeDrainPolicy CRD 迁移演练",
    description=(
        "旧版 v1 把等待上限 `maxWaitSeconds` 放在 spec 顶层；"
        "新版 v2 把它收进 `drainConfig`。迁移期两版均可读写，"
        "落库统一为 v2；分批后台改写、可重启续迁，旧入口停用后迟到的 v1 写入被拒绝。"
        " 节点按名称登记后，用其标签解析唯一的生效 NodeDrainPolicy：选择器标签须全部匹配，"
        "匹配项中条件最多的一条胜出；任何节点出现首位并列时整次写入回滚并列出并列策略。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


# --------------------------------------------------------------------------- #
# Exception mapping
# --------------------------------------------------------------------------- #

@app.exception_handler(repository.NotFoundError)
async def _not_found(_, exc: repository.NotFoundError):
    return JSONResponse(status_code=404, content={"error": "NotFound", "detail": str(exc)})


@app.exception_handler(repository.GenerationConflictError)
async def _generation_conflict(_, exc: repository.GenerationConflictError):
    return JSONResponse(status_code=409, content={"error": "GenerationConflict", "detail": str(exc)})


@app.exception_handler(repository.LegacyDecommissionedError)
async def _legacy_decommissioned(_, exc: repository.LegacyDecommissionedError):
    return JSONResponse(
        status_code=410,
        content={
            "error": "LegacyEntryDecommissioned",
            "detail": (
                "v1 旧版写入入口已停用（legacy_write_allowed=false）；"
                f"策略 {exc} 请改用 /api/v2 提交。"
            ),
        },
    )


@app.exception_handler(repository.LegacyPoliciesRemainingError)
async def _legacy_remaining(_, exc: repository.LegacyPoliciesRemainingError):
    return JSONResponse(
        status_code=409,
        content={
            "error": "LegacyPoliciesRemaining",
            "detail": "仍存在旧格式策略，拒绝停用 v1 入口",
            "legacyPolicies": exc.names,
            "count": len(exc.names),
        },
    )


@app.exception_handler(repository.NodeNotFoundError)
async def _node_not_found(_, exc: repository.NodeNotFoundError):
    return JSONResponse(status_code=404, content={"error": "NodeNotFound", "detail": str(exc)})


@app.exception_handler(repository.NodeExistsError)
async def _node_exists(_, exc: repository.NodeExistsError):
    return JSONResponse(status_code=409, content={"error": "NodeExists", "detail": str(exc)})


@app.exception_handler(repository.PolicyAmbiguityError)
async def _policy_ambiguity(_, exc: repository.PolicyAmbiguityError):
    """Reject the whole write and list every tied node with its tied policies."""
    # Serialize with the camelCase aliases the rest of the API uses so the
    # documented error body matches the OpenAPI examples.
    ambiguous = [
        {
            "node": item["node"],
            "policies": item["policies"],
            "matchCount": item["match_count"],
        }
        for item in exc.nodes
    ]
    return JSONResponse(
        status_code=409,
        content={
            "error": "PolicyAmbiguity",
            "detail": (
                "写入已整体回滚：存在节点同时被条件数最多的多个策略匹配（首位并列）"
            ),
            "ambiguousNodes": ambiguous,
            "count": len(ambiguous),
        },
    )


# --------------------------------------------------------------------------- #
# Serialization helpers
# --------------------------------------------------------------------------- #

def _view(row: dict[str, Any]) -> dict[str, Any]:
    # The v2 API always emits the v2 shape, even for rows whose raw storage
    # is still the old format waiting to be re-stored by the migration job.
    if normalizer.is_legacy_spec(row["spec"]):
        row = dict(row)
        row["spec"] = normalizer.normalize_any(row["spec"])
    return PolicyView.model_validate(row).model_dump(by_alias=True)


def _v1_view(row: dict[str, Any]) -> dict[str, Any]:
    projected = dict(row)
    projected["spec"] = normalizer.project_v1(row["spec"])
    return PolicyView.model_validate(projected).model_dump(by_alias=True)


# --------------------------------------------------------------------------- #
# v2 (current) API
# --------------------------------------------------------------------------- #

@app.get("/api/v2/nodedrainpolicies", response_model=list[PolicyView],
         tags=["v2 当前版本"])
def v2_list() -> list[dict[str, Any]]:
    with db.read_tx() as conn:
        return [_view(r) for r in repository.list_policies(conn)]


@app.get("/api/v2/nodedrainpolicies/{name}", response_model=PolicyView,
         tags=["v2 当前版本"])
def v2_get(name: str) -> dict[str, Any]:
    with db.read_tx() as conn:
        return _view(repository.get_policy(conn, name))


@app.post("/api/v2/nodedrainpolicies", response_model=PolicyView, status_code=201,
          tags=["v2 当前版本"])
def v2_create(envelope: PolicyEnvelopeV2) -> dict[str, Any]:
    name = envelope.metadata.name
    spec = normalizer.normalize_v2(envelope.spec)
    with db.write_tx() as conn:
        return _view(repository.upsert_policy(conn, name, spec))


@app.put("/api/v2/nodedrainpolicies/{name}", response_model=PolicyView,
         tags=["v2 当前版本"])
def v2_put(
    name: str,
    envelope: PolicyEnvelopeV2,
    expected_generation: Optional[int] = Query(default=None, alias="expectedGeneration"),
) -> dict[str, Any]:
    if envelope.metadata.name != name:
        raise HTTPException(400, "path name and metadata.name 不一致")
    spec = normalizer.normalize_v2(envelope.spec)
    with db.write_tx() as conn:
        return _view(repository.upsert_policy(
            conn, name, spec, expected_generation=expected_generation
        ))


# --------------------------------------------------------------------------- #
# v1 (legacy) API — readable throughout; writes rejected after decommission
# --------------------------------------------------------------------------- #

@app.get("/api/v1/nodedrainpolicies", tags=["v1 旧版兼容"])
def v1_list() -> list[dict[str, Any]]:
    with db.read_tx() as conn:
        return [_v1_view(r) for r in repository.list_policies(conn)]


@app.get("/api/v1/nodedrainpolicies/{name}", tags=["v1 旧版兼容"])
def v1_get(name: str) -> dict[str, Any]:
    with db.read_tx() as conn:
        return _v1_view(repository.get_policy(conn, name))


@app.post("/api/v1/nodedrainpolicies", status_code=201, tags=["v1 旧版兼容"])
def v1_create(envelope: PolicyEnvelopeV1) -> dict[str, Any]:
    name = envelope.metadata.name
    spec = normalizer.normalize_v1(envelope.spec)
    with db.write_tx() as conn:
        # legacy_source=True => atomic gate check inside the write transaction
        return _view(repository.upsert_policy(conn, name, spec, legacy_source=True))


@app.put("/api/v1/nodedrainpolicies/{name}", tags=["v1 旧版兼容"])
def v1_put(
    name: str,
    envelope: PolicyEnvelopeV1,
    expected_generation: Optional[int] = Query(default=None, alias="expectedGeneration"),
) -> dict[str, Any]:
    if envelope.metadata.name != name:
        raise HTTPException(400, "path name and metadata.name 不一致")
    spec = normalizer.normalize_v1(envelope.spec)
    with db.write_tx() as conn:
        return _view(
            repository.upsert_policy(
                conn, name, spec,
                expected_generation=expected_generation,
                legacy_source=True,
            )
        )


# --------------------------------------------------------------------------- #
# Nodes: registration, label updates, effective policy resolution
# --------------------------------------------------------------------------- #

@app.post("/api/v2/nodes", response_model=NodeView, status_code=201,
          tags=["节点与策略选择"])
def node_create(body: NodeCreate) -> dict[str, Any]:
    with db.write_tx() as conn:
        return repository.create_node(conn, body.name, body.labels)


@app.get("/api/v2/nodes", response_model=list[NodeView], tags=["节点与策略选择"])
def node_list() -> list[dict[str, Any]]:
    with db.read_tx() as conn:
        return repository.list_nodes(conn)


@app.get("/api/v2/nodes/{name}", response_model=NodeView, tags=["节点与策略选择"])
def node_get(name: str) -> dict[str, Any]:
    with db.read_tx() as conn:
        return repository.get_node(conn, name)


@app.put("/api/v2/nodes/{name}/labels", response_model=NodeView,
         tags=["节点与策略选择"])
def node_update_labels(name: str, body: NodeLabelsUpdate) -> dict[str, Any]:
    """Replace the node's labels.

    If the new labels make two policies tie at the highest condition count,
    the update is rejected (409) and the node keeps its old labels.
    """
    with db.write_tx() as conn:
        return repository.update_node_labels(conn, name, body.labels)


@app.get("/api/v2/nodes/{name}/effective-policy", response_model=EffectivePolicy,
         tags=["节点与策略选择"])
def node_effective_policy(name: str) -> dict[str, Any]:
    """Resolve this node to the unique policy whose selector matches it.

    All selector entries must match; among matching policies the one with the
    most selector conditions wins.  ``matched=false`` + ``reason`` is returned
    when no policy selects the node.
    """
    with db.read_tx() as conn:
        return repository.resolve_effective_policy(conn, name)


# --------------------------------------------------------------------------- #
# Admin: migration control
# --------------------------------------------------------------------------- #

@app.post("/admin/migration/batch", response_model=BatchResult,
          tags=["admin 迁移管理"])
def admin_batch(batch_size: int = Query(default=2, ge=1, alias="batchSize")) -> dict[str, Any]:
    with db.write_tx() as conn:
        result = repository.batch_migrate(conn, batch_size)
    if worker_handle:
        worker_handle.kick()
    return result


@app.post("/admin/migration/start", tags=["admin 迁移管理"])
def admin_start(batch_size: int = Query(default=2, ge=1, alias="batchSize")) -> dict[str, Any]:
    with db.write_tx() as conn:
        repository.set_migration_running(conn, True, batch_size)
    if worker_handle:
        worker_handle.kick()
    with db.read_tx() as conn:
        return repository.get_migration_state(conn)


@app.post("/admin/migration/pause", tags=["admin 迁移管理"])
def admin_pause() -> dict[str, Any]:
    with db.write_tx() as conn:
        repository.set_migration_running(conn, False)
    with db.read_tx() as conn:
        return repository.get_migration_state(conn)


@app.get("/admin/migration/status", tags=["admin 迁移管理"])
def admin_status() -> dict[str, Any]:
    with db.read_tx() as conn:
        return {
            "migration_state": repository.get_migration_state(conn),
            "legacy_count": repository.count_legacy(conn),
            "runs": repository.list_runs(conn),
        }


# --------------------------------------------------------------------------- #
# Admin: decommission the v1 entry
# --------------------------------------------------------------------------- #

@app.get("/admin/decommission/status", response_model=DecommissionStatus,
         tags=["admin 迁移管理"])
def decommission_status() -> dict[str, Any]:
    with db.read_tx() as conn:
        return repository.decommission_status(conn)


@app.post("/admin/decommission/legacy", response_model=DecommissionStatus,
          tags=["admin 迁移管理"])
def decommission_legacy() -> dict[str, Any]:
    """Switch off the v1 write entry.

    Refuses with 409 and the remaining legacy policy names while any legacy
    row exists.  Once switched off, even v1 requests that were already in
    flight are rejected at commit time.
    """
    with db.write_tx() as conn:
        status = repository.disable_legacy_writes(conn)
    return status


@app.get("/healthz", tags=["meta"])
def healthz() -> dict[str, str]:
    return {"status": "ok"}
