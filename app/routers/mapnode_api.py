"""Map 节点 HTTP 路由。"""

from __future__ import annotations

from fastapi import APIRouter, Request

from ..models import (
    BatchShardRequest,
    FaultRequest,
    MapAttemptRequest,
    AssignSliceRequest,
)

router = APIRouter()


def _node(request: Request):
    return request.app.state.node


@router.get("/health")
def health(request: Request):
    node = _node(request)
    return {"node_id": node.node_id, "online": node.online}


@router.post("/fault")
def set_fault(request: Request, body: FaultRequest):
    return _node(request).set_online(body.online)


@router.get("/status")
def status(request: Request):
    return _node(request).status()


@router.get("/jobs/{job_id}/attempts")
def job_attempts(job_id: str, request: Request):
    return {"attempts": _node(request).list_job_attempts(job_id)}


# ---------------------------------------------------------------------------
# 协调者 -> Map 节点内部接口
# ---------------------------------------------------------------------------
@router.post("/internal/assign")
def internal_assign(body: AssignSliceRequest, request: Request):
    return _node(request).assign(body)


@router.post("/internal/map")
def internal_map(body: MapAttemptRequest, request: Request):
    return _node(request).map(body.job_id, body.slice_id, body.attempt)


@router.post("/internal/commit")
def internal_commit(body: MapAttemptRequest, request: Request):
    return _node(request).commit(body.job_id, body.slice_id, body.attempt)


@router.post("/internal/invalidate")
def internal_invalidate(body: MapAttemptRequest, request: Request):
    return _node(request).invalidate(body.job_id, body.slice_id, body.attempt)


@router.get("/internal/shards/{job_id}/{slice_id}/{attempt}/{partition}")
def internal_fetch(job_id: str, slice_id: str, attempt: int, partition: int,
                   request: Request):
    env = _node(request).fetch_shard(job_id, slice_id, attempt, partition)
    return env.model_dump()


@router.post("/internal/shards/batch")
def internal_fetch_batch(body: BatchShardRequest, request: Request):
    """批量取片：同批中未提交/已作废的分片单项报错，其余照常返回。"""
    return _node(request).fetch_shards(body).model_dump()
