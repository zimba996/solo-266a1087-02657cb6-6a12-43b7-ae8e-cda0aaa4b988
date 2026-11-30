"""归并端（协调者）HTTP 路由。"""

from __future__ import annotations

from fastapi import APIRouter, Request

from ..models import (
    FaultRequest,
    JobCreateRequest,
    NodeScopedRequest,
    PullShardRequest,
    ReassignRequest,
)

router = APIRouter(prefix="/api/v1")


def _coord(request: Request):
    return request.app.state.coordinator


@router.get("/health")
def health():
    return {"service": "coordinator", "status": "ok"}


# 镜像 HEALTHCHECK 固定访问根路径 /health；归并端业务路由带 /api/v1 前缀，
# 这个根级路由在 main.py 里不带前缀注册，保证两个角色的容器探针都可用。
root_router = APIRouter()


@root_router.get("/health")
def root_health():
    return {"service": "coordinator", "status": "ok"}


# ---------------------------------------------------------------------------
# 作业
# ---------------------------------------------------------------------------
@router.post("/jobs")
def create_job(body: JobCreateRequest, request: Request):
    return _coord(request).create_job(body)


@router.get("/jobs")
def list_jobs(request: Request):
    return _coord(request).list_jobs()


@router.get("/jobs/{job_id}")
def job_overview(job_id: str, request: Request):
    return _coord(request).overview(job_id).model_dump()


# ---------------------------------------------------------------------------
# 分开触发 Map 计算 / 提交（可指定节点）
# ---------------------------------------------------------------------------
@router.post("/jobs/{job_id}/map")
def trigger_map(job_id: str, body: NodeScopedRequest, request: Request):
    return _coord(request).trigger_map(job_id, body.node_id).model_dump()


@router.post("/jobs/{job_id}/commit")
def trigger_commit(job_id: str, body: NodeScopedRequest, request: Request):
    return _coord(request).trigger_commit(job_id, body.node_id).model_dump()


# ---------------------------------------------------------------------------
# 分片拉取
# ---------------------------------------------------------------------------
@router.post("/jobs/{job_id}/shards/{slice_id}/{partition}/pull")
def pull_shard(job_id: str, slice_id: str, partition: int,
               body: PullShardRequest, request: Request):
    return _coord(request).pull_shard(
        job_id, slice_id, partition, body.node_id
    )


@router.post("/jobs/{job_id}/pull-all")
def pull_all(job_id: str, request: Request):
    return _coord(request).pull_all(job_id).model_dump()


# ---------------------------------------------------------------------------
# 节点掉线 / 恢复
# ---------------------------------------------------------------------------
@router.post("/nodes/{node_id}/fault")
def node_fault(node_id: str, body: FaultRequest, request: Request):
    return _coord(request).set_node_fault(node_id, body.online)


# ---------------------------------------------------------------------------
# 恢复 / 补算
# ---------------------------------------------------------------------------
@router.post("/jobs/{job_id}/recover")
def recover(job_id: str, request: Request):
    return _coord(request).recover(job_id)


@router.post("/jobs/{job_id}/slices/{slice_id}/reassign")
def reassign(job_id: str, slice_id: str, body: ReassignRequest,
             request: Request):
    return _coord(request).reassign_slice(job_id, slice_id, body)


@router.get("/jobs/{job_id}/pending-recompute")
def pending(job_id: str, request: Request):
    return _coord(request).pending_recompute(job_id)


# ---------------------------------------------------------------------------
# 查询汇总结果
# ---------------------------------------------------------------------------
@router.get("/jobs/{job_id}/partitions")
def all_partitions(job_id: str, request: Request):
    return _coord(request).all_partitions(job_id)


@router.get("/jobs/{job_id}/partitions/{partition}")
def one_partition(job_id: str, partition: int, request: Request):
    return _coord(request).partition_result(job_id, partition).model_dump()
