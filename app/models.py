"""Pydantic 请求/响应模型与公共常量。"""

from __future__ import annotations

import hashlib
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


# ---------------------------------------------------------------------------
# 分片槽位状态
# ---------------------------------------------------------------------------
SLOT_MISSING = "missing"        # 尚未发布
SLOT_PUBLISHED = "published"    # 归并端已持有该分片
SLOT_REASSIGNED = "reassigned"  # 原尝试作废，已交给其他节点补算

# Map 尝试状态
ATTEMPT_PENDING = "pending"
ATTEMPT_MAPPED = "mapped"       # 计算完成，等待提交
ATTEMPT_COMMITTED = "committed"
ATTEMPT_INVALID = "invalid"     # 被协调者作废


# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------
def partition_for_site(site: str, num_partitions: int) -> int:
    """站点名 -> 稳定的归并分区号。

    同一站点的所有日志必然落入同一分区，保证按站点汇总不会被拆到两个分区。
    """
    digest = hashlib.md5(site.encode("utf-8")).hexdigest()
    return int(digest, 16) % num_partitions


# ---------------------------------------------------------------------------
# 提交作业
# ---------------------------------------------------------------------------
class LogRecord(BaseModel):
    """一条网关日志。``site`` 为站点名，其余字段原样保留。"""

    site: str = Field(..., min_length=1, description="站点名")
    method: Optional[str] = None
    path: Optional[str] = None
    status: Optional[int] = None
    bytes: Optional[int] = None
    extra: Dict[str, Any] = Field(default_factory=dict)


class SliceSpec(BaseModel):
    """一个日志切片及其（可选的）首选 Map 节点。"""

    slice_id: str
    records: List[LogRecord] = Field(default_factory=list)
    preferred_node: Optional[str] = Field(
        default=None, description="指定承载该切片的 Map 节点；不填则轮询分配"
    )


class JobCreateRequest(BaseModel):
    job_id: str = Field(..., min_length=1)
    num_partitions: int = Field(..., ge=1, description="归并分区数")
    slices: List[SliceSpec] = Field(..., min_length=1)


# ---------------------------------------------------------------------------
# 触发计算 / 提交
# ---------------------------------------------------------------------------
class NodeScopedRequest(BaseModel):
    node_id: Optional[str] = Field(
        default=None,
        description="只对指定 Map 节点生效；不填则对持有该作业切片的所有节点生效",
    )


class ShardRef(BaseModel):
    slice_id: str
    partition: int


# ---------------------------------------------------------------------------
# 拉取分片 / 节点掉线
# ---------------------------------------------------------------------------
class PullShardRequest(BaseModel):
    node_id: Optional[str] = Field(
        default=None,
        description="从哪个 Map 节点拉取；不填则使用分片当前登记的服务节点",
    )


class FaultRequest(BaseModel):
    online: bool


class ReassignRequest(BaseModel):
    target_node_id: Optional[str] = Field(
        default=None, description="指定接管补算的节点；不填则由协调者挑选健康节点"
    )


# ---------------------------------------------------------------------------
# Map 节点内部接口模型
# ---------------------------------------------------------------------------
class AssignSliceRequest(BaseModel):
    job_id: str
    slice_id: str
    attempt: int
    records: List[LogRecord]
    num_partitions: int


class MapAttemptRequest(BaseModel):
    job_id: str
    slice_id: str
    attempt: int


class ShardEnvelope(BaseModel):
    """Map 节点产出的一个 Shuffle 分片。"""

    job_id: str
    slice_id: str
    partition: int
    attempt: int
    # site -> 请求数（该切片在该分区上的局部计数)
    counts: Dict[str, int]


class BatchShardRef(BaseModel):
    """批量取片请求中的单个分片坐标。"""

    job_id: str
    slice_id: str
    attempt: int
    partition: int


class BatchShardRequest(BaseModel):
    """Map 节点批量取片请求：一次调用带上该节点需要交付的全部分片坐标。"""

    refs: List[BatchShardRef] = Field(..., min_length=1)


class BatchShardResult(BaseModel):
    """批量取片中单个分片的结果：单项失败不影响同批其他分片。"""

    ref: BatchShardRef
    ok: bool
    envelope: Optional[ShardEnvelope] = None
    error: Optional[str] = None
    message: Optional[str] = None


class BatchShardResponse(BaseModel):
    """Map 节点批量取片响应：可读分片照常返回，未提交/已作废的单项报错。"""

    node_id: str
    results: List[BatchShardResult]


# ---------------------------------------------------------------------------
# 响应模型
# ---------------------------------------------------------------------------
class BulkItem(BaseModel):
    node_id: str
    slice_id: Optional[str] = None
    ok: bool
    detail: Any = None


class BulkResponse(BaseModel):
    job_id: str
    action: str
    results: List[BulkItem]


class ShardSlotView(BaseModel):
    slice_id: str
    partition: int
    origin_node: str
    serving_node: str
    attempt: int
    state: str


class ReassignView(BaseModel):
    slice_id: str
    partition: int
    origin_node: str
    target_node: str
    attempt: int
    state: str


class PartitionResult(BaseModel):
    partition: int
    complete: bool
    site_request_counts: Dict[str, int]
    missing: List[ShardRef]
    held_shards: int


class JobOverview(BaseModel):
    job_id: str
    num_partitions: int
    slices: Dict[str, str]
    total_slots: int
    published: int
    missing: int
    reassigned: int
    partitions_complete: int
    slots: List[ShardSlotView]
