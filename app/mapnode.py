"""Map 节点服务。

职责：

1. 接收协调者分配的日志切片（带 attempt 编号）；
2. ``map`` 阶段按站点名计算站点 -> 分区 -> 请求数，形成 Shuffle 分片；
3. ``commit`` 后分片才可被归并端拉取（计算与提交分开触发）；
4. 协调者可作废某次尝试；作废后的尝试即使迟到提交也会被拒绝，
   其分片永远不能发布；
5. 节点可被置为掉线（offline），掉线后所有接口返回 503，模拟不可达。
"""

from __future__ import annotations

import threading
from typing import Dict, List, Tuple

from .errors import ApiError, Conflict, Gone, NotFound, ServiceUnavailable
from .models import (
    ATTEMPT_COMMITTED,
    ATTEMPT_INVALID,
    ATTEMPT_MAPPED,
    ATTEMPT_PENDING,
    AssignSliceRequest,
    BatchShardRequest,
    BatchShardResponse,
    BatchShardResult,
    LogRecord,
    ShardEnvelope,
    partition_for_site,
)


class _Attempt:
    def __init__(
        self,
        job_id: str,
        slice_id: str,
        attempt: int,
        records: List[LogRecord],
        num_partitions: int,
    ) -> None:
        self.job_id = job_id
        self.slice_id = slice_id
        self.attempt = attempt
        self.records = list(records)
        self.num_partitions = num_partitions
        self.state = ATTEMPT_PENDING
        # partition -> {site: count}
        self.shards: Dict[int, Dict[str, int]] = {}

    @property
    def key(self) -> Tuple[str, str, int]:
        return self.job_id, self.slice_id, self.attempt


class MapNodeService:
    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        self.online = True
        self._lock = threading.RLock()
        # (job_id, slice_id, attempt) -> _Attempt
        self._attempts: Dict[Tuple[str, str, int], _Attempt] = {}
        # (job_id, slice_id) -> 当前有效尝试编号
        self._current_attempt: Dict[Tuple[str, str], int] = {}

    # ------------------------------------------------------------------
    def _require_online(self) -> None:
        if not self.online:
            raise ServiceUnavailable(f"map node '{self.node_id}' is offline")

    def _get_attempt(self, job_id: str, slice_id: str, attempt: int) -> _Attempt:
        a = self._attempts.get((job_id, slice_id, attempt))
        if a is None:
            raise NotFound(
                f"attempt not found: job={job_id} slice={slice_id} attempt={attempt}"
            )
        return a

    def _get_current(self, job_id: str, slice_id: str) -> _Attempt:
        attempt = self._current_attempt.get((job_id, slice_id))
        if attempt is None:
            raise NotFound(f"slice not assigned to node: job={job_id} slice={slice_id}")
        return self._get_attempt(job_id, slice_id, attempt)

    # ------------------------------------------------------------------
    # 协调者内部调用
    # ------------------------------------------------------------------
    def assign(self, req: AssignSliceRequest) -> dict:
        with self._lock:
            self._require_online()
            key = (req.job_id, req.slice_id)
            current = self._current_attempt.get(key)
            if current is not None and current != req.attempt:
                # 新尝试接管该切片：旧尝试作废，其分片不再允许发布
                old = self._attempts.get((req.job_id, req.slice_id, current))
                if old is not None:
                    old.state = ATTEMPT_INVALID
            att = _Attempt(
                req.job_id, req.slice_id, req.attempt, req.records, req.num_partitions
            )
            self._attempts[att.key] = att
            self._current_attempt[key] = req.attempt
            return {
                "node_id": self.node_id,
                "job_id": req.job_id,
                "slice_id": req.slice_id,
                "attempt": req.attempt,
                "state": att.state,
            }

    def map(self, job_id: str, slice_id: str, attempt: int) -> dict:
        """执行 Map 计算（不提交），可重复调用。"""
        with self._lock:
            self._require_online()
            att = self._get_attempt(job_id, slice_id, attempt)
            if att.state == ATTEMPT_INVALID:
                raise Gone(
                    f"attempt {attempt} of slice {slice_id} invalidated; "
                    "its shards can never be published"
                )
            if att.state == ATTEMPT_COMMITTED:
                # 已提交，幂等返回
                return self._attempt_view(att)

            shards: Dict[int, Dict[str, int]] = {}
            for rec in att.records:
                p = partition_for_site(rec.site, att.num_partitions)
                bucket = shards.setdefault(p, {})
                bucket[rec.site] = bucket.get(rec.site, 0) + 1
            att.shards = shards
            att.state = ATTEMPT_MAPPED
            return self._attempt_view(att)

    def commit(self, job_id: str, slice_id: str, attempt: int) -> dict:
        """提交分片。计算与提交分开，未计算先提交会被拒绝。"""
        with self._lock:
            self._require_online()
            att = self._get_attempt(job_id, slice_id, attempt)
            if att.state == ATTEMPT_INVALID:
                # 作废的尝试即使迟到提交也不能发布分片
                raise Gone(
                    f"attempt {attempt} of slice {slice_id} invalidated; "
                    "late commit rejected"
                )
            if att.state == ATTEMPT_PENDING:
                raise Conflict(
                    f"attempt {attempt} not mapped yet; call /map before /commit"
                )
            if att.state == ATTEMPT_COMMITTED:
                return self._attempt_view(att)  # 幂等
            att.state = ATTEMPT_COMMITTED
            return self._attempt_view(att)

    def invalidate(self, job_id: str, slice_id: str, attempt: int) -> dict:
        """协调者作废某次尝试（含已提交的）。作废后分片立即不可拉取。"""
        with self._lock:
            att = self._attempts.get((job_id, slice_id, attempt))
            if att is None:
                # 节点掉线期间可能没收到作废，登记一个墓碑即可
                att = _Attempt(job_id, slice_id, attempt, [], 0)
                self._attempts[att.key] = att
            att.state = ATTEMPT_INVALID
            return {
                "node_id": self.node_id,
                "job_id": job_id,
                "slice_id": slice_id,
                "attempt": attempt,
                "state": ATTEMPT_INVALID,
            }

    def fetch_shard(
        self, job_id: str, slice_id: str, attempt: int, partition: int
    ) -> ShardEnvelope:
        with self._lock:
            self._require_online()
            att = self._get_attempt(job_id, slice_id, attempt)
            if att.state == ATTEMPT_INVALID:
                raise Gone(
                    f"attempt {attempt} invalidated; shard is no longer servable"
                )
            if att.state != ATTEMPT_COMMITTED:
                raise Conflict(
                    f"shard not committed: slice={slice_id} partition={partition} "
                    f"state={att.state}"
                )
            counts = att.shards.get(partition)
            if counts is None:
                # 该切片在此分区没有数据：返回空分片仍是合法的已提交分片
                counts = {}
            return ShardEnvelope(
                job_id=job_id,
                slice_id=slice_id,
                partition=partition,
                attempt=attempt,
                counts=dict(counts),
            )

    def fetch_shards(self, req: BatchShardRequest) -> BatchShardResponse:
        """批量取片：每个分片独立判定，单项失败不影响同批其他分片。

        未提交（pending/mapped）返回 409 语义的单项错误，已作废（invalid）
        返回 410 语义的单项错误，未分配返回 404 语义的单项错误；
        其余已提交分片照常返回。
        """
        with self._lock:
            self._require_online()
            results: List[BatchShardResult] = []
            for ref in req.refs:
                try:
                    env = self.fetch_shard(
                        ref.job_id, ref.slice_id, ref.attempt, ref.partition
                    )
                    results.append(
                        BatchShardResult(ref=ref, ok=True, envelope=env)
                    )
                except ApiError as exc:
                    results.append(
                        BatchShardResult(
                            ref=ref,
                            ok=False,
                            error=type(exc).__name__,
                            message=str(exc),
                        )
                    )
            return BatchShardResponse(node_id=self.node_id, results=results)

    def set_online(self, online: bool) -> dict:
        with self._lock:
            self.online = online
            return {"node_id": self.node_id, "online": self.online}

    # ------------------------------------------------------------------
    def list_job_attempts(self, job_id: str) -> List[dict]:
        with self._lock:
            return [
                self._attempt_view(a)
                for a in self._attempts.values()
                if a.job_id == job_id
            ]

    def status(self) -> dict:
        with self._lock:
            return {
                "node_id": self.node_id,
                "online": self.online,
                "attempts": len(self._attempts),
                "slices": len(self._current_attempt),
            }

    @staticmethod
    def _attempt_view(att: _Attempt) -> dict:
        return {
            "node_id": None,
            "job_id": att.job_id,
            "slice_id": att.slice_id,
            "attempt": att.attempt,
            "state": att.state,
            "partitions": sorted(att.shards.keys()),
        }
