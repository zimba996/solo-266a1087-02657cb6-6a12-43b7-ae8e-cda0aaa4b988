"""协调者 / 归并端服务。

核心不变量：

1. 归并端为每个 ``(slice_id, partition)`` 维护一个分片槽位。**掉线前已拉完的
   分片永久保留**，节点恢复或切片重算都不会清掉它。
2. 只有归并端仍缺、且原 Map 节点无法交付（掉线）的分片才会被重分配；
   重分配严格按**原日志切片**在其他节点上补算（新 attempt）。
3. 旧 attempt 一律作废：作废的 Map 尝试即使迟到提交，节点侧也拒绝发布；
   归并端再次校验 attempt，stale 分片拒收。
4. 同一分片重复上报只计一次（按槽位幂等去重）。
5. 分区的全部分片到齐后，按站点合并局部计数返回汇总结果。
"""

from __future__ import annotations

import threading
from typing import Dict, List, Optional, Tuple

from .errors import Conflict, Gone, NotFound, ServiceUnavailable
from .gateway import NodeGateway
from .models import (
    SLOT_MISSING,
    SLOT_PUBLISHED,
    SLOT_REASSIGNED,
    AssignSliceRequest,
    BulkItem,
    BulkResponse,
    JobCreateRequest,
    JobOverview,
    LogRecord,
    PartitionResult,
    ReassignRequest,
    ReassignView,
    ShardEnvelope,
    ShardRef,
    ShardSlotView,
    partition_for_site,
)


class SliceState:
    def __init__(
        self,
        slice_id: str,
        records: List[LogRecord],
        origin_node: str,
        num_partitions: int,
    ) -> None:
        self.slice_id = slice_id
        # 原日志切片始终保留，补算时按它重新分发
        self.records = list(records)
        self.origin_node = origin_node
        self.num_partitions = num_partitions
        self.attempt = 1
        # 当前承载该切片的节点（补算后会切换）
        self.serving_node = origin_node


class ShardSlot:
    """一个 (slice, partition) 分片在归并端的状态。"""

    def __init__(self, slice_id: str, partition: int, origin_node: str) -> None:
        self.slice_id = slice_id
        self.partition = partition
        self.origin_node = origin_node
        self.serving_node = origin_node
        self.attempt = 1
        self.state = SLOT_MISSING
        # 已发布分片内容（站点 -> 请求数）；发布后不允许被覆盖
        self.counts: Optional[Dict[str, int]] = None

    def view(self) -> ShardSlotView:
        return ShardSlotView(
            slice_id=self.slice_id,
            partition=self.partition,
            origin_node=self.origin_node,
            serving_node=self.serving_node,
            attempt=self.attempt,
            state=self.state,
        )


class JobState:
    def __init__(self, job_id: str, num_partitions: int) -> None:
        self.job_id = job_id
        self.num_partitions = num_partitions
        self.slices: Dict[str, SliceState] = {}
        # (slice_id, partition) -> slot
        self.slots: Dict[Tuple[str, int], ShardSlot] = {}

    def slot(self, slice_id: str, partition: int) -> ShardSlot:
        s = self.slots.get((slice_id, partition))
        if s is None:
            raise NotFound(
                f"shard slot not found: slice={slice_id} partition={partition}"
            )
        return s


class CoordinatorService:
    def __init__(self, gateway: NodeGateway, node_ids: List[str]) -> None:
        if not node_ids:
            raise ValueError("at least one map node is required")
        self.gateway = gateway
        self.node_ids = list(node_ids)
        self._lock = threading.RLock()
        self._jobs: Dict[str, JobState] = {}
        self._rr = 0  # 轮询计数器

    # ==================================================================
    # 作业提交
    # ==================================================================
    def create_job(self, req: JobCreateRequest) -> dict:
        with self._lock:
            if req.job_id in self._jobs:
                raise Conflict(f"job '{req.job_id}' already exists")
            unknown = [
                n
                for n in {s.preferred_node for s in req.slices if s.preferred_node}
                if n not in self.node_ids
            ]
            if unknown:
                raise NotFound(f"unknown map node(s): {', '.join(sorted(unknown))}")

            job = JobState(req.job_id, req.num_partitions)
            for spec in req.slices:
                if spec.slice_id in job.slices:
                    raise Conflict(f"duplicate slice_id '{spec.slice_id}' in job")
                node = spec.preferred_node or self._pick_node()
                sl = SliceState(
                    spec.slice_id, spec.records, node, req.num_partitions
                )
                job.slices[spec.slice_id] = sl

                # 切片下发到 Map 节点（attempt=1）
                self.gateway.assign(
                    node,
                    AssignSliceRequest(
                        job_id=req.job_id,
                        slice_id=spec.slice_id,
                        attempt=1,
                        records=spec.records,
                        num_partitions=req.num_partitions,
                    ),
                )

                # 该切片涉及的分区槽位（只建实际出现站点的分区，空分区无需分片）
                touched = {
                    partition_for_site(r.site, req.num_partitions)
                    for r in spec.records
                }
                for p in touched:
                    job.slots[(spec.slice_id, p)] = ShardSlot(
                        spec.slice_id, p, node
                    )

            self._jobs[req.job_id] = job
            return self.overview(req.job_id).model_dump()

    def _pick_node(self, exclude: Optional[set[str]] = None) -> str:
        exclude = exclude or set()
        for _ in range(len(self.node_ids)):
            node = self.node_ids[self._rr % len(self.node_ids)]
            self._rr += 1
            if node not in exclude:
                return node
        raise Conflict("no healthy alternative map node available")

    def _job(self, job_id: str) -> JobState:
        job = self._jobs.get(job_id)
        if job is None:
            raise NotFound(f"job '{job_id}' not found")
        return job

    # ==================================================================
    # 分开触发：Map 计算 / 提交（可指定节点）
    # ==================================================================
    def _target_slices(
        self, job: JobState, node_id: Optional[str]
    ) -> List[SliceState]:
        if node_id is None:
            return list(job.slices.values())
        if node_id not in self.node_ids:
            raise NotFound(f"unknown map node '{node_id}'")
        return [
            s for s in job.slices.values() if s.serving_node == node_id
        ]

    def trigger_map(self, job_id: str, node_id: Optional[str]) -> BulkResponse:
        with self._lock:
            job = self._job(job_id)
            return self._bulk(job, "map", node_id, self._do_map)

    def trigger_commit(self, job_id: str, node_id: Optional[str]) -> BulkResponse:
        with self._lock:
            job = self._job(job_id)
            return self._bulk(job, "commit", node_id, self._do_commit)

    def _bulk(self, job, action, node_id, fn) -> BulkResponse:
        results: List[BulkItem] = []
        for sl in self._target_slices(job, node_id):
            try:
                detail = fn(job, sl)
                results.append(
                    BulkItem(
                        node_id=sl.serving_node, slice_id=sl.slice_id,
                        ok=True, detail=detail,
                    )
                )
            except Exception as exc:  # 单切片失败不影响其他切片
                results.append(
                    BulkItem(
                        node_id=sl.serving_node, slice_id=sl.slice_id,
                        ok=False,
                        detail={"error": type(exc).__name__, "message": str(exc)},
                    )
                )
        return BulkResponse(job_id=job.job_id, action=action, results=results)

    def _do_map(self, job: JobState, sl: SliceState) -> dict:
        return self.gateway.map(
            sl.serving_node, job.job_id, sl.slice_id, sl.attempt
        )

    def _do_commit(self, job: JobState, sl: SliceState) -> dict:
        return self.gateway.commit(
            sl.serving_node, job.job_id, sl.slice_id, sl.attempt
        )

    # ==================================================================
    # 拉取分片：归并端保留已拉完的分片；重复上报只计一次
    # ==================================================================
    def pull_shard(
        self,
        job_id: str,
        slice_id: str,
        partition: int,
        node_id: Optional[str] = None,
    ) -> dict:
        with self._lock:
            job = self._job(job_id)
            slot = job.slot(slice_id, partition)

            # 已持有：直接返回，不重复计数
            if slot.state == SLOT_PUBLISHED:
                return {
                    "job_id": job_id,
                    "slice_id": slice_id,
                    "partition": partition,
                    "state": SLOT_PUBLISHED,
                    "deduplicated": True,
                    "counts": slot.counts,
                }

            target = node_id or slot.serving_node
            if node_id is not None and node_id not in self.node_ids:
                raise NotFound(f"unknown map node '{node_id}'")

            env: ShardEnvelope = self.gateway.fetch_shard(
                target, job_id, slice_id, slot.attempt, partition
            )
            self._ingest(job, slot, env)
            return {
                "job_id": job_id,
                "slice_id": slice_id,
                "partition": partition,
                "state": SLOT_PUBLISHED,
                "deduplicated": False,
                "counts": slot.counts,
            }

    def _ingest(self, job: JobState, slot: ShardSlot, env: ShardEnvelope) -> None:
        """归并端入口的双重防御：stale attempt 拒收 + 槽位幂等。"""
        if slot.state == SLOT_PUBLISHED:
            return  # 同一分片重报只计一次
        if env.attempt != slot.attempt:
            raise Gone(
                f"stale attempt {env.attempt} for shard "
                f"({slot.slice_id}, p{slot.partition}); current attempt is "
                f"{slot.attempt}, shard rejected"
            )
        if env.slice_id != slot.slice_id or env.partition != slot.partition:
            raise Conflict("shard envelope does not match requested slot")
        slot.counts = dict(env.counts)
        slot.state = SLOT_PUBLISHED

    def pull_all(self, job_id: str) -> BulkResponse:
        """尽力拉取当前所有缺失分片（节点掉线的会失败并保留为缺失）。"""
        with self._lock:
            job = self._job(job_id)
            results: List[BulkItem] = []
            for (slice_id, partition), slot in sorted(job.slots.items()):
                if slot.state == SLOT_PUBLISHED:
                    results.append(
                        BulkItem(
                            node_id=slot.serving_node, slice_id=slice_id,
                            ok=True,
                            detail={"partition": partition,
                                    "state": SLOT_PUBLISHED,
                                    "deduplicated": True},
                        )
                    )
                    continue
                try:
                    detail = self.pull_shard(
                        job_id, slice_id, partition, slot.serving_node
                    )
                    results.append(
                        BulkItem(
                            node_id=slot.serving_node, slice_id=slice_id,
                            ok=True, detail=detail,
                        )
                    )
                except Exception as exc:
                    results.append(
                        BulkItem(
                            node_id=slot.serving_node, slice_id=slice_id,
                            ok=False,
                            detail={"partition": partition,
                                    "error": type(exc).__name__,
                                    "message": str(exc)},
                        )
                    )
            return BulkResponse(job_id=job_id, action="pull_all", results=results)

    # ==================================================================
    # 节点掉线 / 恢复
    # ==================================================================
    def set_node_fault(self, node_id: str, online: bool) -> dict:
        with self._lock:
            if node_id not in self.node_ids:
                raise NotFound(f"unknown map node '{node_id}'")
            if online:
                result = self.gateway.set_online(node_id, True)
                # 节点重新上线：把掉线期间已被重分配的旧尝试补发作废，
                # 保证迟到的旧分片永远不能发布。该节点可能是切片的原节点，
                # 也可能是某次补算的中间节点，统一按“非当前服务节点上的
                # 所有旧 attempt”处理。
                for job in self._jobs.values():
                    for sl in job.slices.values():
                        if sl.serving_node == node_id:
                            continue  # 当前仍由它服务，其 attempt 有效
                        for stale in range(1, sl.attempt):
                            try:
                                self.gateway.invalidate(
                                    node_id, job.job_id, sl.slice_id, stale
                                )
                            except ApiError:
                                pass
                return result
            return self.gateway.set_online(node_id, False)

    # ==================================================================
    # 恢复：只把“仍缺且原节点无法交付”的分片交给其他节点，按原切片补算
    # ==================================================================
    def recover(self, job_id: str) -> dict:
        with self._lock:
            job = self._job(job_id)
            actions: List[ReassignView] = []

            # 1. 找出仍缺、且原节点无法交付的分片，按切片分组
            by_slice: Dict[str, List[ShardSlot]] = {}
            for slot in job.slots.values():
                if slot.state == SLOT_PUBLISHED:
                    continue  # 已拉完的分片保留，绝不动它
                origin_ok = self.gateway.health(slot.origin_node)
                if origin_ok and slot.state != SLOT_REASSIGNED:
                    # 原节点还活着且未重分配过：不补算，等它自己提交/被拉取
                    continue
                by_slice.setdefault(slot.slice_id, []).append(slot)

            for slice_id, missing_slots in by_slice.items():
                sl = job.slices[slice_id]
                target = self._pick_node(exclude={sl.serving_node})

                # 2. 作废旧节点上的旧尝试（节点在线则立即通知；不在线则等
                #    其恢复时在 set_node_fault 里补发作废）
                old_attempt = sl.attempt
                if self.gateway.health(sl.serving_node):
                    self.gateway.invalidate(
                        sl.serving_node, job_id, slice_id, old_attempt
                    )

                # 3. 按【原日志切片】在新节点上补算，attempt + 1
                new_attempt = old_attempt + 1
                self.gateway.assign(
                    target,
                    AssignSliceRequest(
                        job_id=job_id,
                        slice_id=slice_id,
                        attempt=new_attempt,
                        records=sl.records,  # 原切片，原样补算
                        num_partitions=job.num_partitions,
                    ),
                )
                self.gateway.map(
                    target, job_id, slice_id, new_attempt
                )
                self.gateway.commit(
                    target, job_id, slice_id, new_attempt
                )

                sl.attempt = new_attempt
                sl.serving_node = target
                for slot in missing_slots:
                    slot.attempt = new_attempt
                    slot.serving_node = target
                    slot.state = SLOT_REASSIGNED
                    actions.append(
                        ReassignView(
                            slice_id=slice_id,
                            partition=slot.partition,
                            origin_node=slot.origin_node,
                            target_node=target,
                            attempt=new_attempt,
                            state=SLOT_REASSIGNED,
                        )
                    )

            # 4. 立即从新节点拉回补算分片
            pulled: List[BulkItem] = []
            for view in actions:
                try:
                    detail = self.pull_shard(
                        job_id, view.slice_id, view.partition, view.target_node
                    )
                    pulled.append(
                        BulkItem(
                            node_id=view.target_node,
                            slice_id=view.slice_id, ok=True, detail=detail,
                        )
                    )
                except Exception as exc:
                    pulled.append(
                        BulkItem(
                            node_id=view.target_node,
                            slice_id=view.slice_id, ok=False,
                            detail={"error": type(exc).__name__,
                                    "message": str(exc)},
                        )
                    )

            return {
                "job_id": job_id,
                "reassigned": [a.model_dump() for a in actions],
                "pull_results": [p.model_dump() for p in pulled],
            }

    def reassign_slice(
        self, job_id: str, slice_id: str, req: ReassignRequest
    ) -> dict:
        """显式把某切片的缺失分片交给指定（或自动挑选的）节点补算。"""
        with self._lock:
            job = self._job(job_id)
            if slice_id not in job.slices:
                raise NotFound(f"slice '{slice_id}' not found in job")
            sl = job.slices[slice_id]
            missing = [
                s for s in job.slots.values()
                if s.slice_id == slice_id and s.state != SLOT_PUBLISHED
            ]
            if not missing:
                raise Conflict(
                    f"all shards of slice '{slice_id}' are already held; "
                    "nothing to recompute"
                )
            target = req.target_node_id or self._pick_node(
                exclude={sl.serving_node}
            )
            if target not in self.node_ids:
                raise NotFound(f"unknown map node '{target}'")
            if target == sl.serving_node:
                raise Conflict(
                    f"node '{target}' is already serving slice '{slice_id}'"
                )
            if self.gateway.health(target) is False:
                raise ServiceUnavailable(
                    f"target node '{target}' is offline"
                )

            old_attempt = sl.attempt
            if self.gateway.health(sl.serving_node):
                self.gateway.invalidate(
                    sl.serving_node, job_id, slice_id, old_attempt
                )
            new_attempt = old_attempt + 1
            self.gateway.assign(
                target,
                AssignSliceRequest(
                    job_id=job_id, slice_id=slice_id, attempt=new_attempt,
                    records=sl.records, num_partitions=job.num_partitions,
                ),
            )
            self.gateway.map(target, job_id, slice_id, new_attempt)
            self.gateway.commit(target, job_id, slice_id, new_attempt)

            sl.attempt = new_attempt
            sl.serving_node = target
            views = []
            for slot in missing:
                slot.attempt = new_attempt
                slot.serving_node = target
                slot.state = SLOT_REASSIGNED
                views.append(slot.view().model_dump())
            return {"job_id": job_id, "slice_id": slice_id, "slots": views}

    # ==================================================================
    # 查询
    # ==================================================================
    def pending_recompute(self, job_id: str) -> dict:
        """列出待补算分片：仍缺 + 原节点无法交付。"""
        with self._lock:
            job = self._job(job_id)
            pending: List[dict] = []
            for slot in sorted(job.slots.values(), key=lambda s: (s.slice_id, s.partition)):
                if slot.state == SLOT_PUBLISHED:
                    continue
                origin_ok = self.gateway.health(slot.origin_node)
                if origin_ok and slot.state != SLOT_REASSIGNED:
                    continue
                pending.append(
                    {
                        "slice_id": slot.slice_id,
                        "partition": slot.partition,
                        "origin_node": slot.origin_node,
                        "serving_node": slot.serving_node,
                        "attempt": slot.attempt,
                        "reason": (
                            "reassigned"
                            if slot.state == SLOT_REASSIGNED
                            else "origin_node_offline"
                        ),
                    }
                )
            return {"job_id": job_id, "pending": pending, "count": len(pending)}

    def partition_result(self, job_id: str, partition: int) -> PartitionResult:
        with self._lock:
            job = self._job(job_id)
            if not 0 <= partition < job.num_partitions:
                raise NotFound(
                    f"partition {partition} out of range "
                    f"[0, {job.num_partitions - 1}]"
                )
            slots = [s for s in job.slots.values() if s.partition == partition]
            held = [s for s in slots if s.state == SLOT_PUBLISHED]
            missing = [
                ShardRef(slice_id=s.slice_id, partition=s.partition)
                for s in slots
                if s.state != SLOT_PUBLISHED
            ]
            merged: Dict[str, int] = {}
            for s in held:
                for site, cnt in (s.counts or {}).items():
                    merged[site] = merged.get(site, 0) + cnt
            return PartitionResult(
                partition=partition,
                complete=not missing,
                site_request_counts=dict(sorted(merged.items())),
                missing=missing,
                held_shards=len(held),
            )

    def all_partitions(self, job_id: str) -> dict:
        with self._lock:
            job = self._job(job_id)
            results = [
                self.partition_result(job_id, p).model_dump()
                for p in range(job.num_partitions)
            ]
            complete = sum(1 for r in results if r["complete"])
            return {
                "job_id": job_id,
                "num_partitions": job.num_partitions,
                "partitions_complete": complete,
                "partitions": results,
            }

    def overview(self, job_id: str) -> JobOverview:
        with self._lock:
            job = self._job(job_id)
            states = [s.state for s in job.slots.values()]
            return JobOverview(
                job_id=job_id,
                num_partitions=job.num_partitions,
                slices={sid: sl.serving_node for sid, sl in job.slices.items()},
                total_slots=len(job.slots),
                published=states.count(SLOT_PUBLISHED),
                missing=states.count(SLOT_MISSING),
                reassigned=states.count(SLOT_REASSIGNED),
                partitions_complete=sum(
                    1
                    for p in range(job.num_partitions)
                    if all(
                        s.state == SLOT_PUBLISHED
                        for s in job.slots.values()
                        if s.partition == p
                    )
                ),
                slots=[s.view() for s in sorted(
                    job.slots.values(), key=lambda x: (x.slice_id, x.partition)
                )],
            )

    def list_jobs(self) -> dict:
        with self._lock:
            return {
                "jobs": [
                    self.overview(jid).model_dump() for jid in sorted(self._jobs)
                ]
            }
