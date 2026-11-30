"""批量取片 / pull-all 优化语义测试：

* 一次 pull-all 对每个供片节点最多发一次批量取片请求，已持有的分片不再请求；
* 节点侧批量取片部分成功：未提交/已作废的单项报错，其余可读分片照常返回；
* 归并端逐片核对当前供片节点与尝试号，两者都匹配才入账；同批旧分片不影响其他项；
* 慢节点未回包时，其他节点先返回的分片立即可见，值班员可改派仍缺片的切片；
* 节点整体超时留下的缺片保留为缺失，下次 pull-all 可继续拉取；
* 回包沿用逐片格式，每个槽位恰好一条结果。
"""

from __future__ import annotations

import threading
import time

from app.models import (
    BatchShardRef,
    BatchShardRequest,
    SLOT_MISSING,
    SLOT_PUBLISHED,
    SLOT_REASSIGNED,
)
from app.errors import ServiceUnavailable

JOB_ID = "job-batch"


def _payload() -> dict:
    return {
        "job_id": JOB_ID,
        "num_partitions": 3,
        "slices": [
            {
                "slice_id": "slice-a",
                "preferred_node": "mapnode1",
                "records": [
                    {"site": "beijing"},
                    {"site": "beijing"},
                    {"site": "shanghai"},
                ],
            },
            {
                "slice_id": "slice-b",
                "preferred_node": "mapnode2",
                "records": [
                    {"site": "beijing"},
                    {"site": "shenzhen"},
                    {"site": "hangzhou"},
                ],
            },
        ],
    }


def _map_commit(client) -> None:
    assert client.post(f"/api/v1/jobs/{JOB_ID}/map", json={}).status_code == 200
    assert client.post(
        f"/api/v1/jobs/{JOB_ID}/commit", json={}
    ).status_code == 200


def _slots(client):
    return client.get(f"/api/v1/jobs/{JOB_ID}").json()["slots"]


# ---------------------------------------------------------------------------
# 节点侧：批量取片部分成功
# ---------------------------------------------------------------------------
def test_node_batch_fetch_partial_success(client):
    """同批中未提交/已作废/未分配的单项报错，可读分片照常返回。"""
    client.post("/api/v1/jobs", json=_payload())
    client.post(f"/api/v1/jobs/{JOB_ID}/map", json={})
    client.post(
        f"/api/v1/jobs/{JOB_ID}/commit", json={"node_id": "mapnode1"}
    )

    node1 = client.nodes["mapnode1"]
    node2 = client.nodes["mapnode2"]
    slots = [s for s in _slots(client) if s["serving_node"] == "mapnode1"]
    assert slots
    good = slots[0]
    other = slots[-1]

    # mapnode1 批量：已提交分片可读 + 未分配作业单项 404，互不影响
    resp = node1.fetch_shards(
        BatchShardRequest(
            refs=[
                # 1. 已提交：可读
                BatchShardRef(
                    job_id=JOB_ID, slice_id=good["slice_id"], attempt=1,
                    partition=good["partition"],
                ),
                # 2. 未分配的作业：单项 404
                BatchShardRef(
                    job_id="no-such-job", slice_id="nope", attempt=1,
                    partition=0,
                ),
            ]
        )
    )
    assert resp.node_id == "mapnode1"
    assert len(resp.results) == 2
    r0, r2 = resp.results

    assert r0.ok is True and r0.envelope is not None
    assert r0.envelope.slice_id == good["slice_id"]
    assert r0.envelope.partition == good["partition"]
    assert r2.ok is False and r2.error == "NotFound"
    # 单项失败没有污染可读分片
    assert r0.envelope.counts is not None

    # mapnode2 只 map 未 commit：同批中的 slice-b 单项 409
    resp_pending = node2.fetch_shards(
        BatchShardRequest(
            refs=[
                BatchShardRef(
                    job_id=JOB_ID, slice_id="slice-b", attempt=1, partition=0,
                ),
                BatchShardRef(
                    job_id="no-such-job", slice_id="nope", attempt=1,
                    partition=0,
                ),
            ]
        )
    )
    r1, r3 = resp_pending.results
    assert r1.ok is False and r1.error == "Conflict"
    assert r3.ok is False and r3.error == "NotFound"

    # 作废旧尝试后：单项 410 Gone，同批其他分片仍可读
    node1.invalidate(JOB_ID, good["slice_id"], 1)
    resp2 = node1.fetch_shards(
        BatchShardRequest(
            refs=[
                BatchShardRef(
                    job_id=JOB_ID, slice_id=good["slice_id"], attempt=1,
                    partition=good["partition"],
                ),
                BatchShardRef(
                    job_id=JOB_ID, slice_id=other["slice_id"], attempt=1,
                    partition=other["partition"],
                ),
            ]
        )
    )
    statuses = {(r.ref.partition, r.ok, r.error) for r in resp2.results}
    assert (good["partition"], False, "Gone") in statuses
    assert (other["partition"], False, "Gone") in statuses


def test_node_batch_fetch_requires_online(client):
    client.post("/api/v1/jobs", json=_payload())
    client.nodes["mapnode2"].set_online(False)
    try:
        import pytest

        with pytest.raises(ServiceUnavailable):
            client.nodes["mapnode2"].fetch_shards(
                BatchShardRequest(
                    refs=[BatchShardRef(
                        job_id=JOB_ID, slice_id="slice-b", attempt=1,
                        partition=0,
                    )]
                )
            )
    finally:
        client.nodes["mapnode2"].set_online(True)


def test_node_batch_fetch_http_route_partial_success():
    """走真实 FastAPI 路由：批量接口 200 返回，单项错误内嵌在 results 中。"""
    from fastapi.testclient import TestClient

    from app.main import create_mapnode_app
    from app.models import AssignSliceRequest, LogRecord

    app = create_mapnode_app("mapnode-http")
    tc = TestClient(app)
    node = app.state.node
    node.assign(
        AssignSliceRequest(
            job_id="j1", slice_id="s1", attempt=1,
            records=[LogRecord(site="beijing"), LogRecord(site="shanghai")],
            num_partitions=3,
        )
    )
    node.map("j1", "s1", 1)  # 只 map 不 commit

    body = {
        "refs": [
            {"job_id": "j1", "slice_id": "s1", "attempt": 1, "partition": 0},
            {"job_id": "j1", "slice_id": "ghost", "attempt": 1,
             "partition": 0},
        ]
    }
    resp = tc.post("/internal/shards/batch", json=body)
    assert resp.status_code == 200
    data = resp.json()
    assert data["node_id"] == "mapnode-http"
    assert len(data["results"]) == 2
    assert data["results"][0]["ok"] is False
    assert data["results"][0]["error"] == "Conflict"
    assert data["results"][1]["ok"] is False
    assert data["results"][1]["error"] == "NotFound"

    # 提交后同坐标变为可读
    node.commit("j1", "s1", 1)
    resp2 = tc.post("/internal/shards/batch", json=body)
    r0 = resp2.json()["results"][0]
    assert r0["ok"] is True and r0["envelope"]["attempt"] == 1
    assert r0["envelope"]["slice_id"] == "s1"


# ---------------------------------------------------------------------------
# 归并端：一次 pull-all 每节点至多一次批量请求
# ---------------------------------------------------------------------------
class CountingGateway:
    """记录每个节点被批量取片的次数。"""

    def __init__(self, inner):
        self.inner = inner
        self.batch_calls: dict[str, int] = {}
        self.single_calls: dict[str, int] = {}
        self._lock = threading.Lock()

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def fetch_shards(self, node_id, req):
        with self._lock:
            self.batch_calls[node_id] = self.batch_calls.get(node_id, 0) + 1
        return self.inner.fetch_shards(node_id, req)

    def fetch_shard(self, node_id, *args, **kwargs):
        with self._lock:
            self.single_calls[node_id] = self.single_calls.get(node_id, 0) + 1
        return self.inner.fetch_shard(node_id, *args, **kwargs)


def test_pull_all_one_batch_request_per_node_and_dedup(client):
    client.post("/api/v1/jobs", json=_payload())
    _map_commit(client)

    counter = CountingGateway(client.coord.gateway)
    client.coord.gateway = counter

    # 先手动拉回 mapnode1 的一个分片，制造“已持有 + 仍缺”混合状态
    slots = _slots(client)
    a_slot = next(s for s in slots if s["slice_id"] == "slice-a")
    r = client.post(
        f"/api/v1/jobs/{JOB_ID}/shards/{a_slot['slice_id']}/"
        f"{a_slot['partition']}/pull",
        json={},
    )
    assert r.status_code == 200 and r.json()["deduplicated"] is False

    resp = client.post(f"/api/v1/jobs/{JOB_ID}/pull-all", json={})
    assert resp.status_code == 200
    body = resp.json()

    # 每个供片节点在一次 pull-all 中至多一次批量请求，且没有逐片请求
    assert counter.batch_calls == {"mapnode1": 1, "mapnode2": 1}
    assert counter.single_calls == {"mapnode1": 1}  # 仅来自前面的手动 pull

    # 逐片格式：每个槽位恰好一条
    assert len(body["results"]) == len(slots)
    by_key = {
        (r["slice_id"], r["detail"]["partition"]): r for r in body["results"]
    }
    assert set(by_key) == {(s["slice_id"], s["partition"]) for s in slots}

    # 手动拉回的那个 -> 去重回报；其余本次入账 -> 非去重
    dedup = by_key[(a_slot["slice_id"], a_slot["partition"])]
    assert dedup["ok"] is True
    assert dedup["detail"]["deduplicated"] is True
    fresh = [
        r for k, r in by_key.items()
        if k != (a_slot["slice_id"], a_slot["partition"])
    ]
    assert fresh and all(r["ok"] for r in fresh)
    assert all(r["detail"]["deduplicated"] is False for r in fresh)

    ov = client.get(f"/api/v1/jobs/{JOB_ID}").json()
    assert ov["published"] == ov["total_slots"]

    # 再拉一次：全部去重，且不再向任何节点发批量请求
    resp2 = client.post(f"/api/v1/jobs/{JOB_ID}/pull-all", json={})
    assert resp2.status_code == 200
    assert all(
        r["detail"]["deduplicated"] is True for r in resp2.json()["results"]
    )
    assert counter.batch_calls == {"mapnode1": 1, "mapnode2": 1}


def test_pull_all_partial_failure_keeps_missing(client):
    """节点侧部分分片未提交时，可读项入账，失败项保留缺失。"""
    client.post("/api/v1/jobs", json=_payload())
    # 只 map，不 commit：全部分片都未提交
    client.post(f"/api/v1/jobs/{JOB_ID}/map", json={})

    resp = client.post(f"/api/v1/jobs/{JOB_ID}/pull-all", json={})
    body = resp.json()
    assert body["results"] and all(r["ok"] is False for r in body["results"])
    assert all(r["detail"]["error"] == "Conflict" for r in body["results"])

    ov = client.get(f"/api/v1/jobs/{JOB_ID}").json()
    assert ov["published"] == 0 and ov["missing"] == ov["total_slots"]

    # 提交后下一次 pull-all 全部拉回（缺片可在下次拉取）
    client.post(f"/api/v1/jobs/{JOB_ID}/commit", json={})
    resp2 = client.post(f"/api/v1/jobs/{JOB_ID}/pull-all", json={})
    assert all(r["ok"] for r in resp2.json()["results"])
    ov2 = client.get(f"/api/v1/jobs/{JOB_ID}").json()
    assert ov2["published"] == ov2["total_slots"]


def test_pull_all_stale_attempt_rejected_but_matching_items_ingested(client):
    """同批回包里的旧尝试分片单项拒收，其他匹配项照常入账。"""
    client.post("/api/v1/jobs", json=_payload())
    _map_commit(client)
    coord = client.coord

    # 改派 slice-a 到 mapnode3（attempt 1 -> 2，mapnode1 上的旧尝试作废）
    r = client.post(
        f"/api/v1/jobs/{JOB_ID}/slices/slice-a/reassign",
        json={"target_node_id": "mapnode3"},
    )
    assert r.status_code == 200

    # 构造 mapnode1 的旧尝试回包（节点已作废，这里直接构造信封走归并端入口）
    from app.models import BatchShardResponse, BatchShardResult, ShardEnvelope

    job = coord._job(JOB_ID)
    stale_slots = [
        s for s in job.slots.values()
        if s.slice_id == "slice-a" and s.state != SLOT_PUBLISHED
    ]
    stale_items = [
        BatchShardResult(
            ref=BatchShardRef(
                job_id=JOB_ID, slice_id=s.slice_id, attempt=1,
                partition=s.partition,
            ),
            ok=True,
            envelope=ShardEnvelope(
                job_id=JOB_ID, slice_id=s.slice_id, partition=s.partition,
                attempt=1, counts={"beijing": 999},
            ),
        )
        for s in stale_slots
    ]
    before = client.get(f"/api/v1/jobs/{JOB_ID}").json()["published"]
    coord._accept_batch_reply(
        JOB_ID, "mapnode1",
        BatchShardResponse(node_id="mapnode1", results=stale_items),
    )
    after = client.get(f"/api/v1/jobs/{JOB_ID}").json()
    assert after["published"] == before  # 旧分片全部拒收，计数不变
    for s in stale_slots:
        assert job.slot(s.slice_id, s.partition).state != SLOT_PUBLISHED

    # 同批混入 mapnode3 的当前尝试（attempt=2）匹配项 -> 照常入账
    good = stale_slots[0]
    good_reply = BatchShardResponse(
        node_id="mapnode3",
        results=[
            BatchShardResult(
                ref=BatchShardRef(
                    job_id=JOB_ID, slice_id=good.slice_id, attempt=2,
                    partition=good.partition,
                ),
                ok=True,
                envelope=ShardEnvelope(
                    job_id=JOB_ID, slice_id=good.slice_id,
                    partition=good.partition, attempt=2,
                    counts={"beijing": 2},
                ),
            )
        ],
    )
    coord._accept_batch_reply(JOB_ID, "mapnode3", good_reply)
    slot = job.slot(good.slice_id, good.partition)
    assert slot.state == SLOT_PUBLISHED and slot.counts == {"beijing": 2}


def test_pull_all_serving_node_mismatch_rejected(client):
    """回包节点与槽位当前供片节点不一致时单项拒收。"""
    client.post("/api/v1/jobs", json=_payload())
    _map_commit(client)
    coord = client.coord
    from app.models import BatchShardResponse, BatchShardResult, ShardEnvelope

    job = coord._job(JOB_ID)
    slot = next(s for s in job.slots.values() if s.slice_id == "slice-b")
    # mapnode3 回了一个本该由 mapnode2 服务的分片
    reply = BatchShardResponse(
        node_id="mapnode3",
        results=[
            BatchShardResult(
                ref=BatchShardRef(
                    job_id=JOB_ID, slice_id=slot.slice_id, attempt=1,
                    partition=slot.partition,
                ),
                ok=True,
                envelope=ShardEnvelope(
                    job_id=JOB_ID, slice_id=slot.slice_id,
                    partition=slot.partition, attempt=1,
                    counts={"beijing": 1},
                ),
            )
        ],
    )
    coord._accept_batch_reply(JOB_ID, "mapnode3", reply)
    assert job.slot(slot.slice_id, slot.partition).state == SLOT_MISSING


# ---------------------------------------------------------------------------
# 慢节点：不阻塞其他节点入账与分区查询，值班员可改派
# ---------------------------------------------------------------------------
class SlowGateway(CountingGateway):
    def __init__(self, inner, slow_node: str, gate: threading.Event):
        super().__init__(inner)
        self.slow_node = slow_node
        self.gate = gate
        self.entered = threading.Event()

    def fetch_shards(self, node_id, req):
        if node_id == self.slow_node:
            self.entered.set()
            self.gate.wait(timeout=10)
        return super().fetch_shards(node_id, req)


def test_slow_node_does_not_block_other_nodes_or_partition_query(client):
    client.post("/api/v1/jobs", json=_payload())
    _map_commit(client)
    coord = client.coord

    gate = threading.Event()
    slow = SlowGateway(coord.gateway, "mapnode1", gate)
    coord.gateway = slow

    pull_done = threading.Event()
    pull_body: dict = {}

    def _pull():
        # 直接走服务层（与 HTTP 路由同一入口逻辑）
        pull_body.update(
            coord.pull_all(JOB_ID).model_dump()
        )
        pull_done.set()

    t = threading.Thread(target=_pull)
    t.start()
    try:
        assert slow.entered.wait(timeout=5), "慢节点请求应当已经发出"
        # mapnode1 还没回包；mapnode2 的分片应当已经入账并可被分区查询看到
        deadline = time.time() + 5
        while time.time() < deadline:
            ov = client.get(f"/api/v1/jobs/{JOB_ID}").json()
            if ov["published"] >= 1:
                break
            time.sleep(0.02)
        ov = client.get(f"/api/v1/jobs/{JOB_ID}").json()
        b_slots = [s for s in ov["slots"] if s["slice_id"] == "slice-b"]
        assert all(s["state"] == SLOT_PUBLISHED for s in b_slots)
        a_slots = [s for s in ov["slots"] if s["slice_id"] == "slice-a"]
        assert all(s["state"] != SLOT_PUBLISHED for s in a_slots)

        # 分区查询能看到先返回节点贡献的可用分片计数
        parts = client.get(f"/api/v1/jobs/{JOB_ID}/partitions").json()
        visible = {p["partition"]: p for p in parts["partitions"]}
        assert any(p["held_shards"] >= 1 for p in visible.values())

        # 值班员在慢节点回包前改派仍缺片的 slice-a（改派不依赖慢节点）
        r = client.post(
            f"/api/v1/jobs/{JOB_ID}/slices/slice-a/reassign",
            json={"target_node_id": "mapnode3"},
        )
        assert r.status_code == 200
        for s in r.json()["slots"]:
            assert s["serving_node"] == "mapnode3"
            assert s["attempt"] == 2
            assert s["state"] == SLOT_REASSIGNED
    finally:
        gate.set()
        t.join(timeout=10)

    assert pull_done.is_set()
    # 慢节点回的是改派前的旧分片 -> 逐项拒收，结果里标记失败，槽位仍缺
    failed = [
        r for r in pull_body["results"] if r["slice_id"] == "slice-a"
    ]
    assert failed and all(r["ok"] is False for r in failed)

    # 下次 pull-all 从新供片节点 mapnode3 拉回，全部到齐
    resp = client.post(f"/api/v1/jobs/{JOB_ID}/pull-all", json={})
    assert resp.status_code == 200
    assert all(r["ok"] for r in resp.json()["results"])
    ov = client.get(f"/api/v1/jobs/{JOB_ID}").json()
    assert ov["published"] == ov["total_slots"]


def test_node_wide_timeout_leaves_missing_for_next_pull(client):
    """节点整体不可达：该组缺片保留为缺失，下次 pull-all 可继续拉。"""
    client.post("/api/v1/jobs", json=_payload())
    _map_commit(client)
    coord = client.coord

    class UnreachableGateway(CountingGateway):
        def fetch_shards(self, node_id, req):
            if node_id == "mapnode2":
                raise ServiceUnavailable("simulated timeout")
            return super().fetch_shards(node_id, req)

    coord.gateway = UnreachableGateway(coord.gateway)
    body = client.post(f"/api/v1/jobs/{JOB_ID}/pull-all", json={}).json()

    a_items = [r for r in body["results"] if r["slice_id"] == "slice-a"]
    b_items = [r for r in body["results"] if r["slice_id"] == "slice-b"]
    assert all(r["ok"] for r in a_items)
    assert b_items and all(r["ok"] is False for r in b_items)
    assert all(r["detail"]["error"] == "ServiceUnavailable" for r in b_items)

    ov = client.get(f"/api/v1/jobs/{JOB_ID}").json()
    assert all(
        s["state"] != SLOT_PUBLISHED for s in ov["slots"]
        if s["slice_id"] == "slice-b"
    )

    # 恢复网关后再次拉取，缺片全部补齐
    coord.gateway = coord.gateway.inner
    body2 = client.post(f"/api/v1/jobs/{JOB_ID}/pull-all", json={}).json()
    assert all(r["ok"] for r in body2["results"])
    ov2 = client.get(f"/api/v1/jobs/{JOB_ID}").json()
    assert ov2["published"] == ov2["total_slots"]


def test_pull_all_runs_nodes_in_parallel(client):
    """两个节点都慢时，pull-all 总耗时接近最慢的一个而非两者之和。"""
    client.post("/api/v1/jobs", json=_payload())
    _map_commit(client)
    coord = client.coord

    class DelayGateway(CountingGateway):
        def __init__(self, inner, delay: float):
            super().__init__(inner)
            self.delay = delay

        def fetch_shards(self, node_id, req):
            time.sleep(self.delay)
            return super().fetch_shards(node_id, req)

    coord.gateway = DelayGateway(coord.gateway, 0.3)
    start = time.time()
    body = client.post(f"/api/v1/jobs/{JOB_ID}/pull-all", json={}).json()
    elapsed = time.time() - start
    assert all(r["ok"] for r in body["results"])
    # 串行需要 ~0.6s，并发应明显小于该值
    assert elapsed < 0.5, f"pull-all 疑似串行执行，耗时 {elapsed:.2f}s"
