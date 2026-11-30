"""恢复语义测试：

* 掉线后本地分片不可读（503）；
* 掉线前已拉完的分片在归并端保留；
* 只把“仍缺且原节点无法交付”的分片交给其他节点，按原切片补算；
* 作废的 Map 尝试迟到也不能发布分片；
* 同一分片重报只计一次；
* 已齐片分区照常返回汇总，未齐分区如实列出缺失。
"""

import pytest

from app.errors import Gone
from app.models import SLOT_PUBLISHED, partition_for_site


def _map_commit_pull_all(client, job_id="job-demo"):
    assert client.post(f"/api/v1/jobs/{job_id}/map", json={}).status_code == 200
    assert client.post(f"/api/v1/jobs/{job_id}/commit", json={}).status_code == 200


def _slots(client, job_id="job-demo"):
    return client.get(f"/api/v1/jobs/{job_id}").json()["slots"]


def test_offline_node_shards_unreadable(client, job_payload):
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)
    slot = next(s for s in _slots(client) if s["serving_node"] == "mapnode2")

    # mapnode2 掉线
    resp = client.post("/api/v1/nodes/mapnode2/fault", json={"online": False})
    assert resp.status_code == 200 and resp.json()["online"] is False

    # 节点本地分片无法读取 -> 503
    resp = client.post(
        f"/api/v1/jobs/job-demo/shards/{slot['slice_id']}/"
        f"{slot['partition']}/pull",
        json={},
    )
    assert resp.status_code == 503

    # 待补算清单只列出原节点掉线且仍缺的分片
    pending = client.get(
        "/api/v1/jobs/job-demo/pending-recompute"
    ).json()
    assert pending["count"] >= 1
    assert all(p["origin_node"] == "mapnode2" for p in pending["pending"])
    assert all(p["reason"] == "origin_node_offline" for p in pending["pending"])


def test_held_shards_retained_and_only_missing_recomputed(client, job_payload):
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)
    slots = _slots(client)

    # 先把 mapnode1 上 slice-a 的分片全部拉回；slice-b 只拉一个
    a_slots = [s for s in slots if s["slice_id"] == "slice-a"]
    b_slots = [s for s in slots if s["slice_id"] == "slice-b"]
    for s in a_slots:
        r = client.post(
            f"/api/v1/jobs/job-demo/shards/{s['slice_id']}/{s['partition']}/pull",
            json={},
        )
        assert r.status_code == 200 and r.json()["deduplicated"] is False
    held_b = b_slots[0]
    client.post(
        f"/api/v1/jobs/job-demo/shards/{held_b['slice_id']}/"
        f"{held_b['partition']}/pull",
        json={},
    )
    held_before = client.get("/api/v1/jobs/job-demo").json()["published"]
    assert held_before == len(a_slots) + 1

    # mapnode2 掉线后恢复
    client.post("/api/v1/nodes/mapnode2/fault", json={"online": False})
    rec = client.post("/api/v1/jobs/job-demo/recover", json={}).json()

    # 只重分配 slice-b 仍缺的分片；slice-a 与已拉的那个 slice-b 分片不动
    reassigned = rec["reassigned"]
    assert reassigned, "应当有补算动作"
    assert {r["slice_id"] for r in reassigned} == {"slice-b"}
    assert all(r["origin_node"] == "mapnode2" for r in reassigned)
    assert all(r["target_node"] != "mapnode2" for r in reassigned)
    # 新尝试编号
    assert all(r["attempt"] == 2 for r in reassigned)

    ov = client.get("/api/v1/jobs/job-demo").json()
    assert ov["published"] == ov["total_slots"]  # 旧分片保留 + 补算分片齐了
    # 保留的分片没有被重算覆盖：slice-a 仍登记在原节点、attempt 1
    a_views = [s for s in ov["slots"] if s["slice_id"] == "slice-a"]
    assert all(s["state"] == SLOT_PUBLISHED and s["attempt"] == 1
               for s in a_views)

    # 汇总结果与无故障时完全一致（按原切片补算）
    result = client.get("/api/v1/jobs/job-demo/partitions").json()
    totals = {}
    for p in result["partitions"]:
        assert p["complete"] is True
        for site, cnt in p["site_request_counts"].items():
            totals[site] = totals.get(site, 0) + cnt
    assert totals == {
        "beijing": 3, "shanghai": 2, "hangzhou": 2, "shenzhen": 1,
    }


def test_recover_noop_when_origin_healthy(client, job_payload):
    """原节点能交付时，即使分片还没拉，也不允许补算到其他节点。"""
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)

    rec = client.post("/api/v1/jobs/job-demo/recover", json={}).json()
    assert rec["reassigned"] == []
    pending = client.get(
        "/api/v1/jobs/job-demo/pending-recompute"
    ).json()
    assert pending["count"] == 0


def test_invalidated_attempt_late_commit_never_publishes(client, job_payload):
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)
    node1 = client.nodes["mapnode1"]
    node3 = client.nodes["mapnode3"]

    # 显式把 slice-a 交给 mapnode3 补算（旧 attempt 1 被作废）
    r = client.post(
        "/api/v1/jobs/job-demo/slices/slice-a/reassign",
        json={"target_node_id": "mapnode3"},
    )
    assert r.status_code == 200
    assert all(s["attempt"] == 2 for s in r.json()["slots"])

    # 旧节点上的 attempt 1 已作废：迟到 commit / map / 拉取一律拒绝
    with pytest.raises(Gone):
        node1.commit("job-demo", "slice-a", 1)
    with pytest.raises(Gone):
        node1.map("job-demo", "slice-a", 1)
    with pytest.raises(Gone):
        node1.fetch_shard("job-demo", "slice-a", 1, 0)

    # 新节点 attempt 2 正常服务
    view = node3.list_job_attempts("job-demo")
    assert any(
        a["slice_id"] == "slice-a" and a["attempt"] == 2
        and a["state"] == "committed"
        for a in view
    )

    # 归并端入口同样拒收 stale 分片（双重防御）
    from app.models import ShardEnvelope

    slot = next(
        s for s in _slots(client)
        if s["slice_id"] == "slice-a" and s["state"] != SLOT_PUBLISHED
    )
    stale = ShardEnvelope(
        job_id="job-demo", slice_id="slice-a",
        partition=slot["partition"], attempt=1, counts={"beijing": 999},
    )
    with pytest.raises(Gone):
        client.coord._ingest(
            client.coord._job("job-demo"),
            client.coord._job("job-demo").slot(
                "slice-a", slot["partition"]
            ),
            stale,
        )


def test_invalidation_delivered_when_node_resumes(client, job_payload):
    """节点掉线期间错过作废通知，恢复上线时必须补发作废。"""
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)
    node2 = client.nodes["mapnode2"]

    client.post("/api/v1/nodes/mapnode2/fault", json={"online": False})
    client.post("/api/v1/jobs/job-demo/recover", json={})
    # 恢复上线：协调者把掉线期间的重分配对应的旧尝试补发作废
    client.post("/api/v1/nodes/mapnode2/fault", json={"online": True})

    with pytest.raises(Gone):
        node2.commit("job-demo", "slice-b", 1)
    with pytest.raises(Gone):
        node2.fetch_shard("job-demo", "slice-b", 1, 0)


def test_duplicate_shard_report_counted_once(client, job_payload):
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)
    slot = _slots(client)[0]
    url = (
        f"/api/v1/jobs/job-demo/shards/{slot['slice_id']}/"
        f"{slot['partition']}/pull"
    )

    first = client.post(url, json={}).json()
    second = client.post(url, json={}).json()
    third = client.post(url, json={"node_id": slot["serving_node"]}).json()

    assert first["deduplicated"] is False
    assert second["deduplicated"] is True
    assert third["deduplicated"] is True
    assert second["counts"] == first["counts"]

    # 计数没有翻倍
    p = partition_for_site(next(iter(first["counts"])), 3)
    part = client.get(
        f"/api/v1/jobs/job-demo/partitions/{p}"
    ).json()
    site = next(iter(first["counts"]))
    assert part["site_request_counts"][site] == first["counts"][site]


def test_complete_partition_served_while_others_incomplete(client, job_payload):
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)
    slots = _slots(client)
    partitions = sorted({s["partition"] for s in slots})
    target_p = partitions[0]

    # 只拉目标分区的分片
    for s in slots:
        if s["partition"] == target_p:
            r = client.post(
                f"/api/v1/jobs/job-demo/shards/{s['slice_id']}/"
                f"{s['partition']}/pull",
                json={},
            )
            assert r.status_code == 200

    ready = client.get(
        f"/api/v1/jobs/job-demo/partitions/{target_p}"
    ).json()
    assert ready["complete"] is True
    assert ready["missing"] == []
    assert ready["held_shards"] >= 1
    # 已合并的站点计数均来自已持有分片
    assert sum(ready["site_request_counts"].values()) >= ready["held_shards"]

    # 其他分区未齐：如实列出缺失分片
    other_p = partitions[1]
    pending = client.get(
        f"/api/v1/jobs/job-demo/partitions/{other_p}"
    ).json()
    assert pending["complete"] is False
    assert pending["missing"], "未齐分区必须列出缺失分片"

    # 全量视图里齐片分区照常返回汇总
    allp = client.get("/api/v1/jobs/job-demo/partitions").json()
    ready_view = next(
        p for p in allp["partitions"] if p["partition"] == target_p
    )
    assert ready_view["complete"] is True
    assert ready_view["site_request_counts"] == ready["site_request_counts"]


def test_explicit_reassign_requires_alternative_node(client, job_payload):
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)

    # 不能重分配给当前服务节点自身
    r = client.post(
        "/api/v1/jobs/job-demo/slices/slice-a/reassign",
        json={"target_node_id": "mapnode1"},
    )
    assert r.status_code == 409

    # 目标节点掉线 -> 503
    client.post("/api/v1/nodes/mapnode3/fault", json={"online": False})
    r = client.post(
        "/api/v1/jobs/job-demo/slices/slice-a/reassign",
        json={"target_node_id": "mapnode3"},
    )
    assert r.status_code == 503
    client.post("/api/v1/nodes/mapnode3/fault", json={"online": True})


def test_recompute_uses_original_slice_payload(client, job_payload):
    """补算产出的分片内容必须等于原日志切片的局部计数。"""
    client.post("/api/v1/jobs", json=job_payload)
    _map_commit_pull_all(client)

    # 先拉一个 slice-b 分片作为对照
    slots = _slots(client)
    b_slot = next(s for s in slots if s["slice_id"] == "slice-b")
    before = client.post(
        f"/api/v1/jobs/job-demo/shards/{b_slot['slice_id']}/"
        f"{b_slot['partition']}/pull",
        json={},
    ).json()

    client.post("/api/v1/nodes/mapnode2/fault", json={"online": False})
    rec = client.post("/api/v1/jobs/job-demo/recover", json={}).json()
    target = rec["reassigned"][0]["target_node"]

    # 从补算节点直接取分片，内容与原节点掉线前产出的一致
    env = client.nodes[target].fetch_shard(
        "job-demo", "slice-b", 2, b_slot["partition"]
    )
    assert env.counts == before["counts"]
