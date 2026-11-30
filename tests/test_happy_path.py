"""正常流程：提交 -> 触发 Map -> 提交 -> 拉取分片 -> 按站点汇总。"""

from app.models import partition_for_site


def test_full_happy_path(client, job_payload):
    # 1. 提交作业（带站点名的日志切片 + 归并分区数）
    resp = client.post("/api/v1/jobs", json=job_payload)
    assert resp.status_code == 200, resp.text
    overview = resp.json()
    assert overview["num_partitions"] == 3
    assert overview["total_slots"] >= 2
    assert overview["published"] == 0
    # 切片落在调用方指定的节点上
    assert overview["slices"] == {
        "slice-a": "mapnode1",
        "slice-b": "mapnode2",
    }

    # 2. 未 map 直接 commit 应被拒绝（计算与提交分开）
    resp = client.post(
        "/api/v1/jobs/job-demo/commit", json={}
    )
    assert resp.status_code == 200
    items = {r["slice_id"]: r for r in resp.json()["results"]}
    assert all(r["ok"] is False for r in items.values())

    # 3. 触发 Map 计算（仅计算，不提交）
    resp = client.post("/api/v1/jobs/job-demo/map", json={})
    assert resp.status_code == 200
    assert all(r["ok"] for r in resp.json()["results"])

    # 节点上分片尚未 commit，归并端拉取应失败
    ov = client.get("/api/v1/jobs/job-demo").json()
    first_slot = ov["slots"][0]
    resp = client.post(
        f"/api/v1/jobs/job-demo/shards/{first_slot['slice_id']}/"
        f"{first_slot['partition']}/pull",
        json={"node_id": first_slot["serving_node"]},
    )
    assert resp.status_code == 409

    # 4. 触发提交
    resp = client.post("/api/v1/jobs/job-demo/commit", json={})
    assert resp.status_code == 200
    assert all(r["ok"] for r in resp.json()["results"])

    # 5. 拉取全部分片
    resp = client.post("/api/v1/jobs/job-demo/pull-all", json={})
    assert resp.status_code == 200
    assert all(r["ok"] for r in resp.json()["results"])

    ov = client.get("/api/v1/jobs/job-demo").json()
    assert ov["published"] == ov["total_slots"]
    assert ov["missing"] == 0

    # 6. 按站点汇总：两个切片合并后的总请求数
    result = client.get("/api/v1/jobs/job-demo/partitions").json()
    totals = {}
    for p in result["partitions"]:
        assert p["complete"] is True
        for site, cnt in p["site_request_counts"].items():
            totals[site] = totals.get(site, 0) + cnt
    assert totals == {
        "beijing": 3,
        "shanghai": 2,
        "hangzhou": 2,
        "shenzhen": 1,
    }

    # 同一站点必然落在同一分区
    for site in ("beijing", "shanghai", "hangzhou", "shenzhen"):
        parts = {
            p["partition"]
            for p in result["partitions"]
            if site in p["site_request_counts"]
        }
        assert parts == {partition_for_site(site, 3)}


def test_scope_trigger_to_named_node(client, job_payload):
    client.post("/api/v1/jobs", json=job_payload)

    # 只在指定 Map 节点上触发
    resp = client.post(
        "/api/v1/jobs/job-demo/map", json={"node_id": "mapnode1"}
    )
    results = resp.json()["results"]
    assert len(results) == 1
    assert results[0]["node_id"] == "mapnode1"
    assert results[0]["slice_id"] == "slice-a"

    resp = client.post(
        "/api/v1/jobs/job-demo/commit", json={"node_id": "mapnode2"}
    )
    # mapnode2 上的 slice-b 还没 map，commit 失败
    assert resp.json()["results"][0]["ok"] is False


def test_duplicate_job_and_unknown_node_rejected(client, job_payload):
    assert client.post("/api/v1/jobs", json=job_payload).status_code == 200
    assert client.post("/api/v1/jobs", json=job_payload).status_code == 409

    bad = {
        "job_id": "job-x",
        "num_partitions": 2,
        "slices": [
            {"slice_id": "s1", "preferred_node": "ghost",
             "records": [{"site": "a"}]}
        ],
    }
    assert client.post("/api/v1/jobs", json=bad).status_code == 404
