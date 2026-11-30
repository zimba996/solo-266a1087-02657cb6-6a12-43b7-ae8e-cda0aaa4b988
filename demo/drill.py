#!/usr/bin/env python3
"""网关日志按站点汇总 —— 本地恢复演练脚本。

两种模式：

1. 单进程模式（默认，无需 docker）：
       python demo/drill.py
   协调者和 3 个 Map 节点在同一进程内通过直接方法调用协作；

2. HTTP 模式（对接 docker compose 启动的服务）：
       docker compose up -d --build
       python demo/drill.py --base-url http://localhost:8000

演练剧本：
  提交作业 -> 触发 Map -> 分开提交 -> 拉取部分分片 -> 模拟 mapnode2 掉线
  -> 待补算清单 -> 恢复（按原切片在其他节点补算）-> 汇总结果
  -> 演示重复上报去重与作废尝试迟到拒绝。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Dict

import httpx

# 允许直接以 `python demo/drill.py` 运行：把仓库根目录加入模块搜索路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

NUM_PARTITIONS = 3
JOB_ID = "drill-job"

SLICES = [
    {
        "slice_id": "slice-a",
        "preferred_node": "mapnode1",
        "records": [
            {"site": "beijing", "path": "/", "status": 200},
            {"site": "beijing", "path": "/login", "status": 200},
            {"site": "shanghai", "path": "/", "status": 200},
            {"site": "hangzhou", "path": "/api", "status": 500},
        ],
    },
    {
        "slice_id": "slice-b",
        "preferred_node": "mapnode2",
        "records": [
            {"site": "beijing", "path": "/", "status": 200},
            {"site": "shanghai", "path": "/buy", "status": 201},
            {"site": "shenzhen", "path": "/", "status": 200},
            {"site": "hangzhou", "path": "/api", "status": 200},
        ],
    },
]


def banner(title: str) -> None:
    print("\n" + "=" * 72)
    print(f"  {title}")
    print("=" * 72)


def show(payload: Any) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2))


# ---------------------------------------------------------------------------
# HTTP 客户端（docker compose 模式）
# ---------------------------------------------------------------------------
class HttpClient:
    def __init__(self, base_url: str) -> None:
        self.client = httpx.Client(base_url=base_url, timeout=10)

    def call(self, method: str, path: str, **kw) -> Dict[str, Any]:
        resp = self.client.request(method, path, **kw)
        if resp.status_code >= 400:
            raise RuntimeError(
                f"{method} {path} -> {resp.status_code}: {resp.text}"
            )
        return resp.json() if resp.content else {}


# ---------------------------------------------------------------------------
# 单进程客户端（无需 docker）
# ---------------------------------------------------------------------------
class InProcessClient:
    def __init__(self) -> None:
        from fastapi.testclient import TestClient

        from app.inprocess import build_inprocess_app

        self._tc = TestClient(
            build_inprocess_app(["mapnode1", "mapnode2", "mapnode3"])
        )

    def call(self, method: str, path: str, json=None) -> Dict[str, Any]:
        resp = self._tc.request(method, path, json=json or {})
        if resp.status_code >= 400:
            raise RuntimeError(
                f"{method} {path} -> {resp.status_code}: {resp.text}"
            )
        return resp.json() if resp.content else {}


def run_drill(api) -> None:
    # 1. 提交带站点名的日志切片与归并分区数
    banner("1. 提交作业（2 个日志切片，3 个归并分区，指定 Map 节点）")
    overview = api.call(
        "POST", "/api/v1/jobs",
        json={"job_id": JOB_ID, "num_partitions": NUM_PARTITIONS,
              "slices": SLICES},
    )
    show({"slices": overview["slices"], "total_slots": overview["total_slots"]})

    # 2. 先演示：未计算直接提交被拒绝（计算/提交分开）
    banner("2. 计算与提交分开：未 Map 直接 Commit 被拒绝")
    rejected = api.call("POST", f"/api/v1/jobs/{JOB_ID}/commit", json={})
    show(rejected)

    # 3. 只在 mapnode1 上触发 Map，再全局触发
    banner("3. 触发 Map 计算（先只指定 mapnode1，再全量）")
    show(api.call("POST", f"/api/v1/jobs/{JOB_ID}/map",
                  json={"node_id": "mapnode1"}))
    show(api.call("POST", f"/api/v1/jobs/{JOB_ID}/map", json={}))

    # 4. 分开触发提交
    banner("4. 触发 Commit（分片此时才可被拉取）")
    show(api.call("POST", f"/api/v1/jobs/{JOB_ID}/commit", json={}))

    # 5. 只拉取 mapnode1（slice-a）的分片，mapnode2 的先留着
    banner("5. 只拉取 slice-a 的分片（slice-b 暂不拉，模拟掉线前状态）")
    slots = api.call("GET", f"/api/v1/jobs/{JOB_ID}")["slots"]
    for s in slots:
        if s["slice_id"] == "slice-a":
            show(api.call(
                "POST",
                f"/api/v1/jobs/{JOB_ID}/shards/{s['slice_id']}/"
                f"{s['partition']}/pull",
                json={},
            ))

    # 6. 模拟 mapnode2 掉线，本地分片不可读
    banner("6. 模拟 mapnode2 掉线：其本地 Shuffle 分片无法读取")
    show(api.call("POST", "/api/v1/nodes/mapnode2/fault",
                  json={"online": False}))
    bad = None
    try:
        b = next(s for s in slots if s["slice_id"] == "slice-b")
        api.call("POST",
                 f"/api/v1/jobs/{JOB_ID}/shards/{b['slice_id']}/"
                 f"{b['partition']}/pull", json={})
    except RuntimeError as exc:
        bad = str(exc)
    print(f"掉线节点拉取结果（预期 503）：{bad}")

    # 7. 待补算分片清单
    banner("7. 待补算分片：只含仍缺且原节点无法交付的分片")
    show(api.call("GET", f"/api/v1/jobs/{JOB_ID}/pending-recompute"))

    # 8. 恢复：按原日志切片在其他节点补算
    banner("8. 触发恢复：其他节点按原日志补算缺失分片（新 attempt）")
    show(api.call("POST", f"/api/v1/jobs/{JOB_ID}/recover", json={}))

    # 9. 批量拉取：每个供片节点至多一次批量请求，响应沿用逐片格式
    #    （recover 已立即拉回补算分片，这里主要演示逐片回报与去重语义）
    banner("9. 批量 pull-all：每节点至多一次请求，逐片报告结果")
    pull = api.call("POST", f"/api/v1/jobs/{JOB_ID}/pull-all", json={})
    show(pull)
    assert len(pull["results"]) == len(slots), "每个槽位恰好一条逐片结果"
    assert all(r["ok"] for r in pull["results"]), "拉取结果应当全部成功"

    # 再次 pull-all：全部已持有，按去重逐片回报，且不再向节点发取片请求
    banner("9.1 再次 pull-all：全部 deduplicated=true（缺片已清零）")
    again = api.call("POST", f"/api/v1/jobs/{JOB_ID}/pull-all", json={})
    show({
        "items": len(again["results"]),
        "all_deduplicated": all(
            r["detail"]["deduplicated"] for r in again["results"]
        ),
    })

    # 10. 重复拉取同一分片 -> 幂等去重
    banner("10. 同一分片重报只计一次（deduplicated=true）")
    a = next(s for s in slots if s["slice_id"] == "slice-a")
    show(api.call("POST",
                  f"/api/v1/jobs/{JOB_ID}/shards/{a['slice_id']}/"
                  f"{a['partition']}/pull", json={}))

    # 11. 汇总结果
    banner("11. 按站点汇总（已齐片分区照常返回，全部到齐）")
    result = api.call("GET", f"/api/v1/jobs/{JOB_ID}/partitions")
    totals: Dict[str, int] = {}
    for p in result["partitions"]:
        print(f"分区 {p['partition']} complete={p['complete']} "
              f"held={p['held_shards']} counts={p['site_request_counts']}")
        for site, cnt in p["site_request_counts"].items():
            totals[site] = totals.get(site, 0) + cnt
    print(f"\n全站请求总数: {json.dumps(totals, ensure_ascii=False, sort_keys=True)}")
    expected = {"beijing": 3, "shanghai": 2, "hangzhou": 2, "shenzhen": 1}
    assert totals == expected, f"汇总结果不正确: {totals} != {expected}"
    print("校验通过 ✓")

    banner("演练完成")


def main() -> int:
    parser = argparse.ArgumentParser(description="Map/Shuffle 本地恢复演练")
    parser.add_argument(
        "--base-url",
        help="协调者地址（docker compose 模式）；不填则使用单进程模式",
    )
    args = parser.parse_args()
    if args.base_url:
        print(f"[模式] HTTP -> {args.base_url}（请先 docker compose up -d --build）")
        api = HttpClient(args.base_url.rstrip("/"))
    else:
        print("[模式] 单进程（无需 docker）")
        api = InProcessClient()
    run_drill(api)
    return 0


if __name__ == "__main__":
    sys.exit(main())
