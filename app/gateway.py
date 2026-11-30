"""Map 节点网关抽象。

* ``InProcessGateway``：同进程直接调用 ``MapNodeService``，用于测试与本地演练；
* ``HttpGateway``：通过 HTTP 调用 docker compose 中的 mapnode 容器。

网关把传输层异常（节点不可达）统一翻译成领域异常，协调者逻辑无需感知部署形态。
"""

from __future__ import annotations

from typing import Dict, List

import httpx

from .errors import ApiError, NotFound, ServiceUnavailable
from .mapnode import MapNodeService
from .models import (
    AssignSliceRequest,
    BatchShardRequest,
    BatchShardResponse,
    ShardEnvelope,
)


class NodeGateway:
    def health(self, node_id: str) -> bool:  # pragma: no cover - 接口
        raise NotImplementedError

    def assign(self, node_id: str, req: AssignSliceRequest) -> dict:
        raise NotImplementedError

    def map(self, node_id: str, job_id: str, slice_id: str, attempt: int) -> dict:
        raise NotImplementedError

    def commit(self, node_id: str, job_id: str, slice_id: str, attempt: int) -> dict:
        raise NotImplementedError

    def invalidate(
        self, node_id: str, job_id: str, slice_id: str, attempt: int
    ) -> dict:
        raise NotImplementedError

    def fetch_shard(
        self, node_id: str, job_id: str, slice_id: str, attempt: int, partition: int
    ) -> ShardEnvelope:
        raise NotImplementedError

    def fetch_shards(
        self, node_id: str, req: BatchShardRequest
    ) -> BatchShardResponse:
        """一次请求向某节点批量取片（每个供片节点每次 pull-all 至多一次）。"""
        raise NotImplementedError

    def set_online(self, node_id: str, online: bool) -> dict:
        raise NotImplementedError


class InProcessGateway(NodeGateway):
    """同进程网关：协调者与所有 Map 节点跑在一个 Python 进程内。"""

    def __init__(self, nodes: Dict[str, MapNodeService]) -> None:
        self.nodes = nodes

    def _node(self, node_id: str) -> MapNodeService:
        node = self.nodes.get(node_id)
        if node is None:
            raise NotFound(f"unknown map node '{node_id}'")
        return node

    def health(self, node_id: str) -> bool:
        node = self.nodes.get(node_id)
        return bool(node and node.online)

    def assign(self, node_id: str, req: AssignSliceRequest) -> dict:
        return self._node(node_id).assign(req)

    def map(self, node_id: str, job_id: str, slice_id: str, attempt: int) -> dict:
        return self._node(node_id).map(job_id, slice_id, attempt)

    def commit(self, node_id: str, job_id: str, slice_id: str, attempt: int) -> dict:
        return self._node(node_id).commit(job_id, slice_id, attempt)

    def invalidate(
        self, node_id: str, job_id: str, slice_id: str, attempt: int
    ) -> dict:
        return self._node(node_id).invalidate(job_id, slice_id, attempt)

    def fetch_shard(
        self, node_id: str, job_id: str, slice_id: str, attempt: int, partition: int
    ) -> ShardEnvelope:
        return self._node(node_id).fetch_shard(
            job_id, slice_id, attempt, partition
        )

    def fetch_shards(
        self, node_id: str, req: BatchShardRequest
    ) -> BatchShardResponse:
        return self._node(node_id).fetch_shards(req)

    def set_online(self, node_id: str, online: bool) -> dict:
        return self._node(node_id).set_online(online)


class HttpGateway(NodeGateway):
    """HTTP 网关：Map 节点为独立容器/进程。"""

    def __init__(self, base_urls: Dict[str, str], timeout: float = 5.0) -> None:
        # node_id -> 基础地址，如 http://mapnode1:8000
        self.base_urls = dict(base_urls)
        self.timeout = timeout
        # 仅用于健康检查缓存掉线状态（真实掉线时连接直接失败）
        self._forced_offline: set[str] = set()

    def _url(self, node_id: str, path: str) -> str:
        base = self.base_urls.get(node_id)
        if base is None:
            raise NotFound(f"unknown map node '{node_id}'")
        return f"{base.rstrip('/')}{path}"

    def _post(self, node_id: str, path: str, json: dict | None = None) -> dict:
        try:
            resp = httpx.post(
                self._url(node_id, path), json=json, timeout=self.timeout
            )
        except httpx.HTTPError as exc:
            raise ServiceUnavailable(
                f"map node '{node_id}' unreachable: {exc}"
            ) from exc
        return self._handle(resp)

    @staticmethod
    def _handle(resp: httpx.Response) -> dict:
        if resp.status_code >= 400:
            try:
                body = resp.json()
                message = body.get("message", resp.text)
                error = body.get("error", "ApiError")
            except ValueError:
                message, error = resp.text, "ApiError"
            cls = ApiError
            for sub in ApiError.__subclasses__():
                if sub.__name__ == error:
                    cls = sub
                    break
            raise cls(message, status_code=resp.status_code)
        if resp.status_code == 204:
            return {}
        return resp.json()

    def health(self, node_id: str) -> bool:
        if node_id in self._forced_offline:
            return False
        try:
            resp = httpx.get(self._url(node_id, "/health"), timeout=self.timeout)
            data = resp.json()
            return resp.status_code == 200 and data.get("online") is True
        except (httpx.HTTPError, ValueError):
            return False

    def assign(self, node_id: str, req: AssignSliceRequest) -> dict:
        return self._post(node_id, "/internal/assign", req.model_dump())

    def map(self, node_id: str, job_id: str, slice_id: str, attempt: int) -> dict:
        return self._post(
            node_id,
            "/internal/map",
            {"job_id": job_id, "slice_id": slice_id, "attempt": attempt},
        )

    def commit(self, node_id: str, job_id: str, slice_id: str, attempt: int) -> dict:
        return self._post(
            node_id,
            "/internal/commit",
            {"job_id": job_id, "slice_id": slice_id, "attempt": attempt},
        )

    def invalidate(
        self, node_id: str, job_id: str, slice_id: str, attempt: int
    ) -> dict:
        return self._post(
            node_id,
            "/internal/invalidate",
            {"job_id": job_id, "slice_id": slice_id, "attempt": attempt},
        )

    def fetch_shard(
        self, node_id: str, job_id: str, slice_id: str, attempt: int, partition: int
    ) -> ShardEnvelope:
        try:
            resp = httpx.get(
                self._url(
                    node_id,
                    f"/internal/shards/{job_id}/{slice_id}/{attempt}/{partition}",
                ),
                timeout=self.timeout,
            )
        except httpx.HTTPError as exc:
            raise ServiceUnavailable(
                f"map node '{node_id}' unreachable: {exc}"
            ) from exc
        data = self._handle(resp)
        return ShardEnvelope(**data)

    def fetch_shards(
        self, node_id: str, req: BatchShardRequest
    ) -> BatchShardResponse:
        try:
            resp = httpx.post(
                self._url(node_id, "/internal/shards/batch"),
                json=req.model_dump(),
                timeout=self.timeout,
            )
        except httpx.HTTPError as exc:
            raise ServiceUnavailable(
                f"map node '{node_id}' unreachable: {exc}"
            ) from exc
        data = self._handle(resp)
        return BatchShardResponse(**data)

    def set_online(self, node_id: str, online: bool) -> dict:
        if online:
            self._forced_offline.discard(node_id)
        else:
            self._forced_offline.add(node_id)
        return self._post(
            node_id, "/fault", {"online": online}
        )
