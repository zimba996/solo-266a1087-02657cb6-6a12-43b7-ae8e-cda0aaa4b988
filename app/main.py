"""应用入口。

同一镜像通过环境变量 ``ROLE`` 区分角色：

* ``ROLE=coordinator``（默认）：归并端，``MAP_NODES`` 配置节点地址；
* ``ROLE=mapnode``：Map 节点，``NODE_ID`` 声明节点名。

docker compose 中每个 mapnode 容器一个进程；本地单进程演练时，
``app.inprocess`` 会把多个 Map 节点和协调者装配到同一个 FastAPI 应用里。
"""

from __future__ import annotations

import os

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .errors import ApiError
from .gateway import HttpGateway
from .mapnode import MapNodeService
from .coordinator import CoordinatorService
from .routers import coordinator_api, mapnode_api


def _register_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def _api_error(request: Request, exc: ApiError):
        return JSONResponse(
            status_code=exc.status_code,
            content=exc.to_dict(),
        )


def create_mapnode_app(node_id: str | None = None) -> FastAPI:
    node_id = node_id or os.environ.get("NODE_ID", "mapnode")
    app = FastAPI(
        title=f"Map Node {node_id}",
        description="Map 节点：持有日志切片，产出并提交 Shuffle 分片",
    )
    app.state.node = MapNodeService(node_id)
    app.include_router(mapnode_api.router)
    _register_error_handlers(app)
    return app


def create_coordinator_app(
    base_urls: dict[str, str] | None = None,
) -> FastAPI:
    base_urls = base_urls or _node_urls_from_env()
    timeout = float(os.environ.get("GATEWAY_TIMEOUT", "5"))
    gateway = HttpGateway(base_urls, timeout=timeout)
    coord = CoordinatorService(gateway, list(base_urls.keys()))
    app = FastAPI(
        title="Gateway Log Shuffle Coordinator",
        description="归并端：作业编排、分片清单、掉线恢复与按站点汇总",
    )
    app.state.coordinator = coord
    app.include_router(coordinator_api.root_router)
    app.include_router(coordinator_api.router)
    _register_error_handlers(app)
    return app


def _node_urls_from_env() -> dict[str, str]:
    """MAP_NODES=mapnode1:http://mapnode1:8000,mapnode2:http://mapnode2:8000"""
    raw = os.environ.get(
        "MAP_NODES",
        "mapnode1:http://mapnode1:8000,mapnode2:http://mapnode2:8000,"
        "mapnode3:http://mapnode3:8000",
    )
    urls: dict[str, str] = {}
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        name, _, url = item.partition(":http")
        urls[name.strip()] = "http" + url
    return urls


def create_app() -> FastAPI:
    role = os.environ.get("ROLE", "coordinator").lower()
    if role == "mapnode":
        return create_mapnode_app()
    return create_coordinator_app()


app = create_app()
