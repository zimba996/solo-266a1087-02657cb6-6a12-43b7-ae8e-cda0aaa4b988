"""单进程装配：协调者 + N 个 Map 节点跑在同一个 FastAPI 应用内。

用于本地快速演练和 pytest（无需 docker）。节点间走 InProcessGateway 的
直接方法调用，节点掉线语义与 HTTP 部署完全一致（offline 后抛 503）。
"""

from __future__ import annotations

from typing import List, Optional

from fastapi import FastAPI

from .coordinator import CoordinatorService
from .gateway import InProcessGateway
from .main import _register_error_handlers
from .mapnode import MapNodeService
from .routers import coordinator_api


def build_inprocess_app(node_ids: Optional[List[str]] = None) -> FastAPI:
    node_ids = node_ids or ["mapnode1", "mapnode2", "mapnode3"]
    nodes = {nid: MapNodeService(nid) for nid in node_ids}
    gateway = InProcessGateway(nodes)
    coord = CoordinatorService(gateway, node_ids)

    app = FastAPI(
        title="Gateway Log Shuffle Drill (in-process)",
        description="单进程本地恢复演练：协调者与 Map 节点同进程，"
        "通过 /api/v1 访问，节点语义与 docker 部署一致",
    )
    app.state.coordinator = coord
    app.state.nodes = nodes
    app.include_router(coordinator_api.root_router)
    app.include_router(coordinator_api.router)
    _register_error_handlers(app)
    return app


app = build_inprocess_app()
