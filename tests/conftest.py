import pytest
from fastapi.testclient import TestClient

from app.inprocess import build_inprocess_app


@pytest.fixture()
def client():
    app = build_inprocess_app(["mapnode1", "mapnode2", "mapnode3"])
    with TestClient(app) as c:
        c.nodes = app.state.nodes
        c.coord = app.state.coordinator
        yield c


@pytest.fixture()
def job_payload():
    """两个日志切片，3 个归并分区；指定切片分别落在 mapnode1 / mapnode2。"""
    return {
        "job_id": "job-demo",
        "num_partitions": 3,
        "slices": [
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
        ],
    }
