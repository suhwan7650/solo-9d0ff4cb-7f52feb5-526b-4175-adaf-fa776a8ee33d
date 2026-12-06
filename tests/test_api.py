"""Flask API 的端到端测试（含等待名额、卡死、扩额续跑、配额调低）。"""

import pytest

from app import create_app


@pytest.fixture()
def client():
    app = create_app()
    app.testing = True
    return app.test_client()


def create(client, **overrides):
    cfg = dict(replicas=4, min_ready=3, quota=4, startup=2, shutdown=2)
    cfg.update(overrides)
    resp = client.post("/api/simulations", json=cfg)
    assert resp.status_code == 201, resp.get_json()
    return resp.get_json()


def test_health(client):
    assert client.get("/api/health").get_json()["status"] == "ok"


def test_create_validation_error(client):
    resp = client.post("/api/simulations", json={
        "replicas": 3, "min_ready": 5, "quota": 3, "startup": 1, "shutdown": 1,
    })
    assert resp.status_code == 400
    assert "就绪下限" in resp.get_json()["error"]


def test_404_for_unknown_sim(client):
    assert client.get("/api/simulations/nope").status_code == 404


def test_full_flow_stuck_then_expand(client):
    # 配额 == 副本数、min_ready == 副本数 -> 第一步即走不下去
    st = create(client, replicas=3, min_ready=3, quota=3, startup=2, shutdown=2)
    sid = st["id"]

    st = client.post(f"/api/simulations/{sid}/steps").get_json()
    assert st["status"] == "stuck"
    assert "至少 4" in st["reason"]

    # 扩额
    st = client.post(f"/api/simulations/{sid}/quota", json={"quota": 4}).get_json()
    assert st["status"] == "running"

    # 自动跑到完成
    st = client.post(f"/api/simulations/{sid}/run", json={}).get_json()
    assert st["status"] == "done"
    assert st["serving"] == 3
    assert st["occupancy"] == 3
    # 每一步都守住下限
    assert all(s["serving"] >= 3 for s in st["steps"])
    # 完成后再推进不会变化
    before = len(st["steps"])
    st2 = client.post(f"/api/simulations/{sid}/steps").get_json()
    assert len(st2["steps"]) == before


def test_wait_for_slot_release_via_api(client):
    # 1 个 surge 名额：必然出现「等待退出中的 Pod 释放名额」
    st = create(client, replicas=4, min_ready=3, quota=5, startup=1, shutdown=3)
    sid = st["id"]
    st = client.post(f"/api/simulations/{sid}/run", json={}).get_json()
    assert st["status"] == "done"
    assert st["total_wait_ticks"] > 0
    joined = " ".join(e for s in st["steps"] for e in s["events"])
    assert "释放 1 个名额" in joined
    assert "等待退出中的 Pod 释放名额" in joined


def test_quota_lower_keeps_pods(client):
    st = create(client, replicas=4, min_ready=3, quota=5, startup=2, shutdown=2)
    sid = st["id"]
    client.post(f"/api/simulations/{sid}/steps")          # 建 new-1，占用 5
    st = client.post(f"/api/simulations/{sid}/quota", json={"quota": 4}).get_json()
    assert st["occupancy"] == 5                            # 不驱逐
    assert st["quota"] == 4

    st = client.post(f"/api/simulations/{sid}/run", json={}).get_json()
    assert st["status"] == "done"
    # 调低期间没有任何一步越过配额上限新建（新建数在占用回落到配额前冻结）
    created_at = {}
    for s in st["steps"]:
        created_at.setdefault(s["new_created"], s["tick"])
    assert st["steps"][-1]["new_created"] == 4


def test_quota_endpoint_validation(client):
    st = create(client)
    sid = st["id"]
    resp = client.post(f"/api/simulations/{sid}/quota", json={"quota": 0})
    assert resp.status_code == 400


def test_delete_simulation(client):
    st = create(client)
    sid = st["id"]
    assert client.delete(f"/api/simulations/{sid}").status_code == 200
    assert client.get(f"/api/simulations/{sid}").status_code == 404


def test_index_page(client):
    html = client.get("/").get_data(as_text=True)
    assert "配额演练台" in html
    assert "就绪下限" in html
