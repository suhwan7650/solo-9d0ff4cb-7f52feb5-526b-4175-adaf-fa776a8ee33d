"""发布诊断（diagnosis）的引擎与 API 测试。

覆盖任务要求的两条演练页自测主线：
1. 途中降配额后「新版先就绪」、投影正确报出后续拍数并能自动跑完；
2. 按诊断给出的（经投影验证的）最低配额扩额续跑——
   包括旧的 quota+1 建议在「占用高于配额」时失效的回归场景；
以及步数上限提示、调额当拍刷新、诊断不污染时间线等约束。
"""

import itertools

import pytest

from app import create_app
from app.simulator import Simulation, STUCK, DONE


# ---------- 引擎级辅助 ----------
def make(**kw):
    defaults = dict(replicas=4, min_ready=3, quota=5, startup=2, shutdown=3,
                    max_ticks=500)
    defaults.update(kw)
    return Simulation(**defaults)


def eta(d, kind):
    return d["eta"][kind]


# ---------- 诊断结构与纯投影约束 ----------
def test_state_contains_diagnosis_shape():
    sim = make()
    d = sim.state()["diagnosis"]
    assert d["as_of_tick"] == 0
    assert d["kind"] in {
        "running", "on_track", "will_block", "cap_forecast",
        "blocked", "cap", "done",
    }
    for key in ("create", "terminate", "release", "ready", "complete"):
        e = d["eta"][key]
        assert {"available", "in_ticks", "at_tick", "text", "within_cap"} <= set(e)
        if e["available"]:
            assert isinstance(e["in_ticks"], int) and e["in_ticks"] >= 0
    assert "max_ticks" in d["cap"] and "remaining_ticks" in d["cap"]
    assert isinstance(d["milestones"], list)
    assert "starting" in d["in_flight"] and "terminating" in d["in_flight"]


def test_diagnosis_does_not_write_timeline():
    sim = make()
    sim.step()
    sim.set_quota(4)
    n_steps = len(sim.steps)
    sim.diagnosis()
    sim.state()
    sim.diagnosis()
    assert len(sim.steps) == n_steps
    # 预测文案不得作为事件进入时间线（时间线只记录实际发生的事）
    for s in sim.steps:
        for e in s["events"]:
            assert "影子投影" not in e


# ---------- 主线一：途中降配额，新版先就绪，演练继续 ----------
def test_new_ready_first_eta_after_mid_drill_quota_cut():
    # 4 副本 / 下限 3 / 原配额 5 / 启动 2 / 退出 3；t=1 建好 new-1 后配额 5->4
    sim = make(replicas=4, min_ready=3, quota=5, startup=2, shutdown=3)
    sim.step()                       # t=1：新建 new-1，占用 5/5
    sim.set_quota(4)                 # 途中降额（不推进时钟，诊断当拍刷新）
    d = sim.diagnosis()

    assert d["kind"] == "on_track"
    assert d["advice"] is None
    # t=3：new-1 恰好就绪，同一拍 old-1 开始退出（新版先就绪并兜底）
    assert eta(d, "terminate")["available"]
    assert eta(d, "terminate")["at_tick"] == 3
    assert eta(d, "terminate")["in_ticks"] == 2
    assert eta(d, "ready")["at_tick"] == 3
    assert eta(d, "ready")["pod_id"] == "new-1"
    # 下一次新建 new-2 在 t=9（old-1 退出释放名额、old-2 接续退出之后）
    assert eta(d, "create")["at_tick"] == 9
    assert eta(d, "create")["pod_id"] == "new-2"
    # 全程完成在 t=21
    assert eta(d, "complete")["at_tick"] == 21
    assert eta(d, "complete")["in_ticks"] == 20
    assert eta(d, "complete")["within_cap"] is True
    # 投影里程碑里能看到完整的交接链
    chain = [(m["kind"], m["at_tick"]) for m in d["milestones"]]
    assert ("release", 6) in chain and ("terminate", 6) in chain


def test_new_ready_first_flow_runs_to_done():
    sim = make(replicas=4, min_ready=3, quota=5, startup=2, shutdown=3)
    sim.step()
    sim.set_quota(4)

    # 走到 t=4：old-1 正在退出，旧网页只会反复提示「等待退出中的 Pod 释放名额」
    for _ in range(3):
        sim.step()
    d = sim.diagnosis()
    assert sim.time == 4
    assert d["kind"] == "on_track"
    # 诊断明确指出 t=6 释放名额的同一拍 old-2 会开始退出，t=21 完成
    assert eta(d, "release")["at_tick"] == 6
    assert eta(d, "terminate")["at_tick"] == 6
    assert eta(d, "complete")["at_tick"] == 21

    sim.run()
    assert sim.status == DONE
    assert sim.time == 21
    assert min(s["serving"] for s in sim.steps) >= 3
    # t=3 同一拍同时留下「新版就绪」与「旧版开始退出」的真实记录
    t3 = next(s for s in sim.steps if s["tick"] == 3)
    assert any("new-1 启动完成，开始接流量" in e for e in t3["events"])
    assert any("old-1 开始退出" in e for e in t3["events"])
    # 降额后靠退出释放的名额续跑，4 个新版最终全部建成，全程不破下限
    assert sim.steps[-1]["new_created"] == 4


# ---------- 主线二：按建议扩额续跑（含旧建议失效回归） ----------
def test_over_quota_cut_old_quota_plus_one_does_not_unblock():
    # 开局 Q=5，t=0 直接降到 3：4 个旧 Pod 占用 4 > 新配额 3，下限=副本数 4
    sim = make(replicas=4, min_ready=4, quota=5, startup=2, shutdown=2)
    sim.set_quota(3)
    sim.step()                        # t=1 即硬卡死：占用 4/3
    assert sim.status == STUCK
    assert sim.occupancy() == 4 and sim.quota == 3

    d = sim.diagnosis()
    assert d["kind"] == "blocked"
    # 正确的最低配额是 max(3,4)+1 = 5，而不是旧逻辑的 3+1=4
    assert d["advice"]["quota"] == 5
    assert d["advice"]["verified"] is True
    assert "提高到至少 5" in sim.reason
    assert "提高到至少 4" not in sim.reason

    # 照旧建议填 4：配额仍不大于占用，set_quota 不会解除阻塞，自动推进也跑不动
    st = sim.set_quota(4)
    assert st["status"] == STUCK
    assert sim.run()["status"] == STUCK

    # 采用诊断建议 5：解除并一路完成，全程守住下限 4
    st = sim.set_quota(5)
    assert st["status"] == "running"
    sim.run()
    assert sim.status == DONE
    assert min(s["serving"] for s in sim.steps) >= 4


def test_future_block_advice_waits_out_inflight_then_recommends_min_quota():
    # 途中 5->3（t=1，new-1 已建）：投影显示先走完在途，t=7 才卡在 3/3
    sim = make(replicas=4, min_ready=3, quota=5, startup=2, shutdown=2)
    sim.step()
    sim.set_quota(3)
    d = sim.diagnosis()
    assert d["kind"] == "will_block"
    adv = d["advice"]
    assert adv["blocked_tick"] == 7
    assert adv["occupancy_at_block"] == 3
    assert adv["quota"] == 4          # 到那时 max(3,3)+1
    assert adv["verified"] is True
    assert adv["applies_now_verified"] is True

    # 自动推进照常处理在途 Pod，恰好停在投影预测的卡点 t=7
    sim.run()
    assert sim.status == STUCK and sim.time == 7
    d2 = sim.diagnosis()
    assert d2["kind"] == "blocked"
    assert d2["advice"]["quota"] == 4

    # 按建议扩额续跑
    sim.set_quota(4)
    sim.run()
    assert sim.status == DONE
    assert min(s["serving"] for s in sim.steps) >= 3


def test_classic_hard_stuck_recommends_quota_plus_one_when_occupancy_equals_quota():
    sim = make(replicas=3, min_ready=3, quota=3, startup=2, shutdown=2)
    sim.step()
    d = sim.diagnosis()
    assert d["kind"] == "blocked"
    assert d["advice"]["quota"] == 4
    assert d["advice"]["verified"] is True
    sim.set_quota(4)
    sim.run()
    assert sim.status == DONE
    assert all(s["serving"] >= 3 for s in sim.steps)


# ---------- 步数上限 ----------
def test_cap_reached_diagnosis():
    sim = make(replicas=4, min_ready=3, quota=5, startup=2, shutdown=2, max_ticks=3)
    sim.run()
    assert sim.status == STUCK
    assert "最大模拟步数 3" in sim.reason
    d = sim.diagnosis()
    assert d["kind"] == "cap"
    assert d["cap"]["exhausted"] is True
    assert d["cap"]["remaining_ticks"] == 0
    assert "步数上限" in d["headline"]
    assert d["advice"] is None
    assert d["eta"]["complete"]["available"] is False


def test_cap_forecast_warns_before_limit_is_hit():
    # 机械预测 t=11 完成，上限只有 5：创建后 t=0 的诊断就应预警
    sim = make(replicas=4, min_ready=3, quota=5, startup=2, shutdown=2, max_ticks=5)
    d = sim.diagnosis()
    assert d["kind"] == "cap_forecast"
    assert d["eta"]["complete"]["at_tick"] == 11
    assert d["eta"]["complete"]["within_cap"] is False
    assert d["cap"]["forecast_within_cap"] is False
    assert d["cap_notice"] and "5" in d["cap_notice"]


# ---------- 调额当拍刷新 ----------
def test_quota_change_refreshes_diagnosis_without_tick():
    sim = make(replicas=4, min_ready=4, quota=5, startup=2, shutdown=2)
    sim.set_quota(3)
    t_before = sim.time
    d1 = sim.diagnosis()
    assert d1["as_of_tick"] == t_before == 0
    assert d1["advice"]["quota"] == 5
    # 再调一次，诊断立即换建议；时钟不动
    sim.set_quota(6)
    d2 = sim.diagnosis()
    assert sim.time == t_before == 0
    assert d2["as_of_tick"] == 0
    assert d2["advice"] is None  # Q=6 > 占用 4，投影可直接跑完，无卡点建议
    assert d2["kind"] == "on_track"
    assert eta(d2, "complete")["available"]


# ---------- 配置网格：建议配额始终经验证可完成 ----------
@pytest.mark.parametrize("r,m,q,sd,sh", [
    (r, m, q, sd, sh)
    for r in range(2, 6)
    for m in range(1, r + 1)
    for q in range(1, 7)
    for sd in (1, 2)
    for sh in (1, 2)
])
def test_grid_rollout_or_advice_always_completes(r, m, q, sd, sh):
    sim = Simulation(replicas=r, min_ready=m, quota=q, startup=sd, shutdown=sh,
                     max_ticks=100000)
    sim.run()
    if sim.status == DONE:
        # 配置本身即可换完：全程守住下限，诊断不应给出卡点建议
        assert all(s["serving"] >= m for s in sim.steps)
        assert sim.diagnosis()["advice"] is None
        return

    # 否则必为配额型硬卡死：诊断建议的最低配额必须经投影验证，采用后能跑完
    assert sim.status == STUCK
    d = sim.diagnosis()
    adv = d["advice"]
    assert adv is not None and adv["verified"] is True
    assert adv["quota"] >= max(sim.quota, sim.occupancy()) + 1
    sim.set_quota(adv["quota"])
    sim.run()
    assert sim.status == DONE
    assert all(s["serving"] >= m for s in sim.steps)


# ---------- API 端到端 ----------
@pytest.fixture()
def client():
    app = create_app()
    app.testing = True
    return app.test_client()


def create(client, **overrides):
    cfg = dict(replicas=4, min_ready=3, quota=5, startup=2, shutdown=3)
    cfg.update(overrides)
    resp = client.post("/api/simulations", json=cfg)
    assert resp.status_code == 201, resp.get_json()
    return resp.get_json()


def test_api_state_and_diagnosis_endpoint(client):
    st = create(client)
    sid = st["id"]
    assert "diagnosis" in st
    resp = client.get(f"/api/simulations/{sid}/diagnosis")
    assert resp.status_code == 200
    d = resp.get_json()
    assert d["as_of_tick"] == st["time"]
    assert set(d["eta"]) == {"create", "terminate", "release", "ready", "complete"}
    assert client.get("/api/simulations/nope/diagnosis").status_code == 404


def test_api_page_one_new_ready_first_then_run(client):
    st = create(client)
    sid = st["id"]
    client.post(f"/api/simulations/{sid}/steps")          # t=1 建 new-1
    st = client.post(f"/api/simulations/{sid}/quota", json={"quota": 4}).get_json()
    d = st["diagnosis"]
    assert d["kind"] == "on_track"
    assert d["eta"]["terminate"]["at_tick"] == 3
    assert d["eta"]["complete"]["at_tick"] == 21
    assert st["time"] == 1                                # 调额不推进时钟

    st = client.post(f"/api/simulations/{sid}/run", json={}).get_json()
    assert st["status"] == "done"
    assert st["time"] == 21
    assert min(s["serving"] for s in st["steps"]) >= 3


def test_api_page_two_adopt_advice_resume(client):
    # 4/4、原配额 5、开局降到 3 -> 一步卡死，诊断建议 5（旧建议 4 无效）
    st = create(client, replicas=4, min_ready=4, quota=5, startup=2, shutdown=2)
    sid = st["id"]
    client.post(f"/api/simulations/{sid}/quota", json={"quota": 3})
    st = client.post(f"/api/simulations/{sid}/steps").get_json()
    assert st["status"] == "stuck"
    assert st["diagnosis"]["advice"]["quota"] == 5

    # 页面若照旧建议提交 4，仍卡
    st = client.post(f"/api/simulations/{sid}/quota", json={"quota": 4}).get_json()
    assert st["status"] == "stuck"
    st = client.post(f"/api/simulations/{sid}/run", json={}).get_json()
    assert st["status"] == "stuck"

    # 采用诊断建议 5，自动续跑完成
    st = client.post(f"/api/simulations/{sid}/quota", json={"quota": 5}).get_json()
    assert st["status"] == "running"
    st = client.post(f"/api/simulations/{sid}/run", json={}).get_json()
    assert st["status"] == "done"
    assert st["serving"] == 4
    assert all(s["serving"] >= 4 for s in st["steps"])


def test_api_cap_diagnosis(client):
    st = create(client, replicas=4, min_ready=3, quota=5, startup=2,
                shutdown=2, max_ticks=3)
    sid = st["id"]
    st = client.post(f"/api/simulations/{sid}/run", json={}).get_json()
    assert st["status"] == "stuck"
    assert st["diagnosis"]["kind"] == "cap"
    assert st["diagnosis"]["cap"]["exhausted"] is True
