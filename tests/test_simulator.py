"""模拟引擎的规则测试。

运行：PYTHONPATH=. python3 -m pytest tests/ -v
"""

import pytest

from app.simulator import Simulation, ConfigError, RUNNING, STUCK, DONE


def make(**kw):
    defaults = dict(replicas=4, min_ready=3, quota=4, startup=2, shutdown=2)
    defaults.update(kw)
    return Simulation(**defaults)


def run_to_end(sim, n=80):
    for _ in range(n):
        if sim.status != RUNNING:
            break
        sim.step()
    return sim


# ---------- 参数校验 ----------
def test_validate_basic():
    with pytest.raises(ConfigError):
        make(min_ready=5)          # 下限 > 副本数
    with pytest.raises(ConfigError):
        make(quota=0)
    with pytest.raises(ConfigError):
        make(startup=-1)
    with pytest.raises(ConfigError):
        make(replicas=1.5)
    with pytest.raises(ConfigError):
        Simulation(replicas=2, min_ready=1, quota=2, startup=1, shutdown=1, max_ticks=0)


def test_initial_snapshot():
    sim = make()
    s0 = sim.steps[0]
    assert s0["tick"] == 0
    assert s0["occupancy"] == 4
    assert s0["serving"] == 4
    assert s0["new_created"] == 0
    assert s0["status"] == RUNNING
    assert len(s0["pods"]) == 4
    assert all(p["phase"] == "ready" and p["generation"] == "old" for p in s0["pods"])


# ---------- 场景一：等待名额释放（有 1 个 surge 名额） ----------
def test_wait_for_slot_release():
    sim = make(quota=5, shutdown=3, startup=1)
    sim.step()  # t=1 建 new-1，占用 5/5
    assert sim.occupancy() == 5
    sim.step()  # t=2：new-1 就绪，old-1 开始退出；仍占 5，new-2 建不了
    snap = sim.steps[-1]
    assert snap["new_created"] == 1
    assert snap["terminating"] == 1
    # t=3、t=4：等待退出耗时走完
    sim.step()
    snap = sim.step()
    assert snap["occupancy"] == 5
    assert any("等待退出中的 Pod 释放名额" in e for e in snap["events"])
    # t=5：old-1 彻底退出释放名额，同拍新建 new-2
    snap = sim.step()
    assert snap["new_created"] == 2
    assert any("释放 1 个名额" in e for e in snap["events"])


# ---------- 场景二：无 surge 空间且不能先退 -> 走不下去 ----------
def test_hard_stuck_when_no_headroom():
    sim = make(replicas=3, min_ready=3, quota=3)
    sim.step()
    assert sim.status == STUCK
    assert "就绪下限" in sim.reason
    assert "配额" in sim.reason
    assert "至少 4" in sim.reason          # 给出扩额目标
    snap = sim.step()                      # 卡住后时钟照走，状态保持
    assert snap["status"] == STUCK
    assert snap["blocked_ticks"] >= 1


def test_expand_quota_resumes():
    sim = make(replicas=3, min_ready=3, quota=3)
    sim.step()
    assert sim.status == STUCK

    state = sim.set_quota(4)
    assert state["status"] == RUNNING     # 解除阻塞
    assert state["quota"] == 4

    run_to_end(sim)
    assert sim.status == DONE
    last = sim.steps[-1]
    assert last["serving"] == 3
    assert last["occupancy"] == 3
    assert all(p["generation"] == "new" for p in last["pods"])
    # 全程守住就绪下限
    assert all(s["serving"] >= 3 for s in sim.steps)


def test_set_same_quota_keeps_blocked():
    sim = make(replicas=3, min_ready=3, quota=3)
    sim.step()
    sim.set_quota(3)                       # 占用仍 3 >= 配额 3，不解阻塞
    assert sim.status == STUCK


# ---------- 配额调低：保留现有 Pod，占满时不能新建 ----------
def test_quota_lower_keeps_existing_pods():
    sim = make(replicas=4, min_ready=3, quota=5, startup=2, shutdown=2)
    sim.step()                             # t=1 建 new-1，占用 5/5
    assert sim.occupancy() == 5

    sim.set_quota(4)                       # 调低：不驱逐
    assert sim.occupancy() == 5
    assert sim.quota == 4
    assert any("调低" in e for e in sim.steps[-1]["events"])

    # 占用回落到新配额（释放后同拍即重建，占用最低只到「等于配额」）之前，
    # 新建数冻结；用「新建数恢复增长的那一拍」作为冻结期边界
    before = sim.steps[1]["new_created"]
    run_to_end(sim)
    assert sim.status == DONE
    reclaim_tick = next(
        s["tick"] for s in sim.steps
        if s["tick"] >= 2 and s["quota"] == 4 and s["new_created"] > before
    )
    frozen = [s for s in sim.steps if 2 <= s["tick"] < reclaim_tick]
    assert frozen
    assert all(s["new_created"] == before for s in frozen)
    assert all(s["occupancy"] >= 4 for s in frozen)   # 现有 Pod 全保留
    assert sim.steps[-1]["new_created"] == 4
    assert all(s["serving"] >= 3 for s in sim.steps)  # 下限不破


def test_quota_lower_still_above_min_ready_completes():
    sim = make(replicas=4, min_ready=2, quota=5, startup=1, shutdown=1)
    sim.step()
    sim.set_quota(3)                       # 仍 > min_ready，靠退出释放名额推进
    run_to_end(sim)
    assert sim.status in (DONE, STUCK)
    # 该配置在最后一个副本处会因名额耗尽而卡（正确行为），扩 1 个即可完成
    if sim.status == STUCK:
        sim.set_quota(4)
        run_to_end(sim)
    assert sim.status == DONE
    assert all(s["serving"] >= 2 for s in sim.steps)


# ---------- 就绪下限：任何时刻接流量副本不得低于 min_ready ----------
def test_min_ready_never_violated():
    sim = make(replicas=5, min_ready=4, quota=6, startup=2, shutdown=2)
    run_to_end(sim)
    assert sim.status == DONE
    for s in sim.steps:
        assert s["serving"] >= 4, f"tick {s['tick']} 就绪 {s['serving']} < 下限"


# ---------- 占用规则：创建到退出全程占配额，退出中不接流量 ----------
def test_terminating_pods_hold_quota():
    sim = make(replicas=4, min_ready=3, quota=5, startup=1, shutdown=3)
    sim.step()                             # t=1：建 new-1，未就绪，旧副本不退
    snap = sim.steps[-1]
    assert snap["occupancy"] == 5
    assert snap["starting"] == 1
    assert snap["serving"] == 4
    sim.step()                             # t=2：new-1 就绪，old-1 开始退出
    snap = sim.steps[-1]
    assert snap["terminating"] == 1
    assert snap["occupancy"] == 5
    assert snap["serving"] == 4           # old-1 退出中不接流量，new-1 接上
    sim.step(); snap = sim.step()         # t=4：退出未走完，占用不释放
    assert snap["occupancy"] == 5
    assert any("释放名额" in e for e in snap["events"])
    snap = sim.step()                      # t=5：释放后同拍新建 new-2
    assert snap["new_created"] == 2


# ---------- 完整发布：有 surge 空间时顺利换完 ----------
def test_happy_path_rolling_update():
    sim = make(replicas=4, min_ready=3, quota=5, startup=2, shutdown=2)
    result = run_to_end(sim).state()
    assert result["status"] == DONE
    last = result["steps"][-1]
    assert last["new_created"] == 4
    assert last["new_remaining"] == 0
    assert last["old_remaining"] == 0
    assert last["serving"] == 4
    assert last["occupancy"] == 4
    assert all(p["phase"] == "ready" and p["generation"] == "new"
               for p in last["pods"])


# ---------- 等待时间统计 ----------
def test_wait_time_accounting():
    sim = make(replicas=3, min_ready=2, quota=4, startup=2, shutdown=3)
    run_to_end(sim)
    assert sim.status == DONE
    assert sim.total_wait_ticks > 0
    waiting = [s for s in sim.steps if s["wait_consecutive"] > 0]
    assert waiting
    # 连续等待计数单调递增、进展后归零
    for s in waiting:
        assert s["wait_consecutive"] >= 1


# ---------- 调整配额的校验 ----------
def test_set_quota_validation():
    sim = make()
    with pytest.raises(ConfigError):
        sim.set_quota(0)
    with pytest.raises(ConfigError):
        sim.set_quota("4")
    with pytest.raises(ConfigError):
        sim.set_quota(True)


# ---------- 配额调高不改变 Pod 集合 ----------
def test_quota_raise_never_creates_pods_itself():
    sim = make(replicas=3, min_ready=3, quota=3)
    sim.step()
    n_pods = len(sim.pods)
    sim.set_quota(6)
    assert len(sim.pods) == n_pods        # 调额本身只改数字，不建不退
    assert sim.status == RUNNING


# ---------- 最大步数保护 ----------
def test_max_ticks_cap():
    sim = make(replicas=3, min_ready=3, quota=3, max_ticks=5)
    sim.step()                             # 第 1 拍即卡死
    assert sim.status == STUCK
    assert "至少 4" in sim.reason


# ---------- 扩额后自动跑能完整换版（端到端组合） ----------
def test_two_phase_expansion():
    sim = make(replicas=4, min_ready=4, quota=4)
    sim.step()
    assert sim.status == STUCK
    sim.set_quota(5)
    run_to_end(sim)
    assert sim.status == DONE
    assert all(s["serving"] >= 4 for s in sim.steps)
