"""Kubernetes 无状态服务滚动发布的配额演练引擎（虚拟时钟）。

规则：
- 每次 step() 推进一个虚拟时钟拍（tick）。
- Pod 从创建到真正退出（退出耗时走完）期间始终占用配额；
  退出中的 Pod 不再接流量，启动中的 Pod 也不接流量，
  只有「已就绪且未开始退出」的 Pod 接流量（计入就绪数）。
- 配额已满时不能新建；途中调低配额不会驱逐现有 Pod，
  等占用回落到新配额以下后才允许新建。
- 旧版本 Pod 退出后，接流量的副本数不得低于就绪下限 min_ready。
- 每拍最多新建一个 Pod、最多让一个旧 Pod 开始退出。
- 既不能新建、又不能让旧 Pod 退出，且没有在途（启动中/退出中）Pod 时，
  判定为走不下去（stuck），给出原因；扩额后可续跑。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


# ---- 模拟状态 ----
RUNNING = "running"   # 还能推进
STUCK = "stuck"       # 走不下去，需要人工干预（典型：扩配额）
DONE = "done"         # 新版全部就绪、旧版全部退出


@dataclass
class Pod:
    pod_id: str
    generation: str          # "old" / "new"
    start_tick: int          # 创建时刻
    terminate_tick: Optional[int] = None  # 开始退出的时刻，None 表示尚未退出

    def is_gone(self, now: int, shutdown: int) -> bool:
        """Pod 是否已彻底消失（退出耗时走完，释放配额）。"""
        if self.terminate_tick is None:
            return False
        return now - self.terminate_tick >= shutdown

    def is_terminating(self, now: int, shutdown: int) -> bool:
        return self.terminate_tick is not None and not self.is_gone(now, shutdown)

    def is_ready(self, now: int, startup: int, shutdown: int) -> bool:
        """就绪且未开始退出才叫就绪（才能接流量）。"""
        if self.is_terminating(now, shutdown):
            return False
        return now - self.start_tick >= startup

    def remaining_shutdown(self, now: int, shutdown: int) -> int:
        if self.terminate_tick is None:
            return 0
        return max(0, shutdown - (now - self.terminate_tick))

    def remaining_startup(self, now: int, startup: int) -> int:
        return max(0, startup - (now - self.start_tick))

    def to_dict(self, now: int, startup: int, shutdown: int) -> dict:
        if self.is_gone(now, shutdown):
            phase = "gone"
        elif self.is_terminating(now, shutdown):
            phase = "terminating"
        elif self.is_ready(now, startup, shutdown):
            phase = "ready"
        else:
            phase = "starting"
        return {
            "pod_id": self.pod_id,
            "generation": self.generation,
            "phase": phase,
            "serving": phase == "ready",
        }


class ConfigError(ValueError):
    """演练参数校验失败。"""


class Simulation:
    """一次配额演练的完整状态机。"""

    DEFAULT_MAX_TICKS = 500

    def __init__(
        self,
        replicas: int,
        min_ready: int,
        quota: int,
        startup: int,
        shutdown: int,
        max_ticks: Optional[int] = None,
    ):
        self._validate(replicas, min_ready, quota, startup, shutdown, max_ticks)
        self.replicas = int(replicas)
        self.min_ready = int(min_ready)
        self.quota = int(quota)
        self.startup = int(startup)
        self.shutdown = int(shutdown)
        self.max_ticks = int(max_ticks or self.DEFAULT_MAX_TICKS)

        self.time = 0
        self.pods: list[Pod] = []
        self.status: str = RUNNING
        self.reason: Optional[str] = None

        self._new_seq = 0          # 已创建的新版副本序号
        self._old_seq = self.replicas
        self.waiting_since: Optional[int] = None  # 连续等待起始时刻
        self.total_wait_ticks = 0  # 累计等待拍数（在途 Pod 导致的等待）
        self.blocked_since: Optional[int] = None  # 首次走不下去的时刻
        self.blocked_ticks = 0     # 卡住持续拍数
        self.steps: list[dict] = []

        # t=0：旧版本全部就绪并占用配额（start_tick 往前推 startup 拍）
        for i in range(1, self.replicas + 1):
            self.pods.append(
                Pod(f"old-{i}", "old", start_tick=-self.startup)
            )
        self._record_snapshot(
            [f"初始化：{self.replicas} 个旧版本副本全部就绪并接流量，"
             f"占用 {self.replicas}/{self.quota}"]
        )

    # ---------- 参数校验 ----------
    @staticmethod
    def _validate(replicas, min_ready, quota, startup, shutdown, max_ticks):
        ints = {
            "副本数": replicas,
            "就绪下限": min_ready,
            "Pod 配额": quota,
            "启动耗时": startup,
            "退出耗时": shutdown,
        }
        for name, val in ints.items():
            if not isinstance(val, int) or isinstance(val, bool):
                raise ConfigError(f"{name}必须是整数")
            if val < 1:
                raise ConfigError(f"{name}必须 ≥ 1")
        if min_ready > replicas:
            raise ConfigError("就绪下限不能大于副本数")
        if max_ticks is not None and (not isinstance(max_ticks, int) or max_ticks < 1):
            raise ConfigError("最大步数必须是 ≥ 1 的整数")

    # ---------- 派生指标 ----------
    def _alive_pods(self) -> list[Pod]:
        return [p for p in self.pods if not p.is_gone(self.time, self.shutdown)]

    def occupancy(self) -> int:
        """当前配额占用：创建后到彻底退出前都算。"""
        return len(self._alive_pods())

    def serving_count(self) -> int:
        """就绪且未开始退出、正在接流量的副本数。"""
        return sum(
            1 for p in self._alive_pods()
            if p.is_ready(self.time, self.startup, self.shutdown)
        )

    def starting_count(self) -> int:
        return sum(
            1 for p in self._alive_pods()
            if not p.is_terminating(self.time, self.shutdown)
            and not p.is_ready(self.time, self.startup, self.shutdown)
        )

    def terminating_count(self) -> int:
        return sum(1 for p in self._alive_pods() if p.is_terminating(self.time, self.shutdown))

    def _old_serving_pods(self) -> list[Pod]:
        return [
            p for p in self._alive_pods()
            if p.generation == "old"
            and p.terminate_tick is None
            and p.is_ready(self.time, self.startup, self.shutdown)
        ]

    def _new_remaining(self) -> int:
        return self.replicas - self._new_seq

    # ---------- 对外操作 ----------
    def step(self) -> dict:
        """推进一个虚拟时钟拍，返回该拍的快照。"""
        if self.status == DONE:
            return self.steps[-1]

        self.time += 1
        events: list[str] = []

        # 1. 清理退出耗时走完的 Pod，释放配额
        for p in list(self.pods):
            if p.is_gone(self.time, self.shutdown):
                events.append(
                    f"{p.pod_id} 已彻底退出，释放 1 个名额"
                )
        self.pods = [p for p in self.pods if not p.is_gone(self.time, self.shutdown)]

        progressed = False
        if self.status == STUCK:
            # 卡住期间时钟照走（在途 Pod 仍会走完），但不做调度决策
            self.blocked_ticks += 1
        else:
            progressed = self._reconcile(events)

        # 2. 判定完成 / 等待 / 卡死
        self._classify(events, progressed)

        # 3. 就绪状态变化提示
        self._note_ready_transitions(events)

        self._record_snapshot(events)
        if self.time >= self.max_ticks and self.status == RUNNING:
            self.status = STUCK
            self.reason = f"已达到最大模拟步数 {self.max_ticks}，仍未完成发布"
            self.steps[-1]["status"] = self.status
            self.steps[-1]["reason"] = self.reason
        return self.steps[-1]

    def run(self, max_steps: Optional[int] = None) -> dict:
        """自动推进，直到完成、卡住或达到步数上限。"""
        limit = min(max_steps or self.max_ticks, self.max_ticks)
        walked = 0
        while self.status == RUNNING and walked < limit:
            self.step()
            walked += 1
        return self.state()

    def set_quota(self, new_quota: int) -> dict:
        """途中调整 Pod 配额（不推进时钟）。"""
        if not isinstance(new_quota, int) or isinstance(new_quota, bool) or new_quota < 1:
            raise ConfigError("Pod 配额必须是 ≥ 1 的整数")
        old_quota = self.quota
        self.quota = new_quota
        occ = self.occupancy()

        events = []
        if new_quota < old_quota:
            events.append(
                f"配额调低 {old_quota} → {new_quota}：保留全部现有 Pod（占用 {occ}），"
                f"占用回落到 {new_quota} 以下之前不能新建"
            )
        elif new_quota > old_quota:
            events.append(f"配额调高 {old_quota} → {new_quota}（当前占用 {occ}）")
        else:
            events.append(f"配额维持 {new_quota} 不变（当前占用 {occ}）")

        # 扩额后若已有空名额，解除卡死，接着换
        if self.status == STUCK and occ < self.quota:
            self.status = RUNNING
            self.reason = None
            self.blocked_since = None
            self.blocked_ticks = 0
            events.append("已有空名额，解除阻塞，演练继续")
        elif self.status == STUCK:
            events.append("配额仍不大于当前占用，暂时无法解除阻塞")
        self._record_snapshot(events)
        return self.state()

    # ---------- 核心调度 ----------
    def _reconcile(self, events: list[str]) -> bool:
        """一个时钟拍内的滚动发布协调，返回本拍是否有实质进展。

        退出策略（等价于 K8s maxUnavailable=0 / maxSurge=quota-replicas）：
        只有当存在「已就绪、且没有对应旧副本正在退出」的新副本时，
        才让一个旧副本开始退出——保证任何时刻接流量数都不低于就绪下限。
        """
        progressed = False
        occ = self.occupancy()

        # (a) 还有新版要建、且占用低于配额 -> 新建一个新版副本
        if self._new_remaining() > 0 and occ < self.quota:
            self._new_seq += 1
            pod = Pod(f"new-{self._new_seq}", "new", start_tick=self.time)
            self.pods.append(pod)
            events.append(
                f"新建 {pod.pod_id}（启动耗时 {self.startup} 拍，"
                f"期间占用名额但不接流量），占用 {self.occupancy()}/{self.quota}"
            )
            progressed = True
            occ = self.occupancy()

        # (b) 有就绪新副本兜底、且退出后仍守得住就绪下限 -> 让一个旧副本开始退出
        alive = self._alive_pods()
        ready_new = sum(
            1 for p in alive
            if p.generation == "new"
            and p.is_ready(self.time, self.startup, self.shutdown)
        )
        terminating_old = sum(
            1 for p in alive
            if p.generation == "old" and p.is_terminating(self.time, self.shutdown)
        )
        old_serving = self._old_serving_pods()
        serving = self.serving_count()
        # 滚动更新不变量（maxUnavailable=0，且每个退出者都对应一个待建名额）：
        # 1. terminating_old < ready_new  —— 每个退出者都有就绪新副本兜底，serving 不破下限
        # 2. 只要还有新版要建，就要求 terminating_old < new_remaining —— 每个在途退出
        #    都预留一个待建新副本的名额，顶格时只退一个就停，等释放后同拍先建新副本，
        #    杜绝缓冲退光导致的冻结；新版全部建完后此约束自动失效，旧副本可继续退出
        slot_reserved = (
            self._new_remaining() == 0
            or terminating_old < self._new_remaining()
        )
        may_terminate = terminating_old < ready_new and slot_reserved
        if (
            old_serving
            and may_terminate
            and serving - 1 >= self.min_ready
        ):
            victim = old_serving[0]
            victim.terminate_tick = self.time
            events.append(
                f"{victim.pod_id} 开始退出（退出耗时 {self.shutdown} 拍，"
                f"期间仍占名额但不再接流量），接流量副本 {serving} → {serving - 1}"
            )
            progressed = True
        return progressed

    def _classify(self, events: list[str], progressed: bool) -> None:
        """完成判定，以及等待 / 走不下去的原因归类。"""
        alive = self._alive_pods()
        all_new = all(p.generation == "new" for p in alive)
        all_serving = all(
            p.is_ready(self.time, self.startup, self.shutdown) for p in alive
        )
        if self._new_remaining() == 0 and alive and all_new and all_serving:
            self.status = DONE
            self.reason = None
            self.waiting_since = None
            self.blocked_since = None
            events.append(
                f"发布完成：{self.replicas} 个新版本副本全部就绪接流量，"
                f"旧版本已全部退出，占用 {self.occupancy()}/{self.quota}"
            )
            return

        if progressed:
            self.waiting_since = None
            return

        # 本拍没有实质进展：分析是「等一等」还是「走不下去」
        alive = self._alive_pods()
        ready_new = sum(
            1 for p in alive
            if p.generation == "new"
            and p.is_ready(self.time, self.startup, self.shutdown)
        )
        terminating_old = sum(
            1 for p in alive
            if p.generation == "old" and p.is_terminating(self.time, self.shutdown)
        )
        can_create = self._new_remaining() > 0 and self.occupancy() < self.quota
        slot_reserved = (
            self._new_remaining() == 0
            or terminating_old < self._new_remaining()
        )
        can_terminate = (
            bool(self._old_serving_pods())
            and terminating_old < ready_new
            and slot_reserved
            and self.serving_count() - 1 >= self.min_ready
        )
        if can_create or can_terminate:
            return  # 理论上不会落到这里，防御性保留

        in_flight_terminating = [
            p for p in alive if p.is_terminating(self.time, self.shutdown)
        ]
        in_flight_starting = [
            p for p in alive
            if not p.is_terminating(self.time, self.shutdown)
            and not p.is_ready(self.time, self.startup, self.shutdown)
        ]

        if in_flight_terminating or in_flight_starting:
            # 暂时等待，时钟会解决问题
            if self.waiting_since is None:
                self.waiting_since = self.time
            self.total_wait_ticks += 1
            wait_len = self.time - self.waiting_since + 1
            if self.occupancy() >= self.quota and in_flight_terminating:
                soon = min(p.remaining_shutdown(self.time, self.shutdown)
                           for p in in_flight_terminating)
                events.append(
                    f"等待：配额 {self.occupancy()}/{self.quota} 已满，"
                    f"等待退出中的 Pod 释放名额（约还需 {soon} 拍，已等待 {wait_len} 拍）"
                )
            elif in_flight_starting:
                soon = min(p.remaining_startup(self.time, self.startup)
                           for p in in_flight_starting)
                events.append(
                    f"等待：新副本启动/就绪中（约还需 {soon} 拍，已等待 {wait_len} 拍），"
                    f"就绪下限 {self.min_ready} 期间由现有副本兜底"
                )
            else:
                events.append(f"等待在途 Pod 完成状态变化（已等待 {wait_len} 拍）")
            return

        # 没有任何在途 Pod，又建不了也退不了 -> 走不下去
        if self.blocked_since is None:
            self.blocked_since = self.time
        self.blocked_ticks += 1
        self.status = STUCK
        self.waiting_since = None
        reasons = []
        if self._new_remaining() > 0 and self.occupancy() >= self.quota:
            reasons.append(
                f"配额已满（占用 {self.occupancy()}/{self.quota}），新副本无法创建"
            )
        if self._old_serving_pods() and self.serving_count() <= self.min_ready:
            reasons.append(
                f"接流量副本仅 {self.serving_count()} 个，已到就绪下限 {self.min_ready}，"
                f"旧副本不能再退出"
            )
        if not reasons:
            reasons.append("没有可执行的调度动作，且无在途 Pod")
        need = self.quota + 1
        self.reason = (
            "；".join(reasons)
            + f"。处理建议：把 Pod 配额提高到至少 {need}（当前 {self.quota}），"
              f"腾出 1 个名额后即可继续换版"
        )
        events.append("走不下去：" + self.reason)

    def _note_ready_transitions(self, events: list[str]) -> None:
        """记录本拍刚就绪的新版 Pod（基于 start_tick 精确判断）。"""
        for p in self._alive_pods():
            if (
                p.generation == "new"
                and p.terminate_tick is None
                and p.start_tick >= 0
                and self.time - p.start_tick == self.startup
            ):
                events.append(f"{p.pod_id} 启动完成，开始接流量")

    # ---------- 快照 / 序列化 ----------
    def _record_snapshot(self, events: list[str]) -> None:
        wait_consecutive = (
            self.time - self.waiting_since + 1
            if self.waiting_since is not None
            else 0
        )
        self.steps.append({
            "tick": self.time,
            "quota": self.quota,
            "occupancy": self.occupancy(),
            "serving": self.serving_count(),
            "starting": self.starting_count(),
            "terminating": self.terminating_count(),
            "new_ready": sum(
                1 for p in self._alive_pods()
                if p.generation == "new"
                and p.is_ready(self.time, self.startup, self.shutdown)
            ),
            "old_remaining": sum(1 for p in self._alive_pods() if p.generation == "old"),
            "new_created": self._new_seq,
            "new_remaining": self._new_remaining(),
            "wait_consecutive": wait_consecutive,
            "total_wait": self.total_wait_ticks,
            "blocked_ticks": self.blocked_ticks,
            "status": self.status,
            "reason": self.reason,
            "events": list(events),
            "pods": [
                p.to_dict(self.time, self.startup, self.shutdown)
                for p in self._alive_pods()
            ],
        })

    def state(self) -> dict:
        return {
            "id": getattr(self, "sim_id", None),
            "config": {
                "replicas": self.replicas,
                "min_ready": self.min_ready,
                "quota": self.quota,
                "startup": self.startup,
                "shutdown": self.shutdown,
                "max_ticks": self.max_ticks,
            },
            "time": self.time,
            "status": self.status,
            "reason": self.reason,
            "quota": self.quota,
            "occupancy": self.occupancy(),
            "serving": self.serving_count(),
            "starting": self.starting_count(),
            "terminating": self.terminating_count(),
            "waiting_since": self.waiting_since,
            "total_wait_ticks": self.total_wait_ticks,
            "blocked_since": self.blocked_since,
            "blocked_ticks": self.blocked_ticks,
            "new_remaining": self._new_remaining(),
            "steps": self.steps,
        }
