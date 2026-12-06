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

发布诊断（diagnosis / build_diagnosis）：
- 不推进真实时钟、不向时间线写入任何预测事件，只对当前状态做一次
  影子投影（deepcopy 后用同一套 step() 规则跑到完成/卡住/投影上限）。
- 按当前配额、就绪下限与最大步数，报出下一次「新建 Pod / 旧 Pod 开始退出 /
  发布完成」还需几拍以及届时发生的具体事件。
- 若投影显示等完当前在途变化后仍卡在配额，用同一投影逐档验证
  「到那时能续跑并完成」的最低配额（通常即 max(配额, 占用) + 1，
  调低配额导致占用高于配额时旧的 quota+1 建议会失效）。
- 若步数上限会先于目标事件到达，明确给出上限提示。
"""

from __future__ import annotations

import copy
import re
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
                occ = self.occupancy()
                if occ > self.quota:
                    quota_note = (
                        f"占用 {occ} 仍高于调低后的配额 {self.quota}"
                        "（调低不驱逐在途 Pod，回落中）"
                    )
                else:
                    quota_note = f"配额 {occ}/{self.quota} 已满"
                events.append(
                    f"等待：{quota_note}，等待退出中的 Pod 释放名额"
                    f"（最近一个约还需 {soon} 拍彻底退出，已等待 {wait_len} 拍）"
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
        occ_now = self.occupancy()
        if self._new_remaining() > 0 and occ_now >= self.quota:
            if occ_now > self.quota:
                reasons.append(
                    f"配额已调低到 {self.quota}，但当前占用 {occ_now} 仍高于配额"
                    "（现有 Pod 不驱逐），新副本无法创建"
                )
            else:
                reasons.append(
                    f"配额已满（占用 {occ_now}/{self.quota}），新副本无法创建"
                )
        if self._old_serving_pods() and self.serving_count() <= self.min_ready:
            reasons.append(
                f"接流量副本仅 {self.serving_count()} 个，已到就绪下限 {self.min_ready}，"
                f"旧副本不能再退出"
            )
        if not reasons:
            reasons.append("没有可执行的调度动作，且无在途 Pod")
        # 关键修正：建议配额必须严格大于「当前实际占用」才能立刻腾出名额。
        # 途中降配额后占用可能高于配额（如 Q=3、占用 4），旧的 quota+1=4
        # 恰好等于占用，扩了也没有空名额、仍然跑不动。
        need = max(self.quota, occ_now) + 1
        if need > self.quota + 1:
            advice = (
                f"处理建议：把 Pod 配额提高到至少 {need}"
                f"（当前配额 {self.quota}、当前占用 {occ_now}；"
                f"仅按旧配额 +1 到 {self.quota + 1} 仍不大于占用，无法新建），"
                f"腾出至少 1 个名额后即可继续换版"
            )
        else:
            advice = (
                f"处理建议：把 Pod 配额提高到至少 {need}（当前 {self.quota}），"
                f"腾出 1 个名额后即可继续换版"
            )
        self.reason = "；".join(reasons) + "。" + advice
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

    # ---------- 发布诊断（纯投影，不改状态、不写时间线） ----------
    def diagnosis(self) -> dict:
        """返回当前时刻的发布诊断（ETA / 卡点最低配额 / 步数上限）。"""
        return build_diagnosis(self)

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
            "diagnosis": build_diagnosis(self),
            "steps": self.steps,
        }


# ============================ 发布诊断（影子投影） ============================
#
# 诊断只做「如果不再人工干预、时钟继续走」的纯预测：深拷贝当前演练，
# 在副本上用同一套 step() 规则推进，从投影产生的新快照里提取里程碑。
# 真实 Simulation 的 steps / pods 完全不受影响，因此时间线只会记录实际发生的事。

FORECAST_MAX_STEPS = 20000          # 投影安全上限，正常配置远早于此到达终态
ADVICE_EXTRA_TICKS = 100000         # 验证建议配额时给的机械步数余量（不受用户 max_ticks 约束）

_RE_CREATE = re.compile(r"^新建 (new-\d+)")
_RE_TERMINATE = re.compile(r"^(old-\d+) 开始退出")
_RE_RELEASE = re.compile(r"^(old-\d+) 已彻底退出")
_RE_READY = re.compile(r"^(new-\d+) 启动完成")

MILESTONE_LABELS = {
    "create": "新建 Pod",
    "terminate": "旧 Pod 开始退出",
    "release": "旧 Pod 彻底退出、释放名额",
    "ready": "新 Pod 就绪接流量",
    "complete": "发布完成",
}


def _eta_entry(kind: str, in_ticks: int, at_tick: int, text: str,
               pod_id: Optional[str] = None, cap_limit: Optional[int] = None) -> dict:
    return {
        "kind": kind,
        "label": MILESTONE_LABELS.get(kind, kind),
        "available": True,
        "in_ticks": int(in_ticks),
        "at_tick": int(at_tick),
        "pod_id": pod_id,
        "text": text,
        "within_cap": cap_limit is None or at_tick <= cap_limit,
    }


def _eta_unavailable(kind: str, reason: str) -> dict:
    return {
        "kind": kind,
        "label": MILESTONE_LABELS.get(kind, kind),
        "available": False,
        "in_ticks": None,
        "at_tick": None,
        "pod_id": None,
        "text": None,
        "reason": reason,
        "within_cap": None,
    }


def _in_flight_summary(sim: "Simulation") -> dict:
    """当前真实在途 Pod 及其剩余拍数（诊断面板的倒计时依据）。"""
    starting = []
    terminating = []
    for p in sim._alive_pods():
        if p.is_terminating(sim.time, sim.shutdown):
            terminating.append({
                "pod_id": p.pod_id,
                "remaining_ticks": p.remaining_shutdown(sim.time, sim.shutdown),
            })
        elif not p.is_ready(sim.time, sim.startup, sim.shutdown):
            starting.append({
                "pod_id": p.pod_id,
                "remaining_ticks": p.remaining_startup(sim.time, sim.startup),
            })
    return {"starting": starting, "terminating": terminating}


def _project(sim: "Simulation") -> tuple["Simulation", list[dict]]:
    """深拷贝并按同一套规则向前投影（放开步数上限，做机械预测）。

    返回 (影子演练, 投影期间新增的快照列表)。
    """
    shadow = copy.deepcopy(sim)
    shadow.max_ticks = sim.time + FORECAST_MAX_STEPS
    hist_len = len(shadow.steps)
    walked = 0
    while shadow.status == RUNNING and walked < FORECAST_MAX_STEPS:
        shadow.step()
        walked += 1
    return shadow, shadow.steps[hist_len:]


def _extract_milestones(projected: list[dict], now: int, cap_limit: int) -> list[dict]:
    milestones: list[dict] = []
    for snap in projected:
        at_tick = snap["tick"]
        in_ticks = at_tick - now
        for event in snap.get("events", []):
            kind = pod_id = None
            if m := _RE_CREATE.match(event):
                kind, pod_id = "create", m.group(1)
            elif m := _RE_TERMINATE.match(event):
                kind, pod_id = "terminate", m.group(1)
            elif m := _RE_RELEASE.match(event):
                kind, pod_id = "release", m.group(1)
            elif m := _RE_READY.match(event):
                kind, pod_id = "ready", m.group(1)
            if kind is not None:
                milestones.append(_eta_entry(
                    kind, in_ticks, at_tick, event, pod_id, cap_limit))
        if snap.get("status") == DONE:
            done_text = next(
                (e for e in snap.get("events", []) if e.startswith("发布完成")),
                f"发布完成：{snap.get('new_created')} 个新版本全部就绪",
            )
            milestones.append(_eta_entry(
                "complete", in_ticks, at_tick, done_text, cap_limit=cap_limit))
    return milestones


def _verify_quota_from_blocked(blocked: "Simulation") -> dict:
    """从投影得到的卡点状态出发，逐档验证能续跑并完成的最低配额。

    搜索从 max(当前配额, 当前占用)+1 开始——这是「立刻有空名额新建」的
    理论下限；实测（以及穷举配置网格）表明它同时也是能跑完全程的最低值，
    这里仍用影子演练实际验证，失败再向上逐档搜索。
    """
    occ = blocked.occupancy()
    q_now = blocked.quota
    serving = blocked.serving_count()
    q_floor = max(q_now, occ) + 1
    upper = max(q_floor, 2 * blocked.replicas + 2)

    def try_quota(q: int) -> Optional[dict]:
        probe = copy.deepcopy(blocked)
        probe.max_ticks = max(probe.max_ticks, probe.time + ADVICE_EXTRA_TICKS)
        probe.set_quota(q)
        if probe.status != RUNNING:
            return None
        probe.run()
        if probe.status == DONE:
            return {
                "quota": q,
                "current_quota": q_now,
                "occupancy_at_block": occ,
                "serving_at_block": serving,
                "min_ready": blocked.min_ready,
                "blocked_tick": blocked.time,
                "verified": True,
                "completes_at_tick": probe.time,
                "ticks_after_block": probe.time - blocked.time,
            }
        return None

    for q in range(q_floor, upper + 1):
        result = try_quota(q)
        if result is not None:
            result["search_upper"] = upper
            return result
    return {
        "quota": q_floor,
        "current_quota": q_now,
        "occupancy_at_block": occ,
        "serving_at_block": serving,
        "min_ready": blocked.min_ready,
        "blocked_tick": blocked.time,
        "verified": False,
        "completes_at_tick": None,
        "ticks_after_block": None,
        "search_upper": upper,
    }


def _verify_quota_from_current(sim: "Simulation", quota: int) -> bool:
    """验证「现在就把配额调到 advice.quota」能否直接跑完全程。"""
    probe = copy.deepcopy(sim)
    probe.max_ticks = max(probe.max_ticks, probe.time + ADVICE_EXTRA_TICKS)
    probe.set_quota(quota)
    if probe.status != RUNNING:
        return False
    probe.run()
    return probe.status == DONE


def _unavailable_for(kind: str, sim: "Simulation", shadow: "Simulation") -> dict:
    if kind == "create":
        if sim._new_remaining() == 0:
            return _eta_unavailable("create", "新版本副本已全部创建，没有待建的新 Pod")
        if shadow.status == STUCK and not (shadow.reason or "").startswith("已达到最大模拟步数"):
            return _eta_unavailable(
                "create",
                f"按当前配额投影，第 {shadow.time} 拍将卡在配额（占用 {shadow.occupancy()}/"
                f"{shadow.quota}），此前不会出现空名额新建",
            )
        return _eta_unavailable("create", "投影范围内没有新建事件（可能已到步数上限）")
    if kind == "terminate":
        if not sim._old_serving_pods():
            return _eta_unavailable(
                "terminate",
                "已没有「就绪且未开始退出」的旧副本：旧 Pod 或在退出中，或已全部退出",
            )
        if shadow.status == STUCK:
            return _eta_unavailable(
                "terminate",
                f"按当前配额与就绪下限投影，第 {shadow.time} 拍起旧副本不能再退出"
                f"（接流量数贴住下限 {sim.min_ready}）",
            )
        return _eta_unavailable("terminate", "投影范围内没有旧 Pod 开始退出的事件")
    if kind == "release":
        if not sim._alive_pods() or not any(
            p.is_terminating(sim.time, sim.shutdown) for p in sim._alive_pods()
        ):
            return _eta_unavailable("release", "当前没有退出中的 Pod，暂无名额释放事件")
        return _eta_unavailable("release", "投影范围内没有 Pod 彻底退出的事件")
    if kind == "ready":
        if sim.starting_count() == 0:
            return _eta_unavailable("ready", "当前没有启动中的新副本")
        return _eta_unavailable("ready", "投影范围内没有新 Pod 就绪事件")
    if kind == "complete":
        if shadow.status == STUCK:
            if (shadow.reason or "").startswith("已达到最大模拟步数"):
                return _eta_unavailable("complete", f"步数上限 {sim.max_ticks} 先到，发布未完成")
            return _eta_unavailable(
                "complete",
                f"投影显示第 {shadow.time} 拍卡在：{shadow.reason or '无法继续'}",
            )
        return _eta_unavailable("complete", "投影安全范围内未到达完成态")
    return _eta_unavailable(kind, "暂不可预测")


def _headline_for_running(diag: dict, sim: "Simulation", shadow: "Simulation",
                          milestones: list[dict], advice: Optional[dict]) -> str:
    now = diag["as_of_tick"]
    cap_limit = diag["cap"]["max_ticks"]
    nearest = milestones[0] if milestones else None

    if shadow.status == DONE:
        t_done = shadow.time
        base = f"发布按规则推进中：预计第 {t_done} 拍完成全部换版（还需 {t_done - now} 拍）。"
        if nearest is not None:
            base += (
                f" 下一个里程碑在第 {nearest['at_tick']} 拍（还需 {nearest['in_ticks']} 拍）："
                f"{nearest['text']}"
            )
        if t_done > cap_limit:
            diag["kind"] = "cap_forecast"
            diag["cap_notice"] = (
                f"注意：机械预测第 {t_done} 拍才完成，但演练步数上限为 {cap_limit}，"
                f"自动推进将在第 {cap_limit} 拍先停在上限；如需看完发布请调大最大步数后重开。"
            )
            return base + " " + diag["cap_notice"]
        diag["kind"] = "on_track"
        return base

    if shadow.status == STUCK and not (shadow.reason or "").startswith("已达到最大模拟步数"):
        tb = shadow.time
        q = advice["quota"] if advice else max(shadow.quota, shadow.occupancy()) + 1
        head = (
            f"按当前配额 {shadow.quota} 继续投影：发布可推进到第 {tb} 拍"
            f"（还需 {tb - now} 拍），但等完当前在途变化后仍会卡在配额——"
            f"届时占用 {shadow.occupancy()}/{shadow.quota}，"
            f"接流量 {shadow.serving_count()} 个、就绪下限 {shadow.min_ready}。"
        )
        if advice and advice.get("verified"):
            head += (
                f" 到那时把配额调到最低 {q}（比当前多 {q - shadow.quota}）即可续跑，"
                f"影子演练验证再用约 {advice['ticks_after_block']} 拍完成。"
            )
        else:
            head += f" 建议届时把配额调到至少 {q}。"
        if tb > cap_limit:
            diag["kind"] = "cap_forecast_block"
            diag["cap_notice"] = (
                f"卡点预测在第 {tb} 拍，但步数上限 {cap_limit} 更早；"
                f"自动推进将先在第 {cap_limit} 拍到达上限。"
            )
            head += " " + diag["cap_notice"]
        else:
            diag["kind"] = "will_block"
        if nearest is not None:
            head += (
                f" 在此之前的下一个里程碑：第 {nearest['at_tick']} 拍"
                f"（还需 {nearest['in_ticks']} 拍）{nearest['label']}。"
            )
        return head

    diag["kind"] = "running"
    if nearest is not None:
        return (
            f"演练推进中：下一个里程碑在第 {nearest['at_tick']} 拍"
            f"（还需 {nearest['in_ticks']} 拍）：{nearest['text']}"
        )
    return "演练推进中，暂无更多可预测的里程碑。"


def build_diagnosis(sim: "Simulation") -> dict:
    """构建发布诊断字典（供 API 与前端直接渲染）。"""
    now = sim.time
    cap_limit = sim.max_ticks
    diag: dict = {
        "as_of_tick": now,
        "status": sim.status,
        "kind": "running",
        "headline": "",
        "next_event": None,
        "eta": {k: _eta_unavailable(k, "暂无投影") for k in
                ("create", "terminate", "release", "ready", "complete")},
        "milestones": [],
        "in_flight": _in_flight_summary(sim),
        "cap": {
            "max_ticks": cap_limit,
            "current_tick": now,
            "remaining_ticks": max(0, cap_limit - now),
            "exhausted": now >= cap_limit,
            "forecast_within_cap": None,
        },
        "advice": None,
        "cap_notice": None,
    }

    # 1) 已完成
    if sim.status == DONE:
        diag["kind"] = "done"
        diag["cap"]["forecast_within_cap"] = True
        diag["eta"]["complete"] = _eta_entry(
            "complete", 0, now,
            f"发布完成：{sim.replicas} 个新版本副本全部就绪接流量，旧版本已全部退出",
            cap_limit=cap_limit)
        diag["headline"] = (
            f"发布已完成：{sim.replicas} 个新版本全部就绪接流量，"
            f"旧版本已全部退出（第 {now} 拍，末拍占用 {sim.occupancy()}/{sim.quota}）。"
        )
        return diag

    # 2) 已到步数上限的卡死（终态，优先提示上限）
    if sim.status == STUCK and (sim.reason or "").startswith("已达到最大模拟步数"):
        diag["kind"] = "cap"
        diag["cap"]["exhausted"] = True
        diag["cap"]["remaining_ticks"] = 0
        diag["cap"]["forecast_within_cap"] = False
        notice = (
            f"已耗尽演练步数上限：max_ticks={cap_limit}，当前第 {now} 拍，发布仍未完成。"
            "自动推进已停在上限；调整配额不会放宽拍数上限，"
            "请在「1. 演练参数」调大最大步数后重新开始演练。"
        )
        diag["cap_notice"] = notice
        diag["headline"] = notice
        for kind, label_hint in (
            ("create", "下一次新建 Pod"),
            ("terminate", "下一次旧 Pod 开始退出"),
            ("complete", "发布完成"),
        ):
            diag["eta"][kind] = _eta_unavailable(
                kind, f"步数上限 {cap_limit} 已到，{label_hint}的预测需要调大最大步数后重开演练")
        return diag

    # 3) 当前已硬卡死（无在途、无动作）：建议配额就是「此刻」可续跑的最低值
    if sim.status == STUCK:
        advice = _verify_quota_from_blocked(sim)
        advice["applies_now_verified"] = True
        diag["advice"] = advice
        diag["kind"] = "blocked"
        diag["cap"]["forecast_within_cap"] = now <= cap_limit
        diag["eta"]["create"] = _eta_unavailable(
            "create",
            f"当前已卡住：占用 {sim.occupancy()}/{sim.quota}，需先按建议调额腾出名额")
        diag["eta"]["terminate"] = _eta_unavailable(
            "terminate", "当前已卡住：接流量数已贴住就绪下限或无就绪新副本兜底，需先调额")
        diag["eta"]["complete"] = _eta_unavailable("complete", "当前处于走不下去状态，扩额后可续跑")
        diag["headline"] = (
            f"发布走不下去（第 {now} 拍）：{sim.reason}"
            if sim.reason else
            f"发布走不下去（第 {now} 拍），需要人工干预。"
        )
        return diag

    # 4) RUNNING：影子投影出未来完整轨迹
    shadow, projected = _project(sim)
    milestones = _extract_milestones(projected, now, cap_limit)
    diag["milestones"] = milestones[:50]
    diag["next_event"] = milestones[0] if milestones else None

    first: dict[str, dict] = {}
    for m in milestones:
        first.setdefault(m["kind"], m)
    for kind in ("create", "terminate", "release", "ready", "complete"):
        diag["eta"][kind] = first.get(kind) or _unavailable_for(kind, sim, shadow)

    advice = None
    if shadow.status == STUCK and not (shadow.reason or "").startswith("已达到最大模拟步数"):
        advice = _verify_quota_from_blocked(shadow)
        advice["applies_now_verified"] = _verify_quota_from_current(sim, advice["quota"])
        diag["advice"] = advice
        diag["cap"]["forecast_within_cap"] = shadow.time <= cap_limit
    elif shadow.status == DONE:
        diag["cap"]["forecast_within_cap"] = shadow.time <= cap_limit

    diag["headline"] = _headline_for_running(
        diag, sim, shadow, milestones, advice)
    return diag
