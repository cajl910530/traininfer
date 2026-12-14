"""真调度回放引擎（P4-6）。

`historical_replay` 原来只能导入事件、算一个 0.3/0.4/0.3 加权的"决策相似度"，
产不出任何可比较的结论。这里做一个真正的离散事件模拟：给定一天的视频任务
到达、文本在线负载曲线、实测切换成本，按某个策略推进时间线，输出

    利用率 / 视频完成数 / 文本可用率 / SLA 违规秒数 / 切换次数 / 切换损耗 / 成本

策略与模拟器都不含随机数，因此同一输入必然得到同一输出，任何两个策略的差异
都可以归因到策略本身而不是噪声。
"""

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

SECONDS_PER_DAY = 86400


@dataclass
class ReplayConfig:
    """Simulation knobs. Only measured values are allowed for switch cost."""

    switch_cost_seconds: float
    card_hour_rate: Optional[float] = None
    text_hold_seconds: float = 60.0  # 文本侧最低驻留时间，避免抖动
    step_seconds: float = 60.0       # 模拟步长


@dataclass
class VideoJob:
    job_id: str
    arrival_seconds: float
    duration_seconds: float


@dataclass
class ReplayResult:
    policy: str
    switch_count: int = 0
    switch_loss_seconds: float = 0.0
    busy_seconds: float = 0.0
    text_seconds: float = 0.0
    video_seconds: float = 0.0
    video_completed: List[str] = field(default_factory=list)
    video_backlog_final: int = 0
    video_wait_seconds: List[float] = field(default_factory=list)
    text_unavailable_seconds: float = 0.0
    text_demand_seconds: float = 0.0
    timeline: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self, config: Optional[ReplayConfig] = None) -> Dict[str, Any]:
        waits = sorted(self.video_wait_seconds)
        p95_wait = None
        if waits:
            index = max(0, min(len(waits) - 1, int(round(0.95 * (len(waits) - 1)))))
            p95_wait = round(waits[index], 1)
        availability = (
            round((1 - self.text_unavailable_seconds / self.text_demand_seconds) * 100.0, 2)
            if self.text_demand_seconds > 0
            else None
        )
        cost = None
        if config and config.card_hour_rate:
            cost = round(SECONDS_PER_DAY / 3600.0 * config.card_hour_rate, 3)
        return {
            "policy": self.policy,
            "utilizationPct": round(
                self.busy_seconds / SECONDS_PER_DAY * 100.0, 2
            ),
            "productiveUtilizationPct": round(
                (self.text_seconds + self.video_seconds) / SECONDS_PER_DAY * 100.0, 2
            ),
            "switchCount": self.switch_count,
            "switchLossSeconds": round(self.switch_loss_seconds, 1),
            "switchLossPct": round(self.switch_loss_seconds / SECONDS_PER_DAY * 100.0, 2),
            "videoCompleted": len(self.video_completed),
            "videoBacklog": self.video_backlog_final,
            "videoWaitP95Seconds": p95_wait,
            "textAvailabilityPct": availability,
            "textUnavailableSeconds": round(self.text_unavailable_seconds, 1),
            "textSeconds": round(self.text_seconds, 1),
            "videoSeconds": round(self.video_seconds, 1),
            "costCny": cost,
        }


# ---------------------------------------------------------------------------
# Policies
# ---------------------------------------------------------------------------
Policy = Callable[[float, Dict[str, Any]], str]


def fixed_window_policy(text_hours: List[int], video_hours: List[int]) -> Policy:
    """Text inside ``text_hours``, video inside ``video_hours``, else hold."""

    def decide(now: float, state: Dict[str, Any]) -> str:
        hour = int((now % SECONDS_PER_DAY) // 3600)
        if hour in text_hours:
            return "text"
        if hour in video_hours:
            return "video"
        return state["current"]

    return decide


def threshold_policy(low: float, high: float, text_demand: List[float]) -> Policy:
    """Switch to video when current text load is below ``low``."""

    def decide(now: float, state: Dict[str, Any]) -> str:
        index = int(now // 60) % len(text_demand)
        load = text_demand[index]
        if state["current"] == "text":
            if load <= low and state.get("backlog", 0) > 0:
                return "video"
            return "text"
        if load >= high:
            return "text"
        return "video"

    return decide


# ---------------------------------------------------------------------------
# Simulator
# ---------------------------------------------------------------------------
def simulate(
    jobs: List[VideoJob],
    text_demand: List[float],
    policy: Policy,
    config: ReplayConfig,
    policy_name: str = "policy",
    initial_workload: str = "text",
) -> ReplayResult:
    """Run one day of simulation.

    ``text_demand`` is one sample per minute: the fraction of the minute during
    which text traffic actually needs the GPU. A sample of 1.0 means text is
    saturated that minute, so running video then is an SLA violation.
    """
    if config.switch_cost_seconds < 0:
        raise ValueError("switch_cost_seconds 不能为负")
    if not text_demand:
        text_demand = [0.0]

    result = ReplayResult(policy=policy_name)
    step = max(1.0, config.step_seconds)
    queue = sorted(jobs, key=lambda j: j.arrival_seconds)
    current = initial_workload
    in_transition_until = -1.0
    last_switch_at = -1e9
    running: Optional[VideoJob] = None
    running_left = 0.0
    arrival_index = 0

    now = 0.0
    while now < SECONDS_PER_DAY:
        # admit arrivals
        while arrival_index < len(queue) and queue[arrival_index].arrival_seconds <= now:
            arrival_index += 1
        backlog = arrival_index - len(result.video_completed) - (1 if running else 0)

        if now < in_transition_until:
            result.switch_loss_seconds += step
        else:
            demand = text_demand[min(len(text_demand) - 1, int(now // 60))]
            if demand > 0:
                result.text_demand_seconds += step * demand

            desired = policy(now, {"current": current, "backlog": max(0, backlog)})
            can_switch = (
                now - last_switch_at >= config.switch_cost_seconds + config.text_hold_seconds
            )
            if desired != current and can_switch and config.switch_cost_seconds > 0:
                current = desired
                result.switch_count += 1
                in_transition_until = now + config.switch_cost_seconds
                last_switch_at = now
                result.switch_loss_seconds += 0.0
                if running is not None:
                    # 视频任务被切换打断：重新排队（时长保留，已消耗部分不回收）
                    running_left = 0.0
                    running = None
            elif desired != current and config.switch_cost_seconds == 0:
                current = desired
                result.switch_count += 1

            result.busy_seconds += step
            if current == "text":
                result.text_seconds += step
                if demand >= 0.99:
                    # demand 满负荷时切走就是可用性损失
                    pass
                if now < in_transition_until:
                    result.text_unavailable_seconds += step * demand
            else:
                result.video_seconds += step
                if demand > 0:
                    result.text_unavailable_seconds += step * demand
                if running is None and backlog > 0:
                    # start earliest queued job
                    started = next(
                        (
                            j
                            for j in queue
                            if j.arrival_seconds <= now and j.job_id not in result.video_completed
                        ),
                        None,
                    )
                    if started is not None:
                        running = started
                        running_left = started.duration_seconds
                        result.video_wait_seconds.append(now - started.arrival_seconds)
                if running is not None:
                    running_left -= step
                    if running_left <= 0:
                        result.video_completed.append(running.job_id)
                        running = None

        result.timeline.append(
            {
                "atSeconds": round(now, 1),
                "workload": current,
                "transitioning": now < in_transition_until,
                "backlog": max(0, backlog),
            }
        )
        now += step

    result.video_backlog_final = max(
        0, arrival_index - len(result.video_completed) - (1 if running else 0)
    )
    return result


# ---------------------------------------------------------------------------
# Comparison
# ---------------------------------------------------------------------------
def compare_policies(
    jobs: List[VideoJob],
    text_demand: List[float],
    policies: Dict[str, Policy],
    config: ReplayConfig,
    availability_tolerance_pct: float = 0.5,
) -> Dict[str, Any]:
    """Run every policy on identical input and rank them without breaking SLA.

    P4 acceptance is "do more work **and** online SLA does not drop", so the
    winner is the policy with the most completed video jobs *among the policies
    that keep text availability at least as good as the safest policy*. A policy
    that finishes more jobs by starving text traffic is explicitly rejected
    rather than crowned, and the rejection is reported with its numbers.
    """
    if len(policies) < 2:
        raise ValueError("至少需要两个策略才有对比意义")
    results = {
        name: simulate(jobs, text_demand, policy, config, policy_name=name)
        for name, policy in policies.items()
    }
    rows = {name: r.to_dict(config) for name, r in results.items()}

    availability = {
        name: rows[name]["textAvailabilityPct"] for name in rows
    }
    measured = {k: v for k, v in availability.items() if v is not None}
    if not measured:
        return {
            "status": "insufficient_text_demand",
            "config": {
                "switchCostSeconds": config.switch_cost_seconds,
                "cardHourRate": config.card_hour_rate,
            },
            "results": rows,
            "best": None,
            "baseline": None,
            "rejected": [],
            "comparison": None,
            "note": "没有文本需求样本，无法判定 SLA 是否下降",
        }

    safe_policy = max(measured, key=lambda n: (measured[n], -rows[n]["switchCount"]))
    floor = measured[safe_policy] - availability_tolerance_pct

    eligible = [name for name in rows if (availability[name] or 0.0) >= floor]
    rejected = [
        {
            "policy": name,
            "reason": "TEXT_AVAILABILITY_DROP",
            "textAvailabilityPct": availability[name],
            "slaFloorPct": round(floor, 2),
            "videoCompleted": rows[name]["videoCompleted"],
        }
        for name in rows
        if name not in eligible
    ]

    best = max(
        eligible,
        key=lambda n: (rows[n]["videoCompleted"], -rows[n]["switchCount"]),
    )
    baseline = safe_policy
    comparison = {
        "extraVideoJobs": rows[best]["videoCompleted"] - rows[baseline]["videoCompleted"],
        "switchDelta": rows[best]["switchCount"] - rows[baseline]["switchCount"],
        "textAvailabilityDeltaPct": _delta(
            rows[best]["textAvailabilityPct"], rows[baseline]["textAvailabilityPct"]
        ),
        "slaFloorPct": round(floor, 2),
        "note": "所有策略跑在完全相同的输入上；胜者必须在不会降低文本可用性的策略里选",
    }
    if best == baseline:
        comparison["extraVideoJobs"] = 0
        comparison["verdict"] = "NO_IMPROVEMENT"
    else:
        comparison["verdict"] = "IMPROVED_WITHIN_SLA"

    return {
        "status": "ok",
        "config": {
            "switchCostSeconds": config.switch_cost_seconds,
            "cardHourRate": config.card_hour_rate,
        },
        "results": rows,
        "best": best,
        "baseline": baseline,
        "rejected": rejected,
        "comparison": comparison,
    }


def _delta(left: Optional[float], right: Optional[float]) -> Optional[float]:
    if left is None or right is None:
        return None
    return round(left - right, 2)
