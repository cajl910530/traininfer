"""动态交接时刻（P4-3）。

原来交接固定在 07:40，与实测无关：卡上正在跑的视频任务可能还没结束，或者
排空+启动其实只要 4 分钟、白等了 40 分钟。

这里用**已完成交接的真实阶段耗时**算交接需要多久，再反推「什么时候必须开始
切」，于是夜间窗口一有就绪点就能立刻算，不需要再维护一个魔法常量。没有历史
阶段耗时时，明确返回 ``status="no_history"``，并把 07:40 标为
``provisional``（未实测），而不是假装它是算出来的。
"""

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import deadline_admission

#: Ordered stages before the target workload is serving traffic.
PRE_OPEN_STAGES = (
    "PREFLIGHT",
    "QUIESCE",
    "DRAIN",
    "RELEASE",
    "START",
    "VERIFY",
    "OPEN",
)

#: The legacy constant, kept only to label the fallback honestly.
PROVISIONAL_SWITCH_TIME = "07:40"


class TimingError(ValueError):
    pass


def stage_percentiles(
    handoff_db, q: float = 0.99, min_samples: int = 1
) -> Dict[str, Any]:
    """Per-stage percentiles from real handoff events."""
    events = deadline_admission.load_handoff_events(handoff_db)
    by_stage: Dict[str, List[float]] = {}
    for event in events:
        phase = event.get("phase")
        duration = event.get("durationMs")
        if phase in PRE_OPEN_STAGES and duration is not None:
            by_stage.setdefault(phase, []).append(float(duration) / 1000.0)

    stages: Dict[str, Any] = {}
    for phase in PRE_OPEN_STAGES:
        values = sorted(by_stage.get(phase, []))
        if len(values) < min_samples:
            stages[phase] = {"p50Seconds": None, "p99Seconds": None, "samples": len(values)}
            continue
        index = max(0, min(len(values) - 1, int(round(q * (len(values) - 1)))))
        stages[phase] = {
            "p50Seconds": round(values[len(values) // 2], 2),
            "p99Seconds": round(values[index], 2),
            "samples": len(values),
        }

    measured = [p for p in PRE_OPEN_STAGES if stages[p]["p99Seconds"] is not None]
    total = sum(stages[p]["p99Seconds"] for p in measured) if measured else None
    return {
        "quantile": q,
        "stages": stages,
        "measuredStages": measured,
        "missingStages": [p for p in PRE_OPEN_STAGES if p not in measured],
        "totalP99Seconds": round(total, 2) if total is not None else None,
    }


def compute_switch_at(
    desired_ready_at: datetime,
    handoff_db=None,
    margin_seconds: float = 120.0,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """When must the switch START so the target is serving at ``desired_ready_at``."""
    now = now or datetime.now(timezone.utc)
    percentiles = stage_percentiles(handoff_db)

    if percentiles["totalP99Seconds"] is None:
        return {
            "status": "no_history",
            "desiredReadyAt": desired_ready_at.isoformat(),
            "switchAt": None,
            "leadTimeSeconds": None,
            "percentiles": percentiles,
            "provisional": {
                "switchAt": f"{desired_ready_at.strftime('%Y-%m-%d')}T{PROVISIONAL_SWITCH_TIME}:00",
                "label": "未实测的固定时刻（07:40），仅作占位",
            },
            "message": "没有已完成的交接阶段耗时，无法计算动态交接时刻；固定时刻被明确标注为未实测",
        }

    lead = percentiles["totalP99Seconds"] + margin_seconds
    switch_at = desired_ready_at - timedelta(seconds=lead)
    already_late = switch_at < now
    return {
        "status": "ok",
        "desiredReadyAt": desired_ready_at.isoformat(),
        "switchAt": switch_at.isoformat(),
        "leadTimeSeconds": round(lead, 2),
        "marginSeconds": margin_seconds,
        "percentiles": percentiles,
        "lateStart": already_late,
        "message": (
            f"按各阶段 P99 之和 {percentiles['totalP99Seconds']}s + 余量 {margin_seconds}s 反推"
            + ("；已经晚于计划时刻，应立即开始或顺延就绪目标" if already_late else "")
        ),
        "source": "measured",
    }
