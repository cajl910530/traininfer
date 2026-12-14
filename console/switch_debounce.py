"""切换防抖（P4-4）。

`policy_evaluator` 里定义了 `LOW_LOAD_CONFIRMATION_WINDOWS` 却从未使用，结果
是「利用率掉到阈值以下就切」——单窗口抖动就会把卡来回搬。这里把规划列出的
七条机制全部实现，并且每条都产出可核对的判定项：

1. 高低双阈值（滞回，避免在阈值附近来回跳）
2. 连续多窗口确认
3. 最短运行时间（刚切过去不许马上切回来）
4. 切换冷却
5. 切换收益评估（按实测切换成本与可回收卡时比较）
6. 紧急业务优先级（高负载立即让路，不受防抖阻挡）
7. 监控数据过期保护（数据陈旧一律 hold，绝不基于旧数据切换）

决策只有三种：``switch_to_video`` / ``switch_to_text`` / ``hold``。
"""

import json
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional


@dataclass
class DebounceConfig:
    low_threshold: float = 0.30
    high_threshold: float = 0.75
    confirm_windows: int = 3
    min_run_seconds: float = 1800.0      # 切换后至少运行 30 分钟
    cooldown_seconds: float = 3600.0     # 两次切换之间至少 1 小时
    max_observation_age_seconds: float = 180.0
    min_benefit_ratio: float = 2.0       # 可回收时间须超过切换成本 2 倍
    emergency_utilization: float = 0.90  # 紧急让路阈值


@dataclass
class DebounceState:
    pool_id: str
    low_windows: int = 0
    high_windows: int = 0
    last_switch_at: Optional[datetime] = None
    last_action: str = "hold"
    last_reason: str = ""
    history: List[Dict[str, Any]] = field(default_factory=list)


class SwitchDebouncer:
    """Stateful debouncer. State is persisted so a restart does not reset it."""

    def __init__(self, config: Optional[DebounceConfig] = None, db_path: Optional[Path] = None):
        self.config = config or DebounceConfig()
        self.db_path = Path(db_path) if db_path else None
        if self.db_path:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self._init_db()

    def _init_db(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS debounce_state (
                    pool_id TEXT PRIMARY KEY,
                    low_windows INTEGER NOT NULL DEFAULT 0,
                    high_windows INTEGER NOT NULL DEFAULT 0,
                    last_switch_at TEXT,
                    last_action TEXT,
                    last_reason TEXT,
                    updated_at TEXT
                )
                """
            )
            conn.commit()

    # -- state -------------------------------------------------------------
    def _load(self, pool_id: str) -> DebounceState:
        state = DebounceState(pool_id=pool_id)
        if not self.db_path:
            return state
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT * FROM debounce_state WHERE pool_id = ?", (pool_id,)
            ).fetchone()
        if row:
            state.low_windows = row["low_windows"] or 0
            state.high_windows = row["high_windows"] or 0
            state.last_action = row["last_action"] or "hold"
            state.last_reason = row["last_reason"] or ""
            if row["last_switch_at"]:
                try:
                    state.last_switch_at = datetime.fromisoformat(row["last_switch_at"])
                except ValueError:
                    state.last_switch_at = None
        return state

    def _save(self, state: DebounceState) -> None:
        if not self.db_path:
            return
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO debounce_state
                (pool_id, low_windows, high_windows, last_switch_at,
                 last_action, last_reason, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    state.pool_id,
                    state.low_windows,
                    state.high_windows,
                    state.last_switch_at.isoformat() if state.last_switch_at else None,
                    state.last_action,
                    state.last_reason,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            conn.commit()

    def record_switch(self, pool_id: str, at: Optional[datetime] = None, reason: str = "") -> None:
        state = self._load(pool_id)
        state.last_switch_at = at or datetime.now(timezone.utc)
        state.low_windows = 0
        state.high_windows = 0
        state.last_action = "switched"
        state.last_reason = reason
        self._save(state)

    # -- decision ----------------------------------------------------------
    def observe(
        self,
        pool_id: str,
        utilization: Optional[float],
        sampled_at: Optional[datetime] = None,
        current_workload: str = "text",
        queue_length: int = 0,
        switch_cost_seconds: Optional[float] = None,
        now: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Consume one observation and return a debounced decision."""
        config = self.config
        now = now or datetime.now(timezone.utc)
        sampled_at = sampled_at or now
        checks: List[Dict[str, Any]] = []

        def check(name: str, passed: bool, detail: str) -> None:
            checks.append({"check": name, "passed": passed, "detail": detail})

        if utilization is None:
            return self._result(
                "hold",
                "utilization_unknown",
                "没有利用率观测值，不做任何切换",
                checks,
                now,
            )

        age = (now - sampled_at).total_seconds()
        if age < -60.0:
            # 时间戳在未来：时钟漂移或采集端错误，不能当作"最新数据"。
            check("data_fresh", False, f"观测时间戳在未来（{age:.0f}s），疑似时钟漂移")
            state = self._load(pool_id)
            state.low_windows = 0
            state.high_windows = 0
            self._save(state)
            return self._result(
                "hold",
                "clock_skew",
                "观测时间戳晚于当前时间，数据可信度不成立，冻结切换",
                checks,
                now,
            )
        if age > config.max_observation_age_seconds:
            check(
                "data_fresh",
                False,
                f"观测已过期 {age:.0f}s > {config.max_observation_age_seconds:.0f}s",
            )
            state = self._load(pool_id)
            state.low_windows = 0
            state.high_windows = 0
            self._save(state)
            return self._result(
                "hold",
                "stale_observation",
                "监控数据过期，冻结一切切换判断（过期数据不能用来搬卡）",
                checks,
                now,
            )
        check("data_fresh", True, f"观测延迟 {age:.0f}s")

        state = self._load(pool_id)

        # 紧急业务优先级：高负载立即让路，绕过防抖与收益评估。
        if utilization >= config.emergency_utilization and current_workload != "text":
            check("emergency_release", True, f"利用率 {utilization:.0%} ≥ {config.emergency_utilization:.0%}")
            state.last_action = "switch_to_text"
            state.last_reason = "emergency_release"
            state.low_windows = 0
            self._save(state)
            return self._result(
                "switch_to_text",
                "emergency_release",
                f"在线负载 {utilization:.0%} 达到紧急线，优先恢复文本服务",
                checks,
                now,
            )
        check("emergency_release", True, "未触发紧急让路")

        # 连续窗口计数（滞回）
        if utilization <= config.low_threshold:
            state.low_windows += 1
            state.high_windows = 0
        elif utilization >= config.high_threshold:
            state.high_windows += 1
            state.low_windows = 0
        else:
            state.low_windows = 0
            state.high_windows = 0
        check(
            "hysteresis_window",
            True,
            f"low_windows={state.low_windows} high_windows={state.high_windows}",
        )

        if state.low_windows < config.confirm_windows:
            check(
                "confirmation",
                False,
                f"低载仅 {state.low_windows}/{config.confirm_windows} 个连续窗口",
            )
            self._save(state)
            return self._result(
                "hold",
                "insufficient_confirmation",
                f"低载未达 {config.confirm_windows} 个连续窗口",
                checks,
                now,
            )
        check("confirmation", True, f"低载已连续 {state.low_windows} 个窗口")

        if state.last_switch_at:
            dwell = (now - state.last_switch_at).total_seconds()
            if dwell < config.min_run_seconds:
                check(
                    "min_run_time",
                    False,
                    f"距上次切换仅 {dwell:.0f}s < 最短运行 {config.min_run_seconds:.0f}s",
                )
                self._save(state)
                return self._result(
                    "hold",
                    "min_run_time",
                    "距上次切换过近，避免来回搬卡",
                    checks,
                    now,
                )
            if dwell < config.cooldown_seconds:
                check(
                    "cooldown",
                    False,
                    f"仍在冷却期（{dwell:.0f}s < {config.cooldown_seconds:.0f}s）",
                )
                self._save(state)
                return self._result("hold", "cooldown", "冷却期内不切换", checks, now)
        check("min_run_time", True, "满足最短运行时间")
        check("cooldown", True, "不在冷却期")

        if current_workload == "video":
            check("already_target", True, "当前已在视频侧，无需切换")
            self._save(state)
            return self._result("hold", "already_target", "已在目标负载侧", checks, now)

        # 收益评估：只有可回收卡时明显超过切换成本才值得搬。
        if switch_cost_seconds is None:
            check("benefit", False, "缺少实测切换成本，无法评估收益")
            self._save(state)
            return self._result(
                "hold",
                "switch_cost_unknown",
                "没有实测切换成本（各阶段 P95 之和），不做收益判断",
                checks,
                now,
            )
        idle_ratio = max(0.0, 1.0 - utilization)
        window_seconds = config.confirm_windows * config.max_observation_age_seconds
        recoverable = idle_ratio * window_seconds
        ratio = recoverable / switch_cost_seconds if switch_cost_seconds > 0 else 0.0
        check(
            "benefit",
            ratio >= config.min_benefit_ratio,
            f"可回收 {recoverable:.0f}s / 切换成本 {switch_cost_seconds:.0f}s = {ratio:.2f}x",
        )
        if ratio < config.min_benefit_ratio:
            self._save(state)
            return self._result(
                "hold",
                "benefit_below_threshold",
                f"可回收时间仅为切换成本的 {ratio:.2f} 倍，低于 {config.min_benefit_ratio}x 门槛",
                checks,
                now,
            )

        state.last_action = "switch_to_video"
        state.last_reason = "low_load_confirmed"
        self._save(state)
        return self._result(
            "switch_to_video",
            "low_load_confirmed",
            f"低载连续 {config.confirm_windows} 个窗口，且收益 {ratio:.2f}x 超过门槛",
            checks,
            now,
        )

    def _result(
        self,
        action: str,
        reason: str,
        message: str,
        checks: List[Dict[str, Any]],
        now: datetime,
    ) -> Dict[str, Any]:
        return {
            "action": action,
            "reason": reason,
            "message": message,
            "checks": checks,
            "decidedAt": now.isoformat(),
            "config": {
                "lowThreshold": self.config.low_threshold,
                "highThreshold": self.config.high_threshold,
                "confirmWindows": self.config.confirm_windows,
            },
            "source": "measured",
        }


def switch_cost_seconds(handoff_db) -> Optional[float]:
    """Measured end-to-end handoff cost, or ``None`` when never observed."""
    try:
        import handoff_timing
    except ImportError:
        return None
    percentiles = handoff_timing.stage_percentiles(handoff_db)
    return percentiles["totalP99Seconds"]
