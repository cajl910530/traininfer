#!/usr/bin/env python3
"""Three-mode GRPO experiment harness (P5-2).

Compares the three coupling modes the plan asks for:

* ``disk_weight_update`` — baseline: update weights through disk, serial phases.
* ``same_card_alternating`` — rollout and train take turns on the same GPU.
* ``split_card`` — dedicated GPUs for rollout and training.

Every metric is ``Optional``. A number only appears when it was measured; a
missing measurement stays ``None`` and the derived aggregates (tokens per
GPU-second, cost per step, reward std) are withheld instead of being filled with
a plausible-looking guess.
"""

from __future__ import annotations

import json
import os
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean, pstdev
from typing import Any, Dict, List, Optional

MODES = ("disk_weight_update", "same_card_alternating", "split_card")

# metric key -> (column, unit note)
STEP_METRICS = {
    "rolloutSeconds": "rollout_seconds",
    "rewardSeconds": "reward_seconds",
    "trainSeconds": "train_seconds",
    "weightSyncSeconds": "weight_sync_seconds",
    "sleepWakeSeconds": "sleep_wake_seconds",
    "peakGpuMemoryGb": "peak_gpu_memory_gb",
    "rewardMean": "reward_mean",
    "rewardStd": "reward_std",
    "tokens": "tokens",
    "gpuSeconds": "gpu_seconds",
    "policyVersion": "policy_version",
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class ModeExperiment:
    """SQLite-backed store for the three-mode GRPO comparison."""

    def __init__(self, db_path: Optional[Path] = None):
        if db_path is None:
            data_dir = Path(os.environ.get("TRAININFER_DATA_DIR", "data"))
            db_path = data_dir / "grpo_modes.db"
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS mode_runs (
                    run_id TEXT PRIMARY KEY,
                    mode TEXT NOT NULL,
                    model_name TEXT,
                    gpu_count INTEGER,
                    card_hour_rate REAL,
                    policy_version TEXT,
                    status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS mode_steps (
                    step_id TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    step INTEGER NOT NULL,
                    recorded_at TEXT NOT NULL,
                    rollout_seconds REAL,
                    reward_seconds REAL,
                    train_seconds REAL,
                    weight_sync_seconds REAL,
                    sleep_wake_seconds REAL,
                    peak_gpu_memory_gb REAL,
                    reward_mean REAL,
                    reward_std REAL,
                    tokens REAL,
                    gpu_seconds REAL,
                    policy_version TEXT,
                    metadata TEXT,
                    UNIQUE (run_id, step)
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_mode_steps_run ON mode_steps(run_id, step)"
            )

    # -- runs -----------------------------------------------------------
    def create_run(
        self,
        mode: str,
        model_name: Optional[str] = None,
        gpu_count: Optional[int] = None,
        card_hour_rate: Optional[float] = None,
        policy_version: Optional[str] = None,
        run_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        if mode not in MODES:
            raise ValueError(f"mode 必须是 {MODES} 之一")
        run_id = run_id or f"mode-{mode}-{uuid.uuid4().hex[:8]}"
        now = _now()
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO mode_runs
                (run_id, mode, model_name, gpu_count, card_hour_rate,
                 policy_version, status, started_at, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 'running', ?, ?)
                """,
                (
                    run_id,
                    mode,
                    model_name,
                    gpu_count,
                    card_hour_rate,
                    policy_version,
                    now,
                    now,
                ),
            )
        return self.get_run(run_id) or {}

    def get_run(self, run_id: str) -> Optional[Dict[str, Any]]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT * FROM mode_runs WHERE run_id = ?", (run_id,)
            ).fetchone()
        if not row:
            return None
        return {
            "runId": row["run_id"],
            "mode": row["mode"],
            "modelName": row["model_name"],
            "gpuCount": row["gpu_count"],
            "cardHourRate": row["card_hour_rate"],
            "policyVersion": row["policy_version"],
            "status": row["status"],
            "startedAt": row["started_at"],
            "completedAt": row["completed_at"],
        }

    def complete_run(self, run_id: str) -> bool:
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                "UPDATE mode_runs SET status = 'completed', completed_at = ? WHERE run_id = ?",
                (_now(), run_id),
            )
        return cursor.rowcount > 0

    # -- steps ----------------------------------------------------------
    def record_step(self, run_id: str, step: int, **metrics) -> Dict[str, Any]:
        """Record one training step.

        Median/derived values are computed at aggregation time, not here, so a
        partially measured step is still recorded verbatim.
        """
        if self.get_run(run_id) is None:
            raise ValueError(f"run {run_id} not found")
        unknown = set(metrics) - set(STEP_METRICS)
        if unknown:
            raise ValueError(f"未知指标: {sorted(unknown)}")

        columns = ["step_id", "run_id", "step", "recorded_at"]
        values: List[Any] = [f"step-{run_id}-{step}", run_id, int(step), _now()]
        metadata = metrics.pop("metadata", None)
        for key, column in STEP_METRICS.items():
            value = metrics.get(key)
            if value is not None and key != "policyVersion":
                value = float(value)
            columns.append(column)
            values.append(value)
        columns.append("metadata")
        values.append(json.dumps(metadata) if metadata else None)

        placeholders = ", ".join("?" for _ in columns)
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                f"INSERT OR REPLACE INTO mode_steps ({', '.join(columns)}) "
                f"VALUES ({placeholders})",
                values,
            )
        return {"stepId": f"step-{run_id}-{step}", "runId": run_id, "step": int(step)}

    def get_steps(self, run_id: str) -> List[Dict[str, Any]]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT * FROM mode_steps WHERE run_id = ? ORDER BY step", (run_id,)
            ).fetchall()
        steps = []
        for row in rows:
            steps.append(
                {
                    "step": row["step"],
                    "recordedAt": row["recorded_at"],
                    **{
                        key: row[column]
                        for key, column in STEP_METRICS.items()
                    },
                    "metadata": json.loads(row["metadata"]) if row["metadata"] else None,
                }
            )
        return steps

    # -- aggregation ----------------------------------------------------
    @staticmethod
    def _summary(values: List[float]) -> Optional[Dict[str, float]]:
        if not values:
            return None
        ordered = sorted(values)
        p95_index = max(0, min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1)))))
        return {
            "count": len(ordered),
            "mean": round(mean(ordered), 4),
            "p95": round(ordered[p95_index], 4),
            "max": round(ordered[-1], 4),
        }

    def summarize_run(self, run_id: str) -> Dict[str, Any]:
        run = self.get_run(run_id)
        if run is None:
            raise ValueError(f"run {run_id} not found")
        steps = self.get_steps(run_id)

        durations = {
            key: [s[key] for s in steps if s.get(key) is not None]
            for key in (
                "rolloutSeconds",
                "rewardSeconds",
                "trainSeconds",
                "weightSyncSeconds",
                "sleepWakeSeconds",
            )
        }
        summary: Dict[str, Any] = {
            "runId": run_id,
            "mode": run["mode"],
            "stepCount": len(steps),
            "stageTimes": {
                key: self._summary(values) for key, values in durations.items()
            },
            "peakGpuMemoryGb": self._summary(
                [s["peakGpuMemoryGb"] for s in steps if s["peakGpuMemoryGb"] is not None]
            ),
            "rewardMean": self._summary(
                [s["rewardMean"] for s in steps if s["rewardMean"] is not None]
            ),
            "rewardStd": self._summary(
                [s["rewardStd"] for s in steps if s["rewardStd"] is not None]
            ),
        }

        if not steps:
            summary["note"] = "没有步骤记录"
            summary["tokensPerGpuSecond"] = None
            summary["costPerStepCny"] = None
            summary["policyVersions"] = []
            return summary

        token_steps = [
            s for s in steps if s["tokens"] is not None and s["gpuSeconds"] not in (None, 0)
        ]
        if token_steps:
            summary["tokensPerGpuSecond"] = round(
                sum(s["tokens"] for s in token_steps)
                / sum(s["gpuSeconds"] for s in token_steps),
                4,
            )
        else:
            summary["tokensPerGpuSecond"] = None
            summary["tokensPerGpuSecondMissing"] = ["tokens", "gpuSeconds"]

        if run["cardHourRate"] is not None and run["gpuCount"]:
            # 成本只用实测步数与实测 GPU 秒推算；缺 GPU 秒就不给成本。
            if not token_steps:
                summary["costPerStepCny"] = None
                summary["costPerStepMissing"] = ["gpuSeconds"]
            else:
                total_gpu_seconds = sum(s["gpuSeconds"] for s in token_steps)
                cost = (
                    total_gpu_seconds
                    / 3600.0
                    * run["cardHourRate"]
                    * max(1, int(run["gpuCount"]))
                )
                summary["costPerStepCny"] = round(cost / len(token_steps), 6)
        else:
            summary["costPerStepCny"] = None
            summary["costPerStepMissing"] = ["cardHourRate"]

        versions = sorted({s["policyVersion"] for s in steps if s["policyVersion"]})
        summary["policyVersions"] = versions
        summary["policyVersionConsistent"] = (
            None if len(versions) == 0 else len(versions) == 1
        )
        return summary

    def compare_modes(self, run_ids: List[str]) -> Dict[str, Any]:
        """Compare runs across modes on their own measured values only."""
        if len(run_ids) < 2:
            raise ValueError("至少需要两个 run 才能对比")
        summaries = [self.summarize_run(run_id) for run_id in run_ids]
        modes = {s["mode"] for s in summaries}
        if len(modes) < 2:
            raise ValueError("对比必须覆盖至少两种模式")

        ranking = sorted(
            summaries,
            key=lambda s: (
                -(s["rewardMean"]["mean"] if s["rewardMean"] else float("-inf")),
                s["costPerStepCny"] if s["costPerStepCny"] is not None else float("inf"),
            ),
        )
        best = ranking[0]
        by_mode = {s["mode"]: s for s in summaries}

        notes = []
        if any(s["tokensPerGpuSecond"] is None for s in summaries):
            notes.append("部分 run 缺 tokens/gpuSeconds，tokens per GPU-second 不可比")
        if any(s["costPerStepCny"] is None for s in summaries):
            notes.append("部分 run 缺卡时单价或 GPU 秒，cost per step 不可比")
        if any(s["policyVersionConsistent"] is False for s in summaries):
            notes.append("存在 policy version 不一致的 run，结论需先排查版本漂移")

        return {
            "status": "ok" if not notes else "partial_evidence",
            "modes": sorted(by_mode),
            "best": {"runId": best["runId"], "mode": best["mode"]},
            "ranking": [s["runId"] for s in ranking],
            "summaries": {s["runId"]: s for s in summaries},
            "comparison": {
                "rewardMeanDelta": self._delta(
                    by_mode, "rewardMean", "mean"
                ),
                "costPerStepDelta": self._delta(
                    by_mode, "costPerStepCny", None
                ),
                "tokensPerGpuSecondDelta": self._delta(
                    by_mode, "tokensPerGpuSecond", None
                ),
            },
            "notes": notes or ["各模式均在自身实测数据上对比"],
        }

    @staticmethod
    def _delta(by_mode: Dict[str, Dict[str, Any]], key: str, sub: Optional[str]):
        values = {}
        for mode, summary in by_mode.items():
            value = summary.get(key)
            if sub and isinstance(value, dict):
                value = value.get(sub)
            if value is not None:
                values[mode] = value
        if len(values) < 2:
            return None
        best_mode = max(values, key=lambda m: values[m])
        return {
            "metric": key if sub is None else f"{key}.{sub}",
            "values": values,
            "best": best_mode,
            "spread": round(max(values.values()) - min(values.values()), 4),
        }


_experiment: Optional[ModeExperiment] = None


def get_mode_experiment(db_path: Optional[Path] = None) -> ModeExperiment:
    """Process-wide singleton, rebuilt when the path changes."""
    global _experiment
    if db_path is None:
        data_dir = Path(os.environ.get("TRAININFER_DATA_DIR", "data"))
        db_path = data_dir / "grpo_modes.db"
    db_path = Path(db_path)
    if _experiment is None or _experiment.db_path != db_path:
        _experiment = ModeExperiment(db_path)
    return _experiment
