#!/usr/bin/env python3
"""Tests for P4-7 shadow scheduling.

The point: a shadow decision must come from the real policy engine, must carry
its evidence, must never execute, and divergences must be attributed instead of
being counted as an anonymous "different".
"""

from __future__ import annotations

import json
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import policy_evaluator  # noqa: E402
import shadow_mode  # noqa: E402
import shadow_scheduler  # noqa: E402


def make_scheduler(tmp_path: Path, sample_rate: float = 1.0, baseline=None):
    evaluator = policy_evaluator.PolicyEvaluator(str(tmp_path / "policy_evaluator.db"))
    evaluator.save_policy_config(
        "load-test", policy_evaluator.PolicyType.LOAD_WATERMARK, {"name": "load"}, True
    )
    shadow = shadow_mode.ShadowMode(str(tmp_path / "shadow_mode.db"))
    session = shadow.create_session(
        policy_id="load-test",
        baseline_policy_id=baseline,
        start_time="2026-01-01T00:00:00Z",
        end_time="2026-01-02T00:00:00Z",
        comparison_mode="parallel",
        sample_rate=sample_rate,
    )
    shadow.start_session(session.session_id)
    scheduler = shadow_scheduler.ShadowScheduler(
        data_dir=str(tmp_path),
        shadow=shadow,
        evaluator=evaluator,
    )
    return scheduler, session


def state(utilization, workload="text", queue=5, switch_cost=90.0, age_seconds=5.0):
    now = datetime.now(timezone.utc)
    sampled_at = datetime.fromtimestamp(
        now.timestamp() - age_seconds, tz=timezone.utc
    ).isoformat()
    return {
        "pool_id": "pool-a",
        "current_workload": workload,
        "utilization": utilization,
        "queue_length": queue,
        "switch_cost_seconds": switch_cost,
        "sampled_at": sampled_at,
        "missing_fields": [],
        "evidence_refs": [f"gpu_usage:{sampled_at}"],
    }


def test_shadow_action_comes_from_policy_engine(tmp_path):
    scheduler, session = make_scheduler(tmp_path)

    first = scheduler.observe(session.session_id, state(0.10))
    assert first["executed"] is False
    assert first["policyEvaluationId"]
    assert first["shadowAction"] == "hold"
    assert first["confidenceBasis"] == "debounce_pending"
    assert first["shadowConfidence"] == pytest.approx(0.5)

    # 连续三个低载窗口后策略才允许切到视频 —— 影子侧必须跟着防抖走。
    scheduler.observe(session.session_id, state(0.10))
    third = scheduler.observe(session.session_id, state(0.10))
    assert third["shadowAction"] == "switch_to_video"
    assert third["confidenceBasis"] == "measured_inputs_and_protections_met"
    assert third["shadowConfidence"] == pytest.approx(1.0)

    stored = scheduler.shadow.get_decision(third["decisionId"])
    assert stored is not None
    assert stored.policy_id == "load-test"
    assert stored.policy_evaluation_id == third["policyEvaluationId"]
    assert stored.input_state["utilization"] == pytest.approx(0.10)


def test_emergency_release_maps_to_canonical_vocabulary(tmp_path):
    scheduler, session = make_scheduler(tmp_path)
    decision = scheduler.observe(session.session_id, state(0.97, workload="video"))
    assert decision["shadowAction"] == "switch_to_text"
    # 紧急让路靠的是利用率，不是完整证据链，所以置信度不能给满分。
    assert decision["shadowConfidence"] < 1.0
    assert any(
        cond.startswith("UTILIZATION_CRITICALLY_HIGH")
        for cond in decision["protectionConditionsFailed"]
    )


def test_missing_utilization_is_reported_not_zeroed(tmp_path):
    scheduler, session = make_scheduler(tmp_path)
    broken = state(0.10)
    broken["utilization"] = None
    broken["sampled_at"] = None
    broken["missing_fields"] = ["utilization(fresh)"]

    decision = scheduler.observe(session.session_id, broken)
    assert decision["shadowAction"] == "hold"
    assert decision["shadowConfidence"] == pytest.approx(0.5)
    assert "utilization(fresh)" in decision["missingFields"]
    assert "UTILIZATION_UNKNOWN" in decision["protectionConditionsFailed"]
    assert "QUEUE_LENGTH_UNKNOWN" not in decision["protectionConditionsFailed"]


def test_build_state_leaves_unmeasured_fields_missing(tmp_path):
    scheduler, _ = make_scheduler(tmp_path)
    state_out = scheduler.build_state(pool_id="pool-a")
    assert state_out["utilization"] is None
    assert state_out["queue_length"] is None
    assert "gpu_usage" in state_out["missing_fields"]
    assert "queue_length" in state_out["missing_fields"]
    assert state_out["observation_source"] is None


def test_build_state_uses_fresh_measured_sample(tmp_path):
    scheduler, _ = make_scheduler(tmp_path)
    db = tmp_path / "profiling.db"
    with sqlite3.connect(db) as conn:
        conn.execute(
            """
            CREATE TABLE gpu_usage (
                timestamp TEXT, gpu_id TEXT, gpu_model TEXT, utilization REAL,
                memory_used_gb REAL, memory_total_gb REAL, temperature REAL,
                power_w NONE, source TEXT
            )
            """
        )
        now = datetime.now(timezone.utc).isoformat()
        conn.execute(
            "INSERT INTO gpu_usage (timestamp, gpu_id, utilization, source) VALUES (?,?,?,?)",
            (now, "GPU0", 0.42, "measured"),
        )
        conn.commit()

    state_out = scheduler.build_state(pool_id="pool-a", current_workload="text")
    assert state_out["utilization"] == pytest.approx(0.42)
    assert state_out["observation_source"] == "measured"
    assert state_out["sampled_at"]
    assert "gpu_usage" not in state_out["missing_fields"]
    # 未采集的字段仍然缺失，不能被补成 0
    assert state_out["queue_length"] is None


def test_build_state_rejects_stale_sample(tmp_path):
    scheduler, _ = make_scheduler(tmp_path)
    db = tmp_path / "profiling.db"
    with sqlite3.connect(db) as conn:
        conn.execute(
            "CREATE TABLE gpu_usage (timestamp TEXT, gpu_id TEXT, utilization REAL, source TEXT)"
        )
        old = datetime.fromtimestamp(
            datetime.now(timezone.utc).timestamp() - 3600, tz=timezone.utc
        ).isoformat()
        conn.execute(
            "INSERT INTO gpu_usage (timestamp, gpu_id, utilization, source) VALUES (?,?,?,?)",
            (old, "GPU0", 0.42, "measured"),
        )
        conn.commit()

    state_out = scheduler.build_state(pool_id="pool-a")
    assert state_out["utilization"] is None
    assert state_out["sampled_at"] is None
    assert "utilization(fresh)" in state_out["missing_fields"]


def test_divergence_is_attributed_and_benefit_compared(tmp_path):
    scheduler, session = make_scheduler(tmp_path)
    decision = scheduler.observe(session.session_id, state(0.10))

    recorded = scheduler.record_actual(
        decision["decisionId"],
        actual_action="switch_to_video",
        actual_reason="ops 提前手动切",
    )
    assert recorded["comparisonResult"] == "divergence"
    assert recorded["divergenceReason"] == "debounce_not_confirmed"
    assert recorded["actualAction"] == "switch_to_video"

    # 两侧都有实测收益时，判定哪一边更好，而不是笼统算分歧。
    other = scheduler.observe(session.session_id, state(0.10))
    with sqlite3.connect(str(scheduler.shadow_db_path)) as conn:
        row = conn.execute(
            "SELECT decision_json FROM shadow_decisions WHERE decision_id = ?",
            (other["decisionId"],),
        ).fetchone()
        payload = json.loads(row[0])
        payload["predictedBenefit"] = 0.40
        conn.execute(
            "UPDATE shadow_decisions SET decision_json = ? WHERE decision_id = ?",
            (json.dumps(payload), other["decisionId"]),
        )
        conn.commit()

    better = scheduler.record_actual(
        other["decisionId"], actual_action="switch_to_video", actual_benefit=0.10
    )
    assert better["comparisonResult"] == "shadow_better"
    assert better["divergenceReason"] == "shadow_benefit_higher"


def test_record_actual_rejects_unknown_action(tmp_path):
    scheduler, session = make_scheduler(tmp_path)
    decision = scheduler.observe(session.session_id, state(0.10))
    with pytest.raises(shadow_scheduler.ShadowSchedulingError):
        scheduler.record_actual(decision["decisionId"], actual_action="reboot_everything")


def test_sampling_is_deterministic_and_zero_rate_skips(tmp_path):
    scheduler, session = make_scheduler(tmp_path, sample_rate=0.0)
    snapshot = state(0.10)
    first = scheduler.observe(session.session_id, snapshot)
    second = scheduler.observe(session.session_id, snapshot)
    assert first["sampled"] is False
    assert second["sampled"] is False
    assert first["sampleValue"] == second["sampleValue"]
    assert first["executed"] is False
    assert scheduler.shadow.get_decisions(session.session_id) == []


def test_report_counts_only_compared_decisions(tmp_path):
    scheduler, session = make_scheduler(tmp_path)
    decisions = [scheduler.observe(session.session_id, state(0.10)) for _ in range(3)]
    scheduler.record_actual(decisions[0]["decisionId"], actual_action="hold")
    scheduler.record_actual(decisions[1]["decisionId"], actual_action="switch_to_video")

    report = scheduler.report(session.session_id)
    assert report["totalComparisons"] == 2
    assert report["matchCount"] == 1
    assert report["divergenceCount"] == 1
    assert report["shadowPerformance"]["awaitingActual"] == 1
    # (0.5 未确认 + 0.5 未确认 + 1.0 已确认) / 3
    assert report["shadowPerformance"]["meanConfidence"] == pytest.approx(0.6667, abs=1e-3)
    assert any("debounce_not_confirmed" in r for r in report["commonDivergenceReasons"])
    assert report["exampleDivergences"][0]["divergenceReason"] == "debounce_not_confirmed"
    assert report["exampleDivergences"][0]["confidenceBasis"] == "debounce_pending"
    # 没有收益样本就不要编造预测误差
    assert "meanPredictionError" not in report["shadowPerformance"]
    assert any("还没有对应的实际决策" in r for r in report["recommendations"])


def test_report_without_decisions_has_no_fake_numbers(tmp_path):
    scheduler, session = make_scheduler(tmp_path)
    report = scheduler.report(session.session_id)
    assert report["totalComparisons"] == 0
    assert report["shadowPerformance"]["meanConfidence"] is None
    assert report["divergencePatterns"] == {}
    assert report["recommendations"] == ["样本不足或完全一致，暂无可执行结论"]


def test_observe_requires_running_session(tmp_path):
    scheduler, session = make_scheduler(tmp_path)
    scheduler.shadow.complete_session(session.session_id)
    with pytest.raises(shadow_scheduler.ShadowSchedulingError):
        scheduler.observe(session.session_id, state(0.10))


def test_observe_autostarts_new_session(tmp_path):
    """影子会话不需要单独 start：第一次观测即开始，避免半接线。"""
    scheduler, _ = make_scheduler(tmp_path)
    shadow = shadow_mode.ShadowMode(str(tmp_path / "shadow_mode.db"))
    session = shadow.create_session(
        policy_id="load-test",
        baseline_policy_id=None,
        start_time="2026-01-01T00:00:00Z",
        end_time="2026-01-02T00:00:00Z",
    )
    assert session.status.value == "not_started"

    decision = scheduler.observe(session.session_id, state(0.10))
    assert decision["sampled"] is True
    assert shadow.get_session(session.session_id).status.value == "running"


def test_observe_unknown_session_raises(tmp_path):
    scheduler, _ = make_scheduler(tmp_path)
    with pytest.raises(shadow_scheduler.ShadowSchedulingError):
        scheduler.observe("shadow-missing", state(0.10))


def test_shadow_never_executes_cluster_operations(tmp_path, monkeypatch):
    """影子调度不允许出现任何执行路径。"""
    import subprocess

    def explode(*args, **kwargs):  # pragma: no cover - guard
        raise AssertionError("shadow mode must not run commands")

    monkeypatch.setattr(subprocess, "run", explode)
    monkeypatch.setattr(subprocess, "Popen", explode)

    scheduler, session = make_scheduler(tmp_path)
    decision = scheduler.observe(session.session_id, state(0.10))
    assert decision["executed"] is False
    stored = scheduler.shadow.get_decision(decision["decisionId"])
    assert stored.to_dict()["executed"] is False
