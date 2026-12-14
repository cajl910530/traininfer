#!/usr/bin/env python3
"""Tests for P5-2: three-mode GRPO experiment harness.

Focus: unmeasured metrics must not become numbers, and cost/tokens-per-GPU-second
are refused when their inputs are missing.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import grpo_mode_experiment as gme  # noqa: E402


def make(tmp_path: Path) -> gme.ModeExperiment:
    return gme.ModeExperiment(tmp_path / "grpo_modes.db")


def test_invalid_mode_rejected(tmp_path):
    exp = make(tmp_path)
    with pytest.raises(ValueError):
        exp.create_run("teleport_weights")


def test_step_metrics_are_stored_verbatim(tmp_path):
    exp = make(tmp_path)
    run_id = exp.create_run("same_card_alternating", gpu_count=1, card_hour_rate=3.0)["runId"]
    exp.record_step(run_id, 1, rolloutSeconds=12.5, trainSeconds=30.0, rewardMean=0.61)

    steps = exp.get_steps(run_id)
    assert steps[0]["rolloutSeconds"] == pytest.approx(12.5)
    assert steps[0]["trainSeconds"] == pytest.approx(30.0)
    # 未采集的指标保持 None，不补 0
    assert steps[0]["weightSyncSeconds"] is None
    assert steps[0]["sleepWakeSeconds"] is None
    assert steps[0]["peakGpuMemoryGb"] is None


def test_unknown_metric_rejected(tmp_path):
    exp = make(tmp_path)
    run_id = exp.create_run("disk_weight_update")["runId"]
    with pytest.raises(ValueError):
        exp.record_step(run_id, 1, rolloutTime=5)


def test_summary_withholds_tokens_and_cost_without_measurements(tmp_path):
    exp = make(tmp_path)
    run_id = exp.create_run(
        "disk_weight_update", gpu_count=1, card_hour_rate=3.0
    )["runId"]
    exp.record_step(run_id, 1, rolloutSeconds=10.0, trainSeconds=20.0, rewardMean=0.5)

    summary = exp.summarize_run(run_id)
    assert summary["stepCount"] == 1
    assert summary["stageTimes"]["rolloutSeconds"]["mean"] == pytest.approx(10.0)
    assert summary["tokensPerGpuSecond"] is None
    assert summary["tokensPerGpuSecondMissing"] == ["tokens", "gpuSeconds"]
    assert summary["costPerStepCny"] is None
    assert "gpuSeconds" in summary["costPerStepMissing"]


def test_tokens_per_gpu_second_and_cost_from_measured_values(tmp_path):
    exp = make(tmp_path)
    run_id = exp.create_run(
        "split_card", gpu_count=2, card_hour_rate=3.6
    )["runId"]
    for step in (1, 2):
        exp.record_step(
            run_id,
            step,
            tokens=1000.0,
            gpuSeconds=100.0,
            rewardMean=0.6 + 0.01 * step,
        )

    summary = exp.summarize_run(run_id)
    assert summary["tokensPerGpuSecond"] == pytest.approx(10.0)
    # 200 GPU秒 / 3600 * 3.6 * 2 卡 / 2 步 = 0.2
    assert summary["costPerStepCny"] == pytest.approx(0.2, abs=1e-6)
    assert summary["policyVersionConsistent"] is None


def test_policy_version_drift_is_visible(tmp_path):
    exp = make(tmp_path)
    run_id = exp.create_run("same_card_alternating")["runId"]
    exp.record_step(run_id, 1, policyVersion="v1")
    exp.record_step(run_id, 2, policyVersion="v2")
    summary = exp.summarize_run(run_id)
    assert summary["policyVersions"] == ["v1", "v2"]
    assert summary["policyVersionConsistent"] is False


def test_compare_requires_two_modes(tmp_path):
    exp = make(tmp_path)
    a = exp.create_run("split_card")["runId"]
    b = exp.create_run("split_card")["runId"]
    with pytest.raises(ValueError):
        exp.compare_modes([a, b])


def test_compare_ranks_on_measured_reward(tmp_path):
    exp = make(tmp_path)
    baseline = exp.create_run("disk_weight_update", gpu_count=1, card_hour_rate=3.0)["runId"]
    split = exp.create_run("split_card", gpu_count=2, card_hour_rate=3.0)["runId"]
    exp.record_step(baseline, 1, rewardMean=0.40, tokens=800.0, gpuSeconds=120.0)
    exp.record_step(split, 1, rewardMean=0.55, tokens=900.0, gpuSeconds=100.0)

    result = exp.compare_modes([baseline, split])
    assert result["status"] == "ok"
    assert result["best"]["mode"] == "split_card"
    assert result["comparison"]["rewardMeanDelta"]["best"] == "split_card"
    assert result["comparison"]["tokensPerGpuSecondDelta"]["values"]["split_card"] == pytest.approx(9.0)


def test_compare_flags_missing_evidence(tmp_path):
    exp = make(tmp_path)
    baseline = exp.create_run("disk_weight_update", card_hour_rate=3.0)["runId"]
    split = exp.create_run("split_card")["runId"]
    exp.record_step(baseline, 1, rewardMean=0.4)
    exp.record_step(split, 1, rewardMean=0.5)

    result = exp.compare_modes([baseline, split])
    assert result["status"] == "partial_evidence"
    assert any("tokens" in note for note in result["notes"])
    assert any("cost per step" in note for note in result["notes"])


def test_empty_run_summary_has_no_numbers(tmp_path):
    exp = make(tmp_path)
    run_id = exp.create_run("split_card")["runId"]
    summary = exp.summarize_run(run_id)
    assert summary["stepCount"] == 0
    assert summary["tokensPerGpuSecond"] is None
    assert summary["costPerStepCny"] is None
    assert summary["rewardMean"] is None


def test_record_step_unknown_run(tmp_path):
    exp = make(tmp_path)
    with pytest.raises(ValueError):
        exp.record_step("nope", 1, rewardMean=0.1)
