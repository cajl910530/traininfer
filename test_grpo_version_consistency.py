#!/usr/bin/env python3
"""Tests for P5-3: per-step weight version consistency.

The rule being pinned: a step is only "consistent" when sampling, training and
inference versions are all present and identical. Missing evidence must show up
as unknown, never as a pass.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import grpo_trajectory  # noqa: E402


def make_run(tmp_path: Path):
    traj = grpo_trajectory.GRPOTrajectory(tmp_path / "grpo.db")
    traj.create_run(
        run_id="run-1",
        session_id="train-session-001",
        model_name="qwen2.5-7b",
        base_model_version="v0",
        training_version="t1",
        total_steps=50,
    )
    return traj


def test_consistent_step_is_recorded_as_consistent(tmp_path):
    traj = make_run(tmp_path)
    result = traj.record_step(
        "run-1",
        1,
        reward=0.7,
        sampling_version="w1",
        training_version="w1",
        inference_version="w1",
        weight_sync_seconds=12.5,
    )
    assert result["versionConsistent"] is True

    report = traj.version_consistency_report("run-1")
    assert report["status"] == "ok"
    assert report["consistentSteps"] == 1
    assert report["inconsistentSteps"] == 0
    assert report["consistencyRate"] == pytest.approx(1.0)
    assert report["verdict"] == "ALL_STEPS_CONSISTENT"
    assert report["weightSyncMeanSeconds"] == pytest.approx(12.5)


def test_drift_step_is_flagged_with_the_triple(tmp_path):
    traj = make_run(tmp_path)
    traj.record_step(
        "run-1",
        1,
        sampling_version="w1",
        training_version="w2",
        inference_version="w1",
    )

    report = traj.version_consistency_report("run-1")
    assert report["inconsistentSteps"] == 1
    assert report["verdict"] == "VERSION_DRIFT_DETECTED"
    assert report["mismatches"][0] == {
        "step": 1,
        "samplingVersion": "w1",
        "trainingVersion": "w2",
        "inferenceVersion": "w1",
    }


def test_missing_versions_stay_unknown(tmp_path):
    traj = make_run(tmp_path)
    result = traj.record_step("run-1", 1, reward=0.4)
    assert result["versionConsistent"] is None

    partial = traj.record_step("run-1", 2, sampling_version="w1")
    assert partial["versionConsistent"] is None

    report = traj.version_consistency_report("run-1")
    assert report["unknownSteps"] == 2
    assert report["consistentSteps"] == 0
    assert report["judgedSteps"] == 0
    # 全未知时必须给 null，不能给 0.0 —— 0% 一致是一个结论，而这里没有数据
    assert report["consistencyRate"] is None
    assert report["status"] == "partial_evidence"
    assert report["verdict"] == "EVIDENCE_INCOMPLETE"
    # 没有同步耗时就返回 None，而不是 0
    assert report["weightSyncP95Seconds"] is None


def test_report_without_steps_is_explicit(tmp_path):
    traj = make_run(tmp_path)
    report = traj.version_consistency_report("run-1")
    assert report["status"] == "no_steps"
    assert report["totalSteps"] == 0
    assert report["judgedSteps"] == 0
    assert report["consistencyRate"] is None


def test_legacy_database_is_migrated(tmp_path):
    """升级前建的库没有版本列，必须自动补齐而不是报错。"""
    db = tmp_path / "grpo.db"
    with sqlite3.connect(db) as conn:
        conn.execute(
            """
            CREATE TABLE trajectory_steps (
                step_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                step INTEGER NOT NULL,
                timestamp TEXT NOT NULL,
                loss REAL, reward REAL, entropy REAL, kl_divergence REAL,
                gradient_norm REAL, learning_rate REAL, batch_size INTEGER,
                generation_stats TEXT, metadata TEXT
            )
            """
        )
        conn.execute(
            "INSERT INTO trajectory_steps (step_id, run_id, step, timestamp, reward) "
            "VALUES ('legacy', 'run-old', 1, '2026-01-01T00:00:00+00:00', 0.5)"
        )
        conn.commit()

    traj = grpo_trajectory.GRPOTrajectory(db)
    with sqlite3.connect(db) as conn:
        columns = {
            row[1] for row in conn.execute("PRAGMA table_info(trajectory_steps)").fetchall()
        }
    assert {"sampling_version", "training_version", "inference_version"} <= columns

    report = traj.version_consistency_report("run-old")
    assert report["totalSteps"] == 1
    assert report["unknownSteps"] == 1


def test_weight_sync_p95_uses_recorded_samples(tmp_path):
    traj = make_run(tmp_path)
    for step, sync in enumerate([4.0, 8.0, 8.0, 16.0], start=1):
        traj.record_step(
            "run-1",
            step,
            sampling_version="w1",
            training_version="w1",
            inference_version="w1",
            weight_sync_seconds=sync,
        )
    report = traj.version_consistency_report("run-1")
    assert report["totalSteps"] == 4
    assert report["weightSyncP95Seconds"] == pytest.approx(16.0)
    assert report["weightSyncMeanSeconds"] == pytest.approx(9.0)
