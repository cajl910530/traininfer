#!/usr/bin/env python3
"""Tests for P4-6: historical replay must run the real replay engine.

Previously ``historical_replay`` could only import events and score decision
similarity with hardcoded weights. These tests pin the behaviour that matters:
no measured switch cost or no traffic means no simulation result at all.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import historical_replay  # noqa: E402


def make_replay(tmp_path: Path):
    replay = historical_replay.HistoricalReplay(tmp_path / "replay.db")
    replay.create_replay_session("s1", "night", "test")
    replay.start_replay("s1")
    return replay


def video_events(count: int = 8, duration: float = 900.0) -> list:
    return [
        {
            "eventId": f"v{i}",
            "eventType": "video_job",
            "jobId": f"job-{i}",
            "arrivalSeconds": 3600 * (i + 1),
            "durationSeconds": duration,
        }
        for i in range(count)
    ]


def text_demand_events(minutes: int = 1440, value: float = 0.2) -> list:
    return [
        {"eventId": f"t{m}", "eventType": "text_demand", "minute": m, "demand": value}
        for m in range(minutes)
    ]


def test_simulation_refuses_without_events(tmp_path):
    replay = make_replay(tmp_path)
    result = replay.simulate_session("s1", switch_cost_seconds=120.0)
    assert result["status"] == "insufficient_events"
    assert "text_demand" in result["missing"]
    assert "results" not in result


def test_simulation_refuses_without_measured_switch_cost(tmp_path):
    replay = make_replay(tmp_path)
    replay.import_events("s1", video_events() + text_demand_events())
    result = replay.simulate_session("s1")
    assert result["status"] == "insufficient_events"
    assert "switch_cost_seconds" in result["missing"]
    # 拒绝出结论时不能给出任何看起来像结论的数字
    assert "comparison" not in result
    assert replay.get_simulation("s1") is None


def test_simulation_produces_comparable_results(tmp_path):
    replay = make_replay(tmp_path)
    replay.import_events("s1", video_events() + text_demand_events())

    result = replay.simulate_session("s1", switch_cost_seconds=180.0, card_hour_rate=3.5)
    assert result["status"] == "ok"
    assert set(result["results"]) == {"fixed_window_07_22", "threshold_0.30_0.75"}
    assert result["best"] in result["results"]
    assert result["comparison"]["note"].startswith("所有策略跑在完全相同的输入上")

    fixed = result["results"]["fixed_window_07_22"]
    adaptive = result["results"]["threshold_0.30_0.75"]
    for row in (fixed, adaptive):
        assert row["switchCount"] >= 0
        assert row["videoCompleted"] >= 0
        assert row["textAvailabilityPct"] is not None

    stored = replay.get_simulation("s1")
    assert stored is not None
    assert stored["results"] == result["results"]


def test_malformed_events_are_reported_not_dropped_silently(tmp_path):
    replay = make_replay(tmp_path)
    replay.import_events(
        "s1",
        [{"eventId": "bad", "eventType": "video_job", "jobId": "x"}]
        + text_demand_events(60),
    )
    result = replay.simulate_session("s1", switch_cost_seconds=120.0)
    assert result["status"] == "insufficient_events"
    assert any(item.startswith("video_job[") for item in result["missing"])


def test_unknown_policy_kind_rejected(tmp_path):
    replay = make_replay(tmp_path)
    replay.import_events("s1", video_events() + text_demand_events())
    with pytest.raises(ValueError):
        replay.simulate_session(
            "s1", switch_cost_seconds=120.0, policies={"only_one": "fixed"}
        )


def test_simulate_unknown_session_raises(tmp_path):
    replay = make_replay(tmp_path)
    with pytest.raises(ValueError):
        replay.simulate_session("missing", switch_cost_seconds=120.0)
