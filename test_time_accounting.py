#!/usr/bin/env python3
"""Tests for GPU time accounting.

The point of these tests is that unattributable time stays visible and that a
missing sampler never turns into a plausible-looking number.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import device_sampler  # noqa: E402
import time_accounting  # noqa: E402


def seed_samples(db_path: Path, rows):
    """rows: list of (sample_at, owner, metadata)."""
    sampler = device_sampler.DeviceSampler(str(db_path))
    for index, (at, owner, metadata) in enumerate(rows):
        sampler.record_sample(
            device_sampler.DeviceSample(
                sample_id=f"s{index}",
                device_uuid="GPU-a",
                node_uid="node-a",
                sample_at=at,
                collector_id="test",
                busy_pct=50.0,
                memory_bytes=1024,
                power_w=100.0,
                temperature_c=60.0,
                owner=owner,
                quality="good",
                metadata=metadata or {},
            )
        )


def seed_events(db_path: Path, events):
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS handoff_events (
                operation_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                event_hash TEXT NOT NULL,
                event_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (operation_id, seq)
            )
            """
        )
        for index, event in enumerate(events):
            conn.execute(
                "INSERT INTO handoff_events VALUES (?, ?, ?, ?, ?)",
                ("op-1", index + 1, f"h{index}", json.dumps(event), event["at"]),
            )
        conn.commit()


def test_no_samples_reports_no_samples(tmp_path):
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path)
    assert result["status"] == "no_samples"
    assert result["hours"] is None
    assert result["sampleCount"] == 0


def test_owner_hours_are_measured_from_intervals(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-13T00:00:00Z", "text", {"poolId": "pool-a"}),
            ("2026-12-13T00:04:00Z", "video", {"poolId": "pool-a"}),
            ("2026-12-13T00:08:00Z", "idle", {"poolId": "pool-a"}),
        ],
    )
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path, pool_id="pool-a")
    assert result["status"] == "ok"
    assert result["hours"]["text"] == pytest.approx(4 / 60, abs=1e-4)
    assert result["hours"]["video"] == pytest.approx(4 / 60, abs=1e-4)
    assert result["classes"]["running"] == pytest.approx(8 / 60, abs=1e-4)
    assert result["classes"]["idle"] == 0.0


def test_last_sample_of_window_is_not_attributed(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [("2026-12-13T00:00:00Z", "text", None)],
    )
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path)
    assert result["hours"]["text"] == 0.0
    assert result["sampleCount"] == 1


def test_long_gap_is_capped(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-13T00:00:00Z", "text", None),
            ("2026-12-13T05:00:00Z", "text", None),
        ],
    )
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path)
    assert result["gapsOverCap"] == 1
    assert result["hours"]["text"] == pytest.approx(
        time_accounting.MAX_GAP_SECONDS / 3600.0, abs=1e-4
    )


def test_unknown_time_is_reported_with_reason(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-13T00:00:00Z", "unknown", {"ownerReason": "cluster state unreadable"}),
            ("2026-12-13T00:04:00Z", "idle", None),
        ],
    )
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path)
    assert result["classes"]["unattributable"] == pytest.approx(4 / 60, abs=1e-4)
    assert result["unknownReasons"]["cluster state unreadable"] == pytest.approx(
        4 / 60, abs=1e-4
    )


def test_pool_filter_excludes_other_pools(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-13T00:00:00Z", "text", {"poolId": "pool-a"}),
            ("2026-12-13T00:04:00Z", "text", {"poolId": "pool-b"}),
        ],
    )
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path, pool_id="pool-a")
    assert result["sampleCount"] == 1
    assert result["hours"]["text"] == 0.0


def test_transition_divergence_is_reported(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-13T00:00:00Z", "transition", None),
            ("2026-12-13T00:04:00Z", "text", None),
        ],
    )
    seed_events(
        tmp_path / "handoff_executor.db",
        [
            {
                "operationId": "op-1",
                "seq": 1,
                "poolId": "pool-a",
                "phase": "DRAIN",
                "at": "2026-12-13T00:01:00Z",
                "durationMs": 120000,
            }
        ],
    )
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path)
    assert result["handoffPhases"]["totalSeconds"] == 120.0
    # 240s measured from telemetry vs 120s recorded by the state machine.
    assert result["transitionDivergenceSeconds"] == pytest.approx(120.0, abs=0.5)


def test_missing_handoff_db_is_explicit(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-13T00:00:00Z", "text", None),
            ("2026-12-13T00:01:00Z", "text", None),
        ],
    )
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path)
    assert result["handoffPhases"]["available"] is False
    assert result["transitionDivergenceSeconds"] is None


def test_samples_outside_window_are_ignored(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-12T23:50:00Z", "text", None),
            ("2026-12-14T00:10:00Z", "text", None),
        ],
    )
    result = time_accounting.daily_breakdown("2026-12-13", tmp_path)
    assert result["status"] == "no_samples"


def test_timeline_segments_follow_samples(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-13T00:00:00Z", "text", None),
            ("2026-12-13T00:04:00Z", "video", None),
            ("2026-12-13T00:08:00Z", "idle", None),
        ],
    )
    result = time_accounting.timeline("2026-12-13", tmp_path)
    assert result["status"] == "ok"
    assert [s["owner"] for s in result["segments"]] == ["text", "video"]
    assert result["segments"][0]["durationSeconds"] == 240.0
    assert all(s["capped"] is False for s in result["segments"])


def test_timeline_marks_capped_gaps(tmp_path):
    seed_samples(
        tmp_path / "device_sampler.db",
        [
            ("2026-12-13T00:00:00Z", "text", None),
            ("2026-12-13T02:00:00Z", "text", None),
        ],
    )
    result = time_accounting.timeline("2026-12-13", tmp_path)
    assert result["segments"][0]["capped"] is True
    assert result["segments"][0]["durationSeconds"] == time_accounting.MAX_GAP_SECONDS


def test_timeline_without_samples_is_empty(tmp_path):
    result = time_accounting.timeline("2026-12-13", tmp_path)
    assert result["status"] == "no_samples"
    assert result["segments"] == []
