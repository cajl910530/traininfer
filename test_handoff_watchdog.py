#!/usr/bin/env python3
"""Unit tests for the tidal handoff watchdog.

The watchdog must never report "healthy" when it could not read the CronJob or
the handoff history — that was the failure mode it was written to remove.
"""

from __future__ import annotations

import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent / "console"))

import handoff_watchdog  # noqa: E402

NOW = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)


class FakeOperation:
    def __init__(self, phase, *, started_at=None, deadline=None, error=None, target="video"):
        self.operation_id = f"op-{phase.lower()}"
        self.pool_id = "default"
        self.phase = types.SimpleNamespace(value=phase)
        self.target = target
        self.started_at = started_at or (NOW - timedelta(minutes=5)).isoformat()
        self.deadline = deadline or (NOW + timedelta(hours=1)).isoformat()
        self.last_error = error


def install(monkeypatch, *, cronjob, state, operations, alerts=None, sampler_db="fresh"):
    scheduler = types.ModuleType("tidal_scheduler")
    scheduler.get_cronjob_status = lambda: cronjob
    scheduler.get_tidal_state = lambda: state
    monkeypatch.setitem(sys.modules, "tidal_scheduler", scheduler)

    if sampler_db == "fresh":
        sampler_db = _fresh_sampler_db(monkeypatch)
    elif sampler_db is not None:
        monkeypatch.setenv("TRAININFER_DATA_DIR", str(sampler_db))

    executor_module = types.ModuleType("handoff_executor")

    class FakeExecutor:
        def get_operations(self, pool_id=None, night=None):
            return operations

    executor_module.get_handoff_executor = lambda: FakeExecutor()
    monkeypatch.setitem(sys.modules, "handoff_executor", executor_module)

    if alerts is not None:
        monitoring = types.ModuleType("monitoring_alerts")

        class AlertSeverity(str, __import__("enum").Enum):
            info = "info"
            warning = "warning"
            error = "error"
            critical = "critical"

        monitoring.AlertSeverity = AlertSeverity
        monitoring.get_monitoring_alerts = lambda: alerts
        monkeypatch.setitem(sys.modules, "monitoring_alerts", monitoring)


def _fresh_sampler_db(monkeypatch):
    """A data dir whose newest GPU sample is one minute old."""
    import sqlite3
    import tempfile

    data_dir = Path(tempfile.mkdtemp(prefix="watchdog-"))
    with sqlite3.connect(str(data_dir / "device_sampler.db")) as conn:
        conn.execute(
            "CREATE TABLE device_samples (sample_id TEXT PRIMARY KEY, sample_at TEXT)"
        )
        conn.execute(
            "INSERT INTO device_samples VALUES ('s1', ?)",
            ((NOW - timedelta(minutes=1)).isoformat().replace("+00:00", "Z"),),
        )
        conn.commit()
    monkeypatch.setenv("TRAININFER_DATA_DIR", str(data_dir))
    return data_dir


def healthy_cronjob():
    return {
        "name": "sdmai-tidal",
        "status": "OK",
        "suspend": False,
        "lastScheduleTime": (NOW - timedelta(minutes=1)).isoformat(),
    }


def names(report):
    return {finding["name"] for finding in report["findings"]}


def test_healthy_loop_reports_ok(monkeypatch):
    install(
        monkeypatch,
        cronjob=healthy_cronjob(),
        state={"status_match": True, "current_workload": "video"},
        operations=[],
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert report["status"] == "ok"
    assert report["findings"] == []


def test_suspended_cronjob_is_critical(monkeypatch):
    cronjob = healthy_cronjob()
    cronjob["suspend"] = True
    install(monkeypatch, cronjob=cronjob, state={"status_match": True}, operations=[])
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert "tidal_cronjob_suspended" in names(report)
    assert any(f["severity"] == "critical" for f in report["findings"])


def test_missed_schedule_is_reported(monkeypatch):
    cronjob = healthy_cronjob()
    cronjob["lastScheduleTime"] = (NOW - timedelta(minutes=45)).isoformat()
    install(monkeypatch, cronjob=cronjob, state={"status_match": True}, operations=[])
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert "tidal_cronjob_missed_schedule" in names(report)


def test_unreadable_cronjob_is_not_healthy(monkeypatch):
    install(
        monkeypatch,
        cronjob={"name": "sdmai-tidal", "status": "NOT_CONFIGURED"},
        state={"status_match": True},
        operations=[],
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert report["status"] == "findings"
    assert "tidal_cronjob_status_unknown" in names(report)
    assert report["sources"]["cronjob"] == "NOT_CONFIGURED"


def test_failed_and_blocked_operations_raise_findings(monkeypatch):
    install(
        monkeypatch,
        cronjob=healthy_cronjob(),
        state={"status_match": True},
        operations=[
            FakeOperation("FAILED", error="verify failed"),
            FakeOperation("BLOCKED", error="gpu still busy"),
        ],
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert {"tidal_handoff_failed", "tidal_handoff_blocked"} <= names(report)


def test_overdue_operation_is_reported(monkeypatch):
    install(
        monkeypatch,
        cronjob=healthy_cronjob(),
        state={"status_match": True},
        operations=[FakeOperation("DRAIN", deadline=(NOW - timedelta(minutes=30)).isoformat())],
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert "tidal_handoff_overdue" in names(report)


def test_state_mismatch_is_reported(monkeypatch):
    install(
        monkeypatch,
        cronjob=healthy_cronjob(),
        state={"status_match": False, "current_workload": "text", "expected_target": "sdmai-wan22"},
        operations=[],
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert "tidal_state_mismatch" in names(report)


def test_alerts_are_raised_when_requested(monkeypatch):
    created = []

    class FakeMonitoring:
        def create_alert(self, **kwargs):
            created.append(kwargs)
            return None, True

    install(
        monkeypatch,
        cronjob={**healthy_cronjob(), "suspend": True},
        state={"status_match": True},
        operations=[],
        alerts=FakeMonitoring(),
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=True)
    assert report["alertsRaised"] == len(report["findings"])
    assert created and created[0]["name"] == "tidal_cronjob_suspended"
    assert created[0]["labels"]["source"] == "handoff_watchdog"


def test_alert_failure_does_not_break_evaluation(monkeypatch):
    class BrokenMonitoring:
        def create_alert(self, **kwargs):
            raise RuntimeError("alert store down")

    install(
        monkeypatch,
        cronjob={**healthy_cronjob(), "suspend": True},
        state={"status_match": True},
        operations=[],
        alerts=BrokenMonitoring(),
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=True)
    assert report["alertsRaised"] == 0
    assert "alertError" in report
    assert report["findings"]


def test_missing_sampler_is_critical(monkeypatch, tmp_path):
    install(
        monkeypatch,
        cronjob=healthy_cronjob(),
        state={"status_match": True},
        operations=[],
        sampler_db=tmp_path / "empty-data-dir",
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert "gpu_sampler_missing" in names(report)
    assert any(f["severity"] == "critical" for f in report["findings"])


def test_empty_sampler_db_is_critical(monkeypatch, tmp_path):
    import sqlite3

    (tmp_path / "device_sampler.db").parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(str(tmp_path / "device_sampler.db")) as conn:
        conn.execute("CREATE TABLE device_samples (sample_id TEXT PRIMARY KEY, sample_at TEXT)")
        conn.commit()
    install(
        monkeypatch,
        cronjob=healthy_cronjob(),
        state={"status_match": True},
        operations=[],
        sampler_db=tmp_path,
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert "gpu_sampler_no_samples" in names(report)


def test_stale_sampler_is_critical(monkeypatch, tmp_path):
    import sqlite3

    with sqlite3.connect(str(tmp_path / "device_sampler.db")) as conn:
        conn.execute("CREATE TABLE device_samples (sample_id TEXT PRIMARY KEY, sample_at TEXT)")
        conn.execute(
            "INSERT INTO device_samples VALUES ('s1', ?)",
            ((NOW - timedelta(hours=3)).isoformat().replace("+00:00", "Z"),),
        )
        conn.commit()
    install(
        monkeypatch,
        cronjob=healthy_cronjob(),
        state={"status_match": True},
        operations=[],
        sampler_db=tmp_path,
    )
    report = handoff_watchdog.evaluate(now=NOW, raise_alerts=False)
    assert "gpu_sampler_stale" in names(report)
