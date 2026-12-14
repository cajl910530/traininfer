"""Tests for the debouncer, run-time predictor, deadline admission and switch timing."""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import deadline_admission as da  # noqa: E402
import handoff_timing as ht  # noqa: E402
import run_time_predictor as rp  # noqa: E402
import switch_debounce as sd  # noqa: E402

NOW = datetime(2026, 12, 15, 2, 0, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Debouncer
# ---------------------------------------------------------------------------
def make(db_path=None, **cfg):
    return sd.SwitchDebouncer(sd.DebounceConfig(**cfg), db_path)


def observe(deb, util, **kw):
    kw.setdefault("sampled_at", NOW)
    kw.setdefault("switch_cost_seconds", 200.0)
    return deb.observe("pool-a", util, now=NOW, **kw)


def test_low_load_needs_consecutive_windows(tmp_path):
    deb = make(tmp_path / "d.db")
    assert observe(deb, 0.1)["reason"] == "insufficient_confirmation"
    assert observe(deb, 0.1)["reason"] == "insufficient_confirmation"
    assert observe(deb, 0.1)["action"] == "switch_to_video"


def test_middle_band_resets_the_counter(tmp_path):
    deb = make(tmp_path / "d.db")
    observe(deb, 0.1)
    observe(deb, 0.1)
    assert observe(deb, 0.5)["reason"] == "insufficient_confirmation"
    # Counter was reset by the middle reading, so one more low window is not enough.
    assert observe(deb, 0.1)["action"] == "hold"


def test_emergency_bypasses_debounce(tmp_path):
    deb = make(tmp_path / "d.db")
    result = observe(deb, 0.95, current_workload="video")
    assert result["action"] == "switch_to_text"
    assert result["reason"] == "emergency_release"


def test_stale_observation_holds_and_resets(tmp_path):
    deb = make(tmp_path / "d.db")
    observe(deb, 0.1)
    stale = NOW - timedelta(seconds=600)
    result = observe(deb, 0.1, sampled_at=stale)
    assert result["action"] == "hold"
    assert result["reason"] == "stale_observation"


def test_future_timestamp_is_rejected(tmp_path):
    deb = make(tmp_path / "d.db")
    future = NOW + timedelta(seconds=600)
    result = observe(deb, 0.1, sampled_at=future)
    assert result["reason"] == "clock_skew"


def test_unknown_utilization_never_switches(tmp_path):
    deb = make(tmp_path / "d.db")
    result = deb.observe("pool-a", None, now=NOW, switch_cost_seconds=300.0)
    assert result["action"] == "hold"
    assert result["reason"] == "utilization_unknown"


def test_missing_switch_cost_blocks_switch(tmp_path):
    deb = make(tmp_path / "d.db")
    for _ in range(3):
        result = observe(deb, 0.1, switch_cost_seconds=None)
    assert result["action"] == "hold"
    assert result["reason"] == "switch_cost_unknown"


def test_benefit_gate_requires_ratio(tmp_path):
    deb = make(tmp_path / "d.db")
    # Idle 90% of a 3x180s window = 486s recoverable; cost 1000s -> 0.49x.
    for _ in range(3):
        result = observe(deb, 0.1, switch_cost_seconds=1000.0)
    assert result["action"] == "hold"
    assert result["reason"] == "benefit_below_threshold"


def test_cooldown_blocks_immediate_repeat(tmp_path):
    deb = make(tmp_path / "d.db")
    deb.record_switch("pool-a", at=NOW - timedelta(seconds=300))
    for _ in range(3):
        result = observe(deb, 0.1)
    assert result["action"] == "hold"
    assert result["reason"] in ("min_run_time", "cooldown")


def test_state_survives_a_restart(tmp_path):
    db = tmp_path / "d.db"
    first = make(db)
    observe(first, 0.1)
    observe(first, 0.1)
    second = make(db)
    assert observe(second, 0.1)["action"] == "switch_to_video"


def test_switch_cost_helper_returns_none_without_history(tmp_path):
    assert sd.switch_cost_seconds(tmp_path / "missing.db") is None


# ---------------------------------------------------------------------------
# Run-time predictor
# ---------------------------------------------------------------------------
def add_sample(db, work_id, seconds, **features):
    rp.record_runtime_sample(work_id, "video", features, seconds, db)


def test_no_history_is_reported_not_guessed(tmp_path):
    result = rp.predict("video", {"frames": 81}, tmp_path / "q.db")
    assert result["status"] == "no_history"
    assert result["p95Seconds"] is None


def test_exact_bucket_p95(tmp_path):
    db = tmp_path / "q.db"
    for i, seconds in enumerate([100, 120, 200, 300, 400]):
        add_sample(db, f"j{i}", seconds, resolution="832x480", frames=81, steps=20)
    result = rp.predict("video", {"resolution": "832x480", "frames": 81, "steps": 20}, db)
    assert result["status"] == "ok"
    assert result["bucketLevel"] == "exact"
    # Linear interpolation: rank 3.8 of 5 -> 380s.
    assert result["p95Seconds"] == pytest.approx(380.0, abs=1)
    assert result["sampleCount"] == 5


def test_bucket_degrades_and_says_so(tmp_path):
    db = tmp_path / "q.db"
    add_sample(db, "a", 100, resolution="832x480", frames=81)
    add_sample(db, "b", 110, resolution="832x480", frames=129)
    add_sample(db, "c", 120, resolution="832x480", frames=81)
    add_sample(db, "d", 130, resolution="832x480", frames=81)
    # Asking for a resolution/frames pair with only one sample forces degradation.
    result = rp.predict("video", {"resolution": "832x480", "frames": 81}, db, min_samples=5)
    assert result["status"] in ("ok", "insufficient_samples")
    if result["status"] == "ok":
        assert result["degraded"] is True


def test_payload_aliases_are_understood():
    features = rp.extract_features({"size": [832, 480], "num_frames": 81, "num_steps": 20})
    assert features["resolution"] == "832x480"
    assert features["frames"] == 81
    assert features["steps"] == 20


def test_zero_duration_sample_rejected(tmp_path):
    with pytest.raises(rp.PredictorError):
        add_sample(tmp_path / "q.db", "x", 0, frames=81)


def test_min_samples_must_be_positive(tmp_path):
    with pytest.raises(rp.PredictorError):
        rp.predict("video", {}, tmp_path / "q.db", min_samples=0)


# ---------------------------------------------------------------------------
# Deadline admission
# ---------------------------------------------------------------------------
def test_admission_without_evidence_defers(tmp_path):
    result = da.estimate_completion(
        "video",
        {"frames": 81},
        queue_db=tmp_path / "q.db",
        handoff_db=tmp_path / "h.db",
        now=NOW,
        deadline_at=(NOW + timedelta(hours=2)).isoformat(),
    )
    assert result["decision"] == "defer"
    assert result["estimatedCompletionSeconds"] is None
    assert {b["component"] for b in result["blockedBy"]} >= {"jobDurationSeconds"}


def test_admission_admits_when_evidence_fits(tmp_path):
    db = tmp_path / "q.db"
    add_sample(db, "j1", 600, frames=81)
    add_sample(db, "j2", 620, frames=81)
    add_sample(db, "j3", 640, frames=81)
    result = da.estimate_completion(
        "video",
        {"frames": 81},
        queue_db=db,
        handoff_db=None,
        handoff_required=False,
        now=NOW,
        deadline_at=(NOW + timedelta(hours=2)).isoformat(),
        safety_margin_seconds=60,
    )
    assert result["decision"] == "admit"
    # p95 of [600, 620, 640] = 638s, plus the 60s declared margin.
    assert result["estimatedCompletionSeconds"] == pytest.approx(698.0, abs=2)
    assert result["slackSeconds"] > 0


def test_admission_rejects_when_over_deadline(tmp_path):
    db = tmp_path / "q.db"
    for i in range(3):
        add_sample(db, f"j{i}", 3000, frames=81)
    result = da.estimate_completion(
        "video",
        {"frames": 81},
        queue_db=db,
        handoff_required=False,
        now=NOW,
        deadline_at=(NOW + timedelta(minutes=10)).isoformat(),
    )
    assert result["decision"] == "reject"


def test_admission_counts_queued_jobs_by_predicted_duration(tmp_path):
    db = tmp_path / "q.db"
    for i in range(3):
        add_sample(db, f"s{i}", 600, frames=81)
    import sqlite3

    with sqlite3.connect(db) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS work_queue (
                work_id TEXT PRIMARY KEY, tenant TEXT, pool_id TEXT, work_type TEXT,
                payload TEXT, priority INTEGER, deadline_at TEXT, submitted_at TEXT,
                accepted_at TEXT, started_at TEXT, completed_at TEXT, status TEXT,
                retry_count INTEGER, max_retries INTEGER, error_message TEXT,
                idempotency_key TEXT
            )
            """
        )
        for i in range(2):
            conn.execute(
                "INSERT INTO work_queue (work_id, pool_id, work_type, payload, priority,"
                " submitted_at, status) VALUES (?, 'pool-a', 'video', ?, 5, ?, 'queued')",
                (f"q{i}", '{"frames": 81}', NOW.isoformat()),
            )
        conn.commit()

    result = da.estimate_completion(
        "video",
        {"frames": 81},
        pool_id="pool-a",
        queue_db=db,
        handoff_required=False,
        now=NOW,
    )
    queue_component = next(c for c in result["components"] if c["name"] == "queueResidualSeconds")
    assert queue_component["seconds"] > 0
    # 2 queued * 638s + own 638s = 1914s
    assert result["estimatedCompletionSeconds"] > 1900


def test_handoff_components_come_from_real_stage_durations(tmp_path):
    import json
    import sqlite3

    hdb = tmp_path / "h.db"
    with sqlite3.connect(hdb) as conn:
        conn.execute("CREATE TABLE handoff_events (seq INTEGER PRIMARY KEY, event_json TEXT)")
        seq = 0
        for op in ("op1", "op2"):
            for phase, ms in (
                ("QUIESCE", 5000),
                ("DRAIN", 20000),
                ("RELEASE", 8000),
                ("START", 60000),
                ("VERIFY", 9000),
                ("OPEN", 3000),
            ):
                seq += 1
                conn.execute(
                    "INSERT INTO handoff_events (seq, event_json) VALUES (?, ?)",
                    (seq, json.dumps({"operationId": op, "phase": phase, "durationMs": ms})),
                )
        conn.commit()

    result = da.estimate_completion(
        "video", {"frames": 81}, queue_db=None, handoff_db=hdb, now=NOW, handoff_required=True
    )
    components = {c["name"]: c for c in result["components"]}
    assert components["releaseSeconds"]["seconds"] == pytest.approx(33.0, abs=0.5)
    assert components["recoverySeconds"]["seconds"] == pytest.approx(72.0, abs=0.5)
    assert components["releaseSeconds"]["source"] == "measured"


# ---------------------------------------------------------------------------
# Dynamic switch timing
# ---------------------------------------------------------------------------
def _seed_stages(hdb, durations):
    import json
    import sqlite3

    with sqlite3.connect(hdb) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS handoff_events (seq INTEGER PRIMARY KEY, event_json TEXT)")
        seq = 0
        for op, stages in enumerate(durations):
            for phase, ms in stages.items():
                seq += 1
                conn.execute(
                    "INSERT INTO handoff_events (seq, event_json) VALUES (?, ?)",
                    (seq, json.dumps({"operationId": f"op{op}", "phase": phase, "durationMs": ms})),
                )
        conn.commit()


def test_switch_time_uses_measured_stage_p99(tmp_path):
    hdb = tmp_path / "h.db"
    stages = {"PREFLIGHT": 2000, "QUIESCE": 4000, "DRAIN": 30000, "RELEASE": 6000,
              "START": 45000, "VERIFY": 5000, "OPEN": 2000}
    _seed_stages(hdb, [stages, stages, stages])
    ready = NOW + timedelta(hours=6)
    result = ht.compute_switch_at(ready, hdb, margin_seconds=120, now=NOW)
    assert result["status"] == "ok"
    assert result["leadTimeSeconds"] == pytest.approx(94.0 + 120.0, abs=1.0)
    assert result["switchAt"] is not None


def test_switch_time_without_history_is_labelled_provisional(tmp_path):
    result = ht.compute_switch_at(NOW + timedelta(hours=6), tmp_path / "none.db", now=NOW)
    assert result["status"] == "no_history"
    assert result["switchAt"] is None
    assert result["provisional"]["label"].startswith("未实测")


def test_late_start_is_flagged(tmp_path):
    hdb = tmp_path / "h.db"
    stages = {p: 60000 for p in ("PREFLIGHT", "QUIESCE", "DRAIN", "RELEASE", "START", "VERIFY", "OPEN")}
    _seed_stages(hdb, [stages])
    result = ht.compute_switch_at(NOW + timedelta(minutes=2), hdb, margin_seconds=60, now=NOW)
    assert result["lateStart"] is True
