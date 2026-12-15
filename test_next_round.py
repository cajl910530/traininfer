"""Tests for the next-round convergence work:

* ``runtime_snapshot``     — real runtime snapshot assembled from measured stores
* ``policy_registry``      — versioned policies with explicit activation only
* ``decision_center``      — legacy policy strategies unified + audit helpers
* ``policy_evaluator`` / ``shadow_scheduler`` / ``historical_replay`` — single
  decision implementation (no second policy engine)
* ``authorized_executor``  — gate-protected execution, single-writer lock,
  audit and restart recovery
* HTTP API integration on a real console subprocess
"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import authorized_executor  # noqa: E402
import benchmark_planner  # noqa: E402
import benchmark_suite  # noqa: E402
import decision_center as dc  # noqa: E402
import historical_replay  # noqa: E402
import perf_profile  # noqa: E402
import policy_evaluator  # noqa: E402
import policy_registry  # noqa: E402
import profiling_store  # noqa: E402
import runtime_snapshot  # noqa: E402
import shadow_mode  # noqa: E402
import shadow_scheduler  # noqa: E402


NOW_0728 = datetime(2026, 12, 14, 23, 28, tzinfo=timezone.utc)  # 07:28 Asia/Shanghai

WORKLOADS = [
    {
        "name": "qwen-online", "type": "inference", "priority": "critical",
        "availability": {"start": "08:00", "end": "23:00"},
        "sla": {"ttft_p99_ms": 1000, "success_rate": 0.999},
    },
    {"name": "wan-video", "type": "video", "priority": "normal"},
    {"name": "grpo-training", "type": "training", "priority": "low", "preemptible": True},
]

SWITCH_HISTORY = {
    "job_predictions": {
        "job-1": {
            "status": "ok", "p95Seconds": 1700.0, "sampleCount": 20, "confidence": 0.8,
        }
    },
    "release": {"seconds": 120.0, "samples": 10},
    "startup": {"seconds": 60.0, "samples": 10},
    "recovery": {"seconds": 90.0, "samples": 10},
}


def decision_snapshot(pool_id="pool-a", snapshot_id="snap-test-1", job_id="job-1"):
    return {
        "pool_id": pool_id,
        "snapshot_id": snapshot_id,
        "current_workload": "wan-video",
        "available_devices": ["gpu-0", "gpu-1"],
        "pending_jobs": [{"work_id": job_id, "work_type": "wan-video", "priority": 2}],
    }


def production_decision(pool_id="pool-a", snapshot_id="snap-test-1", job_id="job-1"):
    return dc.evaluate(
        decision_snapshot(pool_id, snapshot_id, job_id),
        WORKLOADS,
        {"optimization": "minimize_cost"},
        SWITCH_HISTORY,
        now=NOW_0728,
        mode="production",
        policy_id="smart-tide",
        policy_version="v1",
    )


def make_active_policy(tmp_path, policy_id="smart-tide", version="v1", config=None):
    registry = policy_registry.PolicyRegistry(tmp_path / "policy_registry.db")
    record = registry.register(
        policy_id, version, config or {"safety_margin_seconds": 300}, created_by="ops"
    )
    registry.activate(policy_id, version, confirm=True, activated_by="ops")
    return registry, record


# ---------------------------------------------------------------------------
# runtime_snapshot
# ---------------------------------------------------------------------------

def test_snapshot_reports_missing_without_faking_values(tmp_path):
    snap = runtime_snapshot.build_runtime_snapshot("pool-empty", tmp_path, now=NOW_0728)
    assert snap["pool_id"] == "pool-empty"
    assert snap["current_workload"] is None
    assert snap["available_devices"] == []
    assert snap["gpu_count"] is None
    assert snap["pending_jobs"] == []
    assert snap["running_jobs"] == []
    assert snap["gpu_usage"] is None
    for expected in (
        "queue.db", "available_devices", "handoff_executor.db",
        "device_sampler.db", "profiling.db",
    ):
        assert expected in snap["missing_fields"], expected
    assert snap["sources"]["queue"]["exists"] is False


def _write_runtime_fixtures(tmp_path, now=NOW_0728):
    now_iso = now.isoformat().replace("+00:00", "Z")
    fresh_iso = (now - timedelta(seconds=10)).isoformat().replace("+00:00", "Z")
    stale_iso = (now - timedelta(hours=2)).isoformat().replace("+00:00", "Z")

    with sqlite3.connect(tmp_path / "queue.db") as conn:
        conn.execute(
            """CREATE TABLE work_queue (
                work_id TEXT PRIMARY KEY, tenant TEXT, pool_id TEXT, work_type TEXT,
                payload TEXT, priority INTEGER, submitted_at TEXT, status TEXT,
                started_at TEXT
            )"""
        )
        conn.execute(
            "INSERT INTO work_queue VALUES (?,?,?,?,?,?,?,?,?)",
            ("run-1", "t", "p1", "inference", "{}", 1, now_iso, "running", now_iso),
        )
        conn.execute(
            "INSERT INTO work_queue VALUES (?,?,?,?,?,?,?,?,?)",
            ("wait-1", "t", "p1", "video", "{}", 2, now_iso, "queued", None),
        )
        conn.commit()

    import handoff_executor

    handoff_executor.HandoffExecutor(str(tmp_path / "handoff_executor.db"))

    with sqlite3.connect(tmp_path / "device_sampler.db") as conn:
        conn.execute(
            """CREATE TABLE device_samples (
                sample_id TEXT PRIMARY KEY, device_uuid TEXT NOT NULL,
                node_uid TEXT NOT NULL, sample_at TEXT NOT NULL,
                collector_id TEXT NOT NULL, busy_pct REAL NOT NULL,
                memory_bytes INTEGER NOT NULL, power_w REAL NOT NULL,
                temperature_c REAL NOT NULL, owner TEXT, quality TEXT NOT NULL,
                metadata_json TEXT, sample_hash TEXT UNIQUE, created_at TEXT NOT NULL
            )"""
        )
        for i, (uuid, sampled_at, owner) in enumerate(
            [
                ("gpu-fresh-2", fresh_iso, "inference"),
                ("gpu-fresh-1", fresh_iso, "inference"),
                ("gpu-stale-1", stale_iso, "video"),
            ]
        ):
            conn.execute(
                "INSERT INTO device_samples VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    f"s-{i}", uuid, "node-1", sampled_at, "c1", 55.0, 1024, 100.0,
                    40.0, owner, "good", None, f"hash-{i}", now_iso,
                ),
            )
        conn.commit()

    with sqlite3.connect(tmp_path / "profiling.db") as conn:
        conn.execute(
            """CREATE TABLE gpu_usage (
                id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT NOT NULL,
                gpu_id TEXT NOT NULL, gpu_model TEXT, utilization REAL,
                memory_used_gb REAL, memory_total_gb REAL, temperature REAL,
                power_w REAL, source TEXT
            )"""
        )
        for gpu_id, util in (("gpu-0", 0.4), ("gpu-1", 0.6)):
            conn.execute(
                "INSERT INTO gpu_usage (timestamp, gpu_id, utilization, source) "
                "VALUES (?,?,?,?)",
                (fresh_iso, gpu_id, util, "measured"),
            )
        conn.commit()


def test_snapshot_uses_measured_fresh_state_and_maps_workload_type(tmp_path):
    _write_runtime_fixtures(tmp_path)
    snap = runtime_snapshot.build_runtime_snapshot("p1", tmp_path, now=NOW_0728)

    assert snap["running_work_types"] == ["inference"]
    assert snap["current_workload"] == "inference"
    assert snap["current_workload_source"] == "queue.running"
    # running jobs are not counted as pending dispatch work
    assert [j["work_id"] for j in snap["pending_jobs"]] == ["wait-1"]
    assert snap["available_devices"] == ["gpu-fresh-1", "gpu-fresh-2"]
    assert snap["gpu_count"] == 2
    assert snap["observed_owner"] == "inference"
    assert snap["gpu_usage"]["utilization"] == pytest.approx(0.5)
    assert snap["gpu_usage"]["gpuIds"] == ["gpu-0", "gpu-1"]
    assert "available_devices(fresh)" in snap["missing_fields"]
    assert "queue.db" not in snap["missing_fields"]

    mapped = runtime_snapshot.apply_workload_mapping(snap, WORKLOADS)
    assert mapped["current_workload"] == "qwen-online"
    assert "type:inference" in mapped["current_workload_source"]


def test_snapshot_rejects_stale_gpu_usage_and_ambiguous_workload(tmp_path):
    _write_runtime_fixtures(tmp_path)
    with sqlite3.connect(tmp_path / "queue.db") as conn:
        conn.execute(
            "INSERT INTO work_queue VALUES (?,?,?,?,?,?,?,?,?)",
            ("run-2", "t", "p1", "video", "{}", 2, NOW_0728.isoformat(), "running", NOW_0728.isoformat()),
        )
        conn.commit()
    snap = runtime_snapshot.build_runtime_snapshot("p1", tmp_path, now=NOW_0728)
    assert snap["current_workload"] is None
    assert any("ambiguous" in field for field in snap["missing_fields"])

    # far future evaluation time makes every sample stale
    later = NOW_0728 + timedelta(hours=3)
    snap_later = runtime_snapshot.build_runtime_snapshot("p1", tmp_path, now=later)
    assert snap_later["available_devices"] == []
    assert snap_later["gpu_usage"] is None
    assert "available_devices(fresh)" in snap_later["missing_fields"]
    assert "gpu_usage(fresh)" in snap_later["missing_fields"]


# ---------------------------------------------------------------------------
# policy_registry
# ---------------------------------------------------------------------------

def test_registry_register_is_draft_and_activation_is_explicit(tmp_path):
    registry = policy_registry.PolicyRegistry(tmp_path / "policy_registry.db")
    record = registry.register("smart-tide", "v1", {"safety_margin_seconds": 300}, created_by="ops")
    assert record["status"] == "draft"
    assert registry.active("smart-tide") is None

    with pytest.raises(policy_registry.PolicyRegistryError):
        registry.activate("smart-tide", "v1", confirm=False, activated_by="ops")
    with pytest.raises(policy_registry.PolicyRegistryError):
        registry.activate("smart-tide", "v1", confirm=True, activated_by="")

    result = registry.activate("smart-tide", "v1", confirm=True, activated_by="ops")
    assert result["changed"] is True
    assert result["active"]["status"] == "active"
    assert result["active"]["activatedBy"] == "ops"
    assert registry.active("smart-tide")["version"] == "v1"

    # idempotent activation of the already-active version
    again = registry.activate("smart-tide", "v1", confirm=True, activated_by="ops")
    assert again["changed"] is False

    # an active version cannot be overwritten; register v2 then activate retires v1
    with pytest.raises(policy_registry.PolicyRegistryError):
        registry.register("smart-tide", "v1", {"safety_margin_seconds": 600})
    registry.register("smart-tide", "v2", {"safety_margin_seconds": 600}, created_by="ops")
    promoted = registry.activate("smart-tide", "v2", confirm=True, activated_by="ops")
    assert promoted["changed"] is True
    assert promoted["active"]["version"] == "v2"
    assert promoted["retired"] == [
        {"policyId": "smart-tide", "version": "v1", "status": "retired"}
    ]
    assert registry.get("smart-tide", "v1")["status"] == "retired"
    statuses = {item["version"]: item["status"] for item in registry.list_versions("smart-tide")}
    assert statuses == {"v1": "retired", "v2": "active"}


def test_registry_rejects_invalid_config(tmp_path):
    registry = policy_registry.PolicyRegistry(tmp_path / "policy_registry.db")
    with pytest.raises(policy_registry.PolicyRegistryError):
        registry.register("p", "v1", {"safety_margin_seconds": -1})
    with pytest.raises(policy_registry.PolicyRegistryError):
        registry.register("", "v1", {})
    with pytest.raises(policy_registry.PolicyRegistryError):
        registry.register("p", "v1", ["not", "a", "dict"])
    with pytest.raises(policy_registry.PolicyRegistryError):
        registry.activate("p", "missing", confirm=True, activated_by="ops")


# ---------------------------------------------------------------------------
# Unified legacy decision path (decision_center is the only policy engine)
# ---------------------------------------------------------------------------

def test_policy_evaluator_delegates_to_decision_center(tmp_path, monkeypatch):
    evaluator = policy_evaluator.PolicyEvaluator(str(tmp_path / "policy_evaluator.db"))
    evaluator.save_policy_config(
        "load-test", policy_evaluator.PolicyType.LOAD_WATERMARK, {"name": "load"}, True
    )
    state = {
        "pool_id": "pool-a", "current_workload": "text", "utilization": 0.10,
        "queue_length": 5, "switch_cost_seconds": 90.0,
        "sampled_at": (datetime.now(timezone.utc) - timedelta(seconds=5)).isoformat(),
        "missing_fields": [],
    }
    calls = []
    original = dc.evaluate

    def spy(*args, **kwargs):
        calls.append((args, kwargs))
        return original(*args, **kwargs)

    monkeypatch.setattr(dc, "evaluate", spy)
    start = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    evaluation = evaluator.evaluate_policy(
        "load-test",
        start_time=start,
        end_time=(datetime.now(timezone.utc) + timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
        evaluation_mode=policy_evaluator.EvaluationMode.SHADOW,
        current_state=state,
    )
    assert calls, "policy_evaluator must delegate to decision_center.evaluate"
    kwargs = calls[0][1]
    assert kwargs["policy"]["strategy"] == "load_watermark"
    assert kwargs["mode"] == "shadow"
    assert kwargs["policy_id"] == "load-test"
    assert evaluation.evaluation_id.startswith("dec-")
    assert evaluation.selected_action is not None
    # unified decision is recorded in the decision-center audit store
    stored = dc.DecisionStore(tmp_path / "decision_center.db").get(evaluation.evaluation_id)
    assert stored is not None and stored["mode"] == "shadow"
    assert stored["legacy"]["strategy"] == "load_watermark"

    # duplicated strategy code has been removed from policy_evaluator
    assert not hasattr(policy_evaluator.PolicyEvaluator, "_generate_candidates")
    assert not hasattr(policy_evaluator.PolicyEvaluator, "_predict_benefit")
    assert "_legacy_candidates" in dir(dc)


def test_shadow_scheduler_records_unified_decision(tmp_path):
    evaluator = policy_evaluator.PolicyEvaluator(str(tmp_path / "policy_evaluator.db"))
    evaluator.save_policy_config(
        "load-test", policy_evaluator.PolicyType.LOAD_WATERMARK, {"name": "load"}, True
    )
    shadow = shadow_mode.ShadowMode(str(tmp_path / "shadow_mode.db"))
    session = shadow.create_session(
        policy_id="load-test", baseline_policy_id=None,
        start_time="2026-01-01T00:00:00Z", end_time="2026-01-02T00:00:00Z",
        comparison_mode="parallel", sample_rate=1.0,
    )
    shadow.start_session(session.session_id)
    scheduler = shadow_scheduler.ShadowScheduler(
        data_dir=str(tmp_path), shadow=shadow, evaluator=evaluator
    )
    now = datetime.now(timezone.utc)
    state = {
        "pool_id": "pool-a", "current_workload": "text", "utilization": 0.10,
        "queue_length": 5, "switch_cost_seconds": 90.0,
        "sampled_at": datetime.fromtimestamp(now.timestamp() - 5, tz=timezone.utc).isoformat(),
        "missing_fields": [], "evidence_refs": ["gpu_usage:measured"],
    }
    result = scheduler.observe(session.session_id, state)
    assert result["executed"] is False
    rows = dc.DecisionStore(tmp_path / "decision_center.db").recent(10, mode="shadow")
    assert rows and rows[0]["policy_id"] == "load-test"
    assert rows[0]["legacy"]["strategy"] == "load_watermark"
    assert rows[0]["decision"]["action"] in ("hold", "switch", "defer")


def test_replay_evaluate_event_uses_unified_decision_center(tmp_path):
    replay = historical_replay.HistoricalReplay(tmp_path / "replay.db")
    replay.create_replay_session("s1", "night", "test")
    snapshot = {
        "pool_id": "pool-a",
        "snapshot_id": "snap-replay-1",
        "available_devices": ["gpu-0", "gpu-1"],
        "pending_jobs": [{"work_id": "job-1", "work_type": "wan-video", "priority": 2}],
    }
    history = {
        "job_predictions": {
            "job-1": {"status": "ok", "p95Seconds": 840.0, "sampleCount": 20, "confidence": 0.8}
        },
        "release": {"seconds": 120.0, "samples": 10},
        "startup": {"seconds": 60.0, "samples": 10},
        "recovery": {"seconds": 90.0, "samples": 10},
    }
    replay.import_events(
        "s1",
        [
            {"eventId": "ev-1", "eventType": "snapshot", "snapshot": snapshot,
             "timestamp": NOW_0728.isoformat()},
            {"eventId": "ev-empty", "eventType": "video_job", "jobId": "j"},
        ],
    )
    result = replay.evaluate_event(
        "s1", "ev-1", WORKLOADS, {"optimization": "minimize_cost"}, history,
        now=NOW_0728.isoformat(),
    )
    assert result["mode"] == "replay"
    assert result["execution"]["status"] == "simulated_replay"
    assert result["validation"]["executable"] is False
    assert result["decision"]["action"] == "execute_job"
    assert dc.DecisionStore(tmp_path / "decision_center.db").get(result["decision_id"]) is not None
    listed = replay.list_replay_decisions("s1")
    assert len(listed) == 1 and listed[0]["decisionId"] == result["decision_id"]

    with pytest.raises(ValueError):
        replay.evaluate_event("s1", "ev-empty", WORKLOADS, {}, history, now=NOW_0728.isoformat())
    with pytest.raises(ValueError):
        replay.evaluate_event("missing", "ev-1", WORKLOADS, {}, history)


# ---------------------------------------------------------------------------
# authorized_executor
# ---------------------------------------------------------------------------

def _store_decision(tmp_path, decision):
    dc.DecisionStore(tmp_path / "decision_center.db").record(decision)
    return decision


def test_executor_rejects_without_explicit_authorization(tmp_path, monkeypatch):
    monkeypatch.delenv("TRAININFER_AUTHORIZED_EXECUTION", raising=False)
    make_active_policy(tmp_path)
    decision = _store_decision(tmp_path, production_decision())
    executor = authorized_executor.AuthorizedExecutor(data_dir=tmp_path)

    result = executor.submit(decision, authorized_by=None, confirm=False)
    assert result["status"] == "rejected"
    assert "AUTHORIZATION_REQUIRED" in result["error"]
    assert executor.list_actions() and executor.status()["locks"] == []

    result = executor.submit(decision, authorized_by="ops", confirm=False)
    assert result["status"] == "rejected"
    assert "confirm=true" in result["error"]

    result = executor.submit(decision, authorized_by="", confirm=True)
    assert result["status"] == "rejected"
    assert "authorizedBy" in result["error"]
    assert not (tmp_path / "handoff_executor.db").exists()


def test_executor_gate_requires_active_policy_and_production_decision(tmp_path, monkeypatch):
    monkeypatch.delenv("TRAININFER_AUTHORIZED_EXECUTION", raising=False)
    registry = policy_registry.PolicyRegistry(tmp_path / "policy_registry.db")
    registry.register("smart-tide", "v1", {"safety_margin_seconds": 300}, created_by="ops")
    decision = _store_decision(tmp_path, production_decision())
    executor = authorized_executor.AuthorizedExecutor(data_dir=tmp_path)

    # no active policy yet
    result = executor.submit(decision, authorized_by="ops", confirm=True)
    assert result["status"] == "rejected"
    assert "NO_ACTIVE_POLICY" in result["error"]

    # activating v2 makes the v1 decision stale
    registry.activate("smart-tide", "v1", confirm=True, activated_by="ops")
    registry.register("smart-tide", "v2", {"safety_margin_seconds": 300}, created_by="ops")
    registry.activate("smart-tide", "v2", confirm=True, activated_by="ops")
    result = executor.submit(decision, authorized_by="ops", confirm=True)
    assert result["status"] == "rejected"
    assert "EXECUTION_GATE_REJECTED" in result["error"]
    assert any("policy_version" in item for item in result["detail"]["errors"])

    # a shadow decision is never executable even with the active policy
    registry.activate("smart-tide", "v1", confirm=True, activated_by="ops")
    shadow = dc.evaluate(
        decision_snapshot(), WORKLOADS, {}, SWITCH_HISTORY,
        now=NOW_0728, mode="shadow", policy_id="smart-tide", policy_version="v1",
    )
    _store_decision(tmp_path, shadow)
    result = executor.submit(shadow, authorized_by="ops", confirm=True)
    assert result["status"] == "rejected"
    assert "EXECUTION_GATE_REJECTED" in result["error"]


def test_executor_requires_runtime_flag_and_audits(tmp_path, monkeypatch):
    monkeypatch.delenv("TRAININFER_AUTHORIZED_EXECUTION", raising=False)
    make_active_policy(tmp_path)
    decision = _store_decision(tmp_path, production_decision())
    assert decision["decision"]["action"] == "switch"  # fixture sanity
    executor = authorized_executor.AuthorizedExecutor(data_dir=tmp_path)

    result = executor.submit(decision, authorized_by="ops", confirm=True)
    assert result["status"] == "authorized_pending_runtime"
    assert result["detail"]["gate"] == "passed"
    assert result["detail"]["runtimeExecutionEnabled"] is False
    assert "TRAININFER_AUTHORIZED_EXECUTION" in result["detail"]["note"]
    assert not (tmp_path / "handoff_executor.db").exists()
    assert executor.status()["locks"] == []
    stored = dc.DecisionStore(tmp_path / "decision_center.db").get(decision["decision_id"])
    # authorization audit does not mutate the decision contract: it stays
    # pending_authorization so a properly authorized attempt can retry later
    assert stored["execution"]["status"] == "pending_authorization"
    assert stored["execution"]["actual_result"] is None
    audited = executor.list_actions()[0]
    assert audited["actionId"] == result["actionId"]
    assert audited["authorizedBy"] == "ops"
    # duplicate submit returns the existing accepted action
    again = executor.submit(decision, authorized_by="ops", confirm=True)
    assert again["duplicate"] is True and again["actionId"] == result["actionId"]


def _handoff_operation_count(tmp_path):
    db = tmp_path / "handoff_executor.db"
    if not db.exists():
        return 0
    with sqlite3.connect(db) as conn:
        return conn.execute("SELECT COUNT(*) FROM handoff_operations").fetchone()[0]


def test_executor_creates_handoff_intent_under_lock_and_dedupes(tmp_path, monkeypatch):
    monkeypatch.setenv("TRAININFER_AUTHORIZED_EXECUTION", "1")
    make_active_policy(tmp_path)
    decision = _store_decision(tmp_path, production_decision())
    executor = authorized_executor.AuthorizedExecutor(data_dir=tmp_path)

    result = executor.submit(decision, authorized_by="ops", confirm=True)
    assert result["status"] == "queued"
    assert result["operationId"].startswith("op-")
    assert _handoff_operation_count(tmp_path) == 1
    locks = executor.status()["locks"]
    assert len(locks) == 1 and locks[0]["poolId"] == "pool-a"
    assert locks[0]["actionId"] == result["actionId"]

    # same decision again -> duplicate, no second operation
    again = executor.submit(decision, authorized_by="ops", confirm=True)
    assert again["duplicate"] is True
    assert _handoff_operation_count(tmp_path) == 1

    # a different decision for the same pool is blocked by the single-writer lock
    other = _store_decision(tmp_path, production_decision(snapshot_id="snap-test-2"))
    assert other["decision_id"] != decision["decision_id"]
    blocked = executor.submit(other, authorized_by="ops", confirm=True)
    assert blocked["status"] == "blocked"
    assert "CONCURRENT_EXECUTOR" in blocked["error"]
    assert _handoff_operation_count(tmp_path) == 1

    # complete releases the lock and updates the decision execution record
    done = executor.complete(result["actionId"], "succeeded", detail={"note": "operator verified"})
    assert done["status"] == "succeeded"
    assert executor.status()["locks"] == []
    stored = dc.DecisionStore(tmp_path / "decision_center.db").get(decision["decision_id"])
    assert stored["execution"]["status"] == "executed"
    assert stored["execution"]["actual_result"]["executorStatus"] == "succeeded"


def test_executor_runner_sync_and_async(tmp_path, monkeypatch):
    monkeypatch.setenv("TRAININFER_AUTHORIZED_EXECUTION", "1")
    make_active_policy(tmp_path)
    decisions = []
    for pool_id, snap_id in (("pool-sync", "s-1"), ("pool-async", "s-2")):
        decisions.append(
            _store_decision(tmp_path, production_decision(pool_id=pool_id, snapshot_id=snap_id))
        )

    sync_executor = authorized_executor.AuthorizedExecutor(
        data_dir=tmp_path, runner=lambda op_id: {"ok": True, "operationId": op_id}
    )
    sync_result = sync_executor.submit(decisions[0], authorized_by="ops", confirm=True)
    assert sync_result["status"] == "succeeded"
    assert sync_executor.status()["locks"] == []
    assert (
        dc.DecisionStore(tmp_path / "decision_center.db").get(decisions[0]["decision_id"])[
            "execution"
        ]["status"]
        == "executed"
    )

    async_executor = authorized_executor.AuthorizedExecutor(
        data_dir=tmp_path, runner=lambda op_id: {"started": True, "operationId": op_id}
    )
    async_result = async_executor.submit(decisions[1], authorized_by="ops", confirm=True)
    assert async_result["status"] == "running"
    assert len(async_executor.status()["locks"]) == 1
    assert (
        dc.DecisionStore(tmp_path / "decision_center.db").get(decisions[1]["decision_id"])[
            "execution"
        ]["status"]
        == "executing"
    )


def test_executor_restart_recovery_interrupts_without_rerun(tmp_path, monkeypatch):
    monkeypatch.setenv("TRAININFER_AUTHORIZED_EXECUTION", "1")
    make_active_policy(tmp_path)
    decision = _store_decision(tmp_path, production_decision())
    first = authorized_executor.AuthorizedExecutor(
        data_dir=tmp_path, owner_id="owner-old", lease_seconds=60
    )
    result = first.submit(decision, authorized_by="ops", confirm=True, now=NOW_0728)
    assert result["status"] == "queued"
    assert _handoff_operation_count(tmp_path) == 1

    restarted = authorized_executor.AuthorizedExecutor(
        data_dir=tmp_path, owner_id="owner-new", lease_seconds=60
    )
    # before lease expiry another owner's running action is left untouched
    early = restarted.recover(now=NOW_0728 + timedelta(seconds=30))
    assert early["interrupted"] == []
    assert len(restarted.status(now=NOW_0728 + timedelta(seconds=30))["locks"]) == 1

    late = restarted.recover(now=NOW_0728 + timedelta(seconds=120))
    assert [item["actionId"] for item in late["interrupted"]] == [result["actionId"]]
    assert late["interrupted"][0]["previousStatus"] == "queued"
    assert restarted.status(now=NOW_0728 + timedelta(seconds=120))["locks"] == []
    # recovery never re-runs or creates new handoff intents
    assert _handoff_operation_count(tmp_path) == 1
    action = restarted.get(result["actionId"])
    assert action["status"] == "interrupted"
    assert "EXECUTOR_RESTARTED" in action["error"]
    assert action["detail"]["handoffOperationStillTrackedBy"] == "handoff_executor"
    stored = dc.DecisionStore(tmp_path / "decision_center.db").get(decision["decision_id"])
    assert stored["execution"]["status"] == "execution_interrupted"
    # idempotent on second run
    again = restarted.recover(now=NOW_0728 + timedelta(seconds=180))
    assert again["interrupted"] == []


def test_gated_action_requires_authorization_policy_and_runtime(tmp_path, monkeypatch):
    monkeypatch.delenv("TRAININFER_AUTHORIZED_EXECUTION", raising=False)
    calls = []
    executor = authorized_executor.AuthorizedExecutor(data_dir=tmp_path)

    def runner(action_id):
        calls.append(action_id)
        return True, "done"

    # explicit authorization
    result = executor.submit_action("tidal.stop_inference")
    assert result["status"] == "rejected"
    assert "AUTHORIZATION_REQUIRED" in result["error"]

    # active policy required even with explicit authorization
    result = executor.submit_action(
        "tidal.stop_inference", authorized_by="ops", confirm=True, runner=runner
    )
    assert result["status"] == "rejected"
    assert "NO_ACTIVE_POLICY" in result["error"]
    assert calls == []

    make_active_policy(tmp_path)
    # runtime flag off -> authorized_pending_runtime, runner not invoked
    result = executor.submit_action(
        "tidal.stop_inference", authorized_by="ops", confirm=True, runner=runner
    )
    assert result["status"] == "authorized_pending_runtime"
    assert calls == []
    assert executor.status()["locks"] == []
    audited = executor.get(result["actionId"])
    assert audited["action"] == "tidal.stop_inference"
    assert audited["policyVersion"] == "v1"
    assert audited["detail"]["source"] == "authorized_action"

    # runtime flag on -> runner called, success audited, lease released
    monkeypatch.setenv("TRAININFER_AUTHORIZED_EXECUTION", "1")
    result = executor.submit_action(
        "tidal.stop_inference", authorized_by="ops", confirm=True, runner=runner
    )
    assert result["status"] == "succeeded"
    assert result["error"] is None
    assert len(calls) == 1
    assert executor.status()["locks"] == []

    # runner failure is recorded as failed with the orchestrator message
    result = executor.submit_action(
        "tidal.start_training",
        authorized_by="ops",
        confirm=True,
        runner=lambda _id: (False, "sidecar unavailable"),
    )
    assert result["status"] == "failed"
    assert "sidecar unavailable" in result["error"]
    assert executor.status()["locks"] == []


def test_gated_action_single_writer_and_async_completion(tmp_path, monkeypatch):
    monkeypatch.setenv("TRAININFER_AUTHORIZED_EXECUTION", "1")
    make_active_policy(tmp_path)
    executor = authorized_executor.AuthorizedExecutor(data_dir=tmp_path)
    started = executor.submit_action(
        "tidal.full_cycle",
        pool_id="pool-g",
        authorized_by="ops",
        confirm=True,
        runner=lambda action_id: {"started": True, "actionId": action_id},
    )
    assert started["status"] == "running"
    assert len(executor.status()["locks"]) == 1

    blocked = executor.submit_action(
        "tidal.stop_inference",
        pool_id="pool-g",
        authorized_by="ops",
        confirm=True,
        runner=lambda _id: (True, "must not run"),
    )
    assert blocked["status"] == "blocked"
    assert "CONCURRENT_EXECUTOR" in blocked["error"]
    assert len(executor.status()["locks"]) == 1

    done = executor.complete(
        started["actionId"], "succeeded", detail={"message": "cycle done"}
    )
    assert done["status"] == "succeeded"
    assert executor.status()["locks"] == []


def test_executor_complete_by_operation_marks_driver_result(tmp_path, monkeypatch):
    monkeypatch.setenv("TRAININFER_AUTHORIZED_EXECUTION", "1")
    make_active_policy(tmp_path)
    decision = _store_decision(tmp_path, production_decision())
    executor = authorized_executor.AuthorizedExecutor(
        data_dir=tmp_path,
        runner=lambda op_id: {"started": True, "operationId": op_id},
    )
    result = executor.submit(decision, authorized_by="ops", confirm=True)
    assert result["status"] == "running"

    completed = executor.complete_by_operation(
        result["operationId"],
        "succeeded",
        detail={"driverResult": {"status": "succeeded"}},
    )
    assert completed["status"] == "succeeded"
    assert completed["detail"]["completedBy"] == "handoff_driver"
    assert executor.status()["locks"] == []
    stored = dc.DecisionStore(tmp_path / "decision_center.db").get(decision["decision_id"])
    assert stored["execution"]["status"] == "executed"

    # no active action owns the operation anymore -> idempotent no-op
    assert executor.complete_by_operation(result["operationId"], "failed") is None


def test_server_handoff_driver_completion_writes_back_action(tmp_path, monkeypatch):
    monkeypatch.setenv("TRAININFER_AUTHORIZED_EXECUTION", "1")
    monkeypatch.setenv("TRAININFER_HANDOFF_EXECUTION", "1")
    make_active_policy(tmp_path)
    decision = _store_decision(tmp_path, production_decision())
    executor = authorized_executor.get_authorized_executor(tmp_path)
    result = executor.submit(decision, authorized_by="ops", confirm=True)
    assert result["status"] == "queued"
    operation_id = result["operationId"]

    import server

    monkeypatch.setattr(server, "DATA", tmp_path)

    class FakeDriver:
        def run(self, op_id):
            return {"operationId": op_id, "status": "succeeded", "phase": "succeeded"}

    monkeypatch.setattr(server, "_build_handoff_driver", lambda: FakeDriver())
    server._run_handoff_async(operation_id)

    deadline = time.time() + 5
    record = executor.get(result["actionId"])
    while time.time() < deadline and record["status"] in ("queued", "running"):
        time.sleep(0.05)
        record = executor.get(result["actionId"])
    assert record["status"] == "succeeded"
    assert record["detail"]["completedBy"] == "handoff_driver"
    assert record["detail"]["driverResult"]["status"] == "succeeded"
    assert executor.status()["locks"] == []
    stored = dc.DecisionStore(tmp_path / "decision_center.db").get(decision["decision_id"])
    assert stored["execution"]["status"] == "executed"


# ---------------------------------------------------------------------------
# HTTP API integration (real console subprocess)
# ---------------------------------------------------------------------------

def _request(base, path, body=None, timeout=8):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json", "Origin": base} if body is not None else {}
    req = urllib.request.Request(base + path, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return response.status, json.loads(response.read().decode())


def _request_error(base, path, body=None, timeout=8):
    try:
        _request(base, path, body, timeout)
    except urllib.error.HTTPError as error:
        raw = error.read().decode()
        try:
            payload = json.loads(raw)
        except ValueError:
            payload = {"raw": raw}
        return error.code, payload
    raise AssertionError(f"expected HTTP error for {path}")


def test_http_api_end_to_end(tmp_path, monkeypatch):
    monkeypatch.delenv("TRAININFER_AUTHORIZED_EXECUTION", raising=False)
    env = dict(subprocess.os.environ)
    env.pop("TRAININFER_AUTHORIZED_EXECUTION", None)
    server = subprocess.Popen(
        [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        env=env,
    )
    try:
        base = server.stdout.readline().strip()
        assert base.startswith("http://")

        status, snap = _request(base, "/api/v2/scheduling/snapshot?poolId=pool-x")
        assert status == 200
        assert snap["pool_id"] == "pool-x"
        assert snap["current_workload"] is None
        assert "queue.db" in snap["missing_fields"]

        # production decision without an active policy is refused
        decision_body = {
            "workloads": WORKLOADS,
            "objectives": {"optimization": "minimize_cost"},
            "mode": "production",
            "policyId": "smart-tide",
            "snapshot": decision_snapshot(),
            "history": SWITCH_HISTORY,
            "now": NOW_0728.isoformat(),
        }
        code, error = _request_error(base, "/api/v2/scheduling/decision", decision_body)
        assert code == 409
        assert "active" in json.dumps(error, ensure_ascii=False)

        # register alone does not activate
        status, registered = _request(
            base, "/api/v2/policies/registry/register",
            {"policyId": "smart-tide", "version": "v1",
             "config": {"safety_margin_seconds": 300}, "createdBy": "ops"},
        )
        assert status == 201 and registered["version"]["status"] == "draft"
        assert registered["activated"] is False
        status, listing = _request(base, "/api/v2/policies/registry?policyId=smart-tide")
        assert listing["active"] == {}

        code, error = _request_error(
            base, "/api/v2/policies/registry/activate",
            {"policyId": "smart-tide", "version": "v1", "activatedBy": "ops"},
        )
        assert code == 400

        status, activated = _request(
            base, "/api/v2/policies/registry/activate",
            {"policyId": "smart-tide", "version": "v1", "confirm": True, "activatedBy": "ops"},
        )
        assert status == 200 and activated["active"]["status"] == "active"

        status, decision = _request(base, "/api/v2/scheduling/decision", decision_body)
        assert status == 200
        assert decision["mode"] == "production"
        assert decision["decision"]["action"] == "switch"
        assert decision["execution"]["status"] == "pending_authorization"
        assert decision["validation"]["executable"] is True
        decision_id = decision["decision_id"]

        # execution without confirm is rejected and audited
        code, rejected = _request_error(
            base, "/api/v2/scheduling/execute", {"decisionId": decision_id}
        )
        assert code == 403
        assert rejected["status"] == "rejected"
        assert "AUTHORIZATION_REQUIRED" in rejected["error"]

        # with confirmation but runtime disabled -> authorized_pending_runtime
        status, executed = _request(
            base, "/api/v2/scheduling/execute",
            {"decisionId": decision_id, "confirm": True, "authorizedBy": "ops"},
        )
        assert status == 200
        assert executed["status"] == "authorized_pending_runtime"
        assert executed["detail"]["gate"] == "passed"

        status, executions = _request(
            base, "/api/v2/scheduling/executions?poolId=pool-a"
        )
        assert executions["count"] == 2  # one rejected + one authorized
        statuses = {item["status"] for item in executions["actions"]}
        assert statuses == {"rejected", "authorized_pending_runtime"}

        status, stored = _request(
            base, f"/api/v2/scheduling/decisions?decisionId={decision_id}"
        )
        assert stored["decision"]["execution"]["status"] == "pending_authorization"

        status, status_payload = _request(base, "/api/v2/scheduling/executor/status")
        assert status_payload["runtimeExecutionEnabled"] is False
        assert status_payload["locks"] == []

        # legacy tidal write endpoints are gated by the authorized executor
        code, denied = _request_error(base, "/api/tidal/inference/stop", {})
        assert code == 403
        assert denied["status"] == "rejected"
        assert denied["ok"] is False
        assert "AUTHORIZATION_REQUIRED" in denied["error"]

        status, pending = _request(
            base,
            "/api/tidal/inference/stop",
            {"confirm": True, "authorizedBy": "ops"},
        )
        assert status == 200
        assert pending["status"] == "authorized_pending_runtime"
        assert pending["ok"] is True
        assert "未执行" in pending["message"]
        assert pending["detail"]["source"] == "authorized_action"
        status, default_executions = _request(
            base, "/api/v2/scheduling/executions?poolId=default"
        )
        assert {"rejected", "authorized_pending_runtime"} <= {
            item["status"] for item in default_executions["actions"]
        }

        status, recovered = _request(base, "/api/v2/scheduling/executor/recover", {})
        assert status == 200 and recovered["interrupted"] == []

        # active benchmark planning: explicit requirements, no guessed targets
        status, empty_plan = _request(
            base,
            "/api/v2/perf/plans",
            {
                "model": "qwen3-8b",
                "precision": "fp16",
                "concurrency": 16,
                "requestSetId": "text-standard-v1",
                "slo": {"ttftP95Ms": 1000, "tpotP95Ms": 50},
            },
        )
        assert status == 201
        assert empty_plan["status"] == "needs_targets"
        assert empty_plan["experiments"] == []
        assert "targets_missing" in empty_plan["evidence"]["gaps"]

        status, target_plan = _request(
            base,
            "/api/v2/perf/plans",
            {
                "model": "qwen3-8b",
                "precision": "fp16",
                "concurrency": 16,
                "requestSetId": "text-standard-v1",
                "slo": {"ttftP95Ms": 1000, "tpotP95Ms": 50},
                "targets": [{"deviceModel": "A100", "engine": "vllm"}],
            },
        )
        assert status == 201
        assert target_plan["status"] == "planned"
        assert len(target_plan["experiments"]) == 1
        assert target_plan["experiments"][0]["status"] == "pending"

        status, fetched_plan = _request(
            base, f"/api/v2/perf/plans/{target_plan['planId']}"
        )
        assert fetched_plan["planId"] == target_plan["planId"]

        status, reconciled = _request(
            base, f"/api/v2/perf/plans/{target_plan['planId']}/reconcile", {}
        )
        assert status == 200
        assert reconciled["plan"]["status"] == "planned"
        assert reconciled["writeback"]["status"] == "no_new_evidence"

        status, plans = _request(base, "/api/v2/perf/plans")
        assert plans["count"] == 2
        handoff_db = tmp_path / "handoff_executor.db"
        if handoff_db.exists():
            with sqlite3.connect(handoff_db) as conn:
                has_table = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='handoff_operations'"
                ).fetchone()
                if has_table:
                    assert conn.execute(
                        "SELECT COUNT(*) FROM handoff_operations"
                    ).fetchone()[0] == 0
    finally:
        server.terminate()


# ---------------------------------------------------------------------------
# M3 active benchmark planning and profile write-back
# ---------------------------------------------------------------------------

def _measured_run(**overrides):
    payload = {
        "run_id": "run-plan-1",
        "workload": "text",
        "model": "qwen3-8b",
        "precision": "fp16",
        "engine": "vllm",
        "engine_version": "0.6.3",
        "device_model": "A100",
        "gpu_count": 1,
        "concurrency": 16,
        "request_set_id": "text-standard-v1",
        "request_set_hash": benchmark_suite.request_set_hash("text-standard-v1"),
        "fingerprint_hash": "deadbeef",
        "fingerprint_json": {
            "hardware": {
                "gpuCount": 1,
                "gpus": [{"uuid": "gpu-0", "model": "A100", "vramGb": 80}],
            },
            "framework": {"engine": "vllm", "engineVersion": "0.6.3"},
            "model": {"name": "qwen3-8b"},
            "precision": "fp16",
            "unknown": [],
        },
        "slo_json": benchmark_suite.normalize_slo(
            {"ttftP95Ms": 1000, "tpotP95Ms": 50}
        ),
        "throughput_rps": 10.0,
        "output_tokens_per_second": 1000.0,
        "goodput_rps": 9.0,
        "goodput_tokens_per_second": 900.0,
        "slo_attainment": 0.99,
        "error_rate_pct": 0.0,
        "queue_p95_ms": 120.0,
        "ttft_p95_ms": 200.0,
        "ttft_p99_ms": 400.0,
        "tpot_p95_ms": 8.0,
        "request_count": 60,
        "output_tokens_total": 6000,
        "wall_seconds": 30.0,
        "source": "measured",
    }
    payload.update(overrides)
    return payload


def _plan_requirement(**overrides):
    requirement = {
        "model": "qwen3-8b",
        "precision": "fp16",
        "concurrency": 16,
        "requestSetId": "text-standard-v1",
        "slo": {"ttftP95Ms": 1000, "tpotP95Ms": 50},
        "targets": [
            {"deviceModel": "A100", "engine": "vllm", "engineVersion": "0.6.3"},
            {"deviceModel": "H100", "engine": "vllm", "engineVersion": "0.6.3"},
        ],
    }
    requirement.update(overrides)
    return requirement


def test_planner_requires_explicit_requirement_and_targets(tmp_path):
    planner = benchmark_planner.BenchmarkPlanner(tmp_path)

    with pytest.raises(benchmark_planner.PlanError):
        planner.create_plan(
            {"model": "qwen3-8b", "concurrency": 16}
        )  # precision missing

    with pytest.raises(benchmark_planner.PlanError):
        planner.create_plan(
            {"model": "qwen3-8b", "precision": "fp16", "concurrency": 0}
        )

    with pytest.raises(benchmark_planner.PlanError):
        planner.create_plan(
            {
                "model": "qwen3-8b",
                "precision": "fp16",
                "concurrency": 16,
                "ttftPercentile": "p99",
                "slo": {"ttftP95Ms": 1000, "tpotP95Ms": 50},
            }
        )  # p99 requires explicit ttftP99Ms

    plan = planner.create_plan(
        {
            "model": "qwen3-8b",
            "precision": "fp16",
            "concurrency": 16,
            "requestSetId": "text-standard-v1",
        }
    )
    assert plan["status"] == "needs_targets"
    assert plan["experiments"] == []
    assert "targets_missing" in plan["evidence"]["gaps"]
    # no predicted performance numbers anywhere in the plan
    raw = json.dumps(plan, ensure_ascii=False)
    assert "predicted" not in raw.lower()
    assert "expectedPerformance" not in raw


def test_planner_generates_experiments_only_for_missing_evidence(tmp_path):
    db = tmp_path / "profiling.db"
    profiling_store.record_perf_run(_measured_run(), db)
    planner = benchmark_planner.BenchmarkPlanner(tmp_path)

    # Only the already-measured target -> evidence ready, no experiments
    ready = planner.create_plan(
        _plan_requirement(
            targets=[{"deviceModel": "A100", "engine": "vllm", "engineVersion": "0.6.3"}]
        )
    )
    assert ready["status"] == "evidence_ready"
    assert ready["experiments"] == []
    assert ready["coveredTargets"][0]["basisRunId"] == "run-plan-1"

    # Two targets -> only the missing one gets an experiment
    plan = planner.create_plan(_plan_requirement())
    assert plan["status"] == "planned"
    assert len(plan["experiments"]) == 1
    experiment = plan["experiments"][0]
    assert experiment["target"]["deviceModel"] == "H100"
    assert experiment["status"] == "pending"
    assert "no_measured_run" in experiment["closesGaps"]
    spec = experiment["runSpec"]
    assert spec["model"] == "qwen3-8b"
    assert spec["precision"] == "fp16"
    assert spec["concurrency"] == 16
    assert spec["source"] == "measured"
    assert spec["requestSetId"] == "text-standard-v1"
    assert spec["requestSetHash"] == benchmark_suite.request_set_hash("text-standard-v1")
    assert "goodputTokensPerSecond" in spec["requiredMetrics"]
    assert "scripts/collect/perf_run.py" in experiment["command"]
    assert "--device-model H100" in experiment["command"]
    assert "--confirm" in experiment["command"]
    assert [c["target"]["deviceModel"] for c in plan["coveredTargets"]] == ["A100"]

    # A different precision must not reuse the fp16 run
    other_precision = planner.create_plan(_plan_requirement(precision="bf16"))
    assert other_precision["status"] == "planned"
    assert len(other_precision["experiments"]) == 2
    assert other_precision["coveredTargets"] == []


def test_planner_reconcile_covers_experiment_and_writes_back_profile(tmp_path):
    db = tmp_path / "profiling.db"
    profiling_store.record_perf_run(_measured_run(), db)
    planner = benchmark_planner.BenchmarkPlanner(tmp_path)
    plan = planner.create_plan(_plan_requirement())
    plan_id = plan["planId"]
    experiment_id = plan["experiments"][0]["experimentId"]

    early = planner.reconcile(plan_id)
    assert early["changed"] == []
    assert early["plan"]["experiments"][0]["status"] == "pending"
    assert early["writeback"]["status"] == "no_new_evidence"
    assert early["writeback"]["recommendationStatus"] == "ok"

    # A measured, complete run for the missing target arrives from perf_run.py
    profiling_store.record_perf_run(
        _measured_run(
            run_id="run-plan-2",
            device_model="H100",
            goodput_tokens_per_second=1800.0,
            throughput_rps=20.0,
            ttft_p95_ms=180.0,
        ),
        db,
    )
    result = planner.reconcile(plan_id)
    assert result["plan"]["status"] == "completed"
    assert result["changed"] == [
        {
            "experimentId": experiment_id,
            "from": "pending",
            "to": "covered",
            "runId": "run-plan-2",
        }
    ]
    exp = result["plan"]["experiments"][0]
    assert exp["coveredByRunId"] == "run-plan-2"
    assert result["writeback"]["status"] == "updated"
    assert result["writeback"]["runIds"] == ["run-plan-2"]
    assert result["writeback"]["recommendationStatus"] == "ok"
    options = [result["writeback"]["recommendation"]["recommendation"]]
    options += result["writeback"]["recommendation"].get("alternatives", [])
    assert {opt["deviceModel"] for opt in options} >= {"A100", "H100"}

    stored = planner.get_plan(plan_id)
    assert stored["status"] == "completed"
    assert stored["profileWriteback"]["status"] == "updated"
    assert stored["profileWriteback"]["runIds"] == ["run-plan-2"]
    assert stored["profileWriteback"]["recommendation"]["status"] == "ok"
    assert planner.list_plans()[0]["planId"] == plan_id

    # second reconcile is idempotent (no status change, still recorded)
    again = planner.reconcile(plan_id)
    assert again["changed"] == []
    assert again["plan"]["status"] == "completed"


def test_planner_slo_failure_and_unmeasured_rows_do_not_close_gap(tmp_path):
    db = tmp_path / "profiling.db"
    planner = benchmark_planner.BenchmarkPlanner(tmp_path)
    plan = planner.create_plan(
        _plan_requirement(
            targets=[{"deviceModel": "H200", "engine": "vllm", "engineVersion": "0.6.3"}]
        )
    )

    # A demo row must never satisfy an experiment
    profiling_store.record_perf_run(
        _measured_run(run_id="run-demo", device_model="H200", source="demo"), db
    )
    after_demo = planner.reconcile(plan["planId"])
    assert after_demo["plan"]["experiments"][0]["status"] == "pending"
    assert after_demo["writeback"]["runIds"] == []

    # A measured row that misses the SLO is evidence, but not a green one
    profiling_store.record_perf_run(
        _measured_run(run_id="run-slow", device_model="H200", ttft_p95_ms=2500.0), db
    )
    result = planner.reconcile(plan["planId"])
    assert result["plan"]["experiments"][0]["status"] == "covered_slo_not_met"
    assert result["plan"]["status"] == "completed_evidence_insufficient"
    assert result["writeback"]["runIds"] == ["run-slow"]
    target = result["plan"]["evidence"]["targets"][0]
    assert target["satisfied"] is False
    assert "slo_not_met" in target["gaps"]

    with pytest.raises(benchmark_planner.PlanError):
        planner.reconcile("plan-missing")
