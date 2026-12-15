"""Tests for the M1 route map and the M2 unified decision contract."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import decision_center as dc  # noqa: E402
import route_map as rm  # noqa: E402

CONSOLE = ROOT / "console"


# ---------------------------------------------------------------------------
# M1: IA and legacy route mapping
# ---------------------------------------------------------------------------

def test_six_groups_and_nineteen_pages():
    assert len(rm.GROUPS) == 6
    pages = [p for g in rm.GROUPS for p in g["pages"]]
    assert len(pages) == 19
    assert len({p["path"] for p in pages}) == 19
    assert len({p["key"] for p in pages}) == 19


def test_all_47_legacy_routes_are_mapped_and_never_dumped_on_home():
    assert len(rm.LEGACY_ROUTES) == 47
    assert len(set(rm.LEGACY_ROUTES)) == 47
    for legacy in rm.LEGACY_ROUTES:
        if legacy == "/":
            continue
        target = rm.LEGACY_TO_PAGE[legacy]
        assert target["route"] in rm.PAGE_BY_PATH, legacy
        assert target["route"] != "/", f"{legacy} must not redirect to home"
        assert target["route"] != legacy


def test_redirect_preserves_query_and_tab():
    location = rm.redirect_location("/training-log", "job=test-rl&session=session-7")
    assert location.startswith("/workloads/training?")
    assert "tab=logs" in location
    assert "job=test-rl" in location
    assert "session=session-7" in location
    assert rm.redirect_location("/", "") is None


def test_every_canonical_route_resolves_to_existing_html():
    for page in rm.PAGE_BY_PATH.values():
        resolved = rm.resolve_tab(page["path"], None)
        assert resolved and resolved["file"], page["path"]
        target = CONSOLE / resolved["file"]
        assert target.is_file(), f"{page['path']} -> missing {resolved['file']}"
        assert "<html" in target.read_text(encoding="utf-8", errors="replace").lower()


def test_every_hub_tab_is_reachable_and_maps_back_to_same_page():
    for path, tabs in rm.TAB_BY_ROUTE.items():
        for key, tab in tabs.items():
            resolved = rm.resolve_tab(path, key)
            assert resolved and resolved["file"], (path, key)
            assert (CONSOLE / resolved["file"]).is_file(), (path, key)
            source = tab.get("source")
            if source and source != path:
                assert rm.LEGACY_TO_PAGE[source]["route"] == path
                assert rm.LEGACY_TO_PAGE[source]["tab"] == key


def test_navigation_payload_matches_ia():
    payload = rm.navigation_payload()
    assert len(payload["groups"]) == 6
    total = sum(len(g["pages"]) for g in payload["groups"])
    assert total == 19
    js = rm.nav_data_js()
    assert js.startswith("window.TRAININFER_IA = ")
    assert "redirects" in payload


# ---------------------------------------------------------------------------
# M2: unified decision contract
# ---------------------------------------------------------------------------

WORKLOADS = [
    {
        "name": "qwen-online", "type": "inference", "priority": "critical",
        "availability": {"start": "08:00", "end": "23:00"},
        "sla": {"ttft_p99_ms": 1000, "success_rate": 0.999},
    },
    {"name": "wan-video", "type": "video", "priority": "normal"},
    {"name": "grpo-training", "type": "training", "priority": "low", "preemptible": True},
]

HISTORY = {
    "job_predictions": {
        "job-1": {"status": "ok", "p95Seconds": 840.0, "sampleCount": 20, "confidence": 0.8, "bucketLevel": "exact"},
    },
    "release": {"seconds": 120.0, "samples": 10},
    "startup": {"seconds": 60.0, "samples": 10},
    "recovery": {"seconds": 90.0, "samples": 10},
}

NOW_0728 = datetime(2026, 12, 14, 23, 28, tzinfo=timezone.utc)  # 07:28 Asia/Shanghai
NOW_1000 = datetime(2026, 12, 15, 2, 0, tzinfo=timezone.utc)   # 10:00 Asia/Shanghai


def snapshot(job_id="job-1", **extra):
    base = {
        "pool_id": "pool-a",
        "snapshot_id": "snap-test-1",
        "available_devices": ["gpu-0", "gpu-1"],
        "pending_jobs": [{"work_id": job_id, "work_type": "wan-video", "priority": 2}],
    }
    base.update(extra)
    return base


def test_contract_shape_and_required_fields():
    d = dc.evaluate(snapshot(), WORKLOADS, {"optimization": "minimize_cost"}, HISTORY, now=NOW_0728, mode="shadow")
    for key in ("decision_id", "policy_id", "policy_version", "pool_id", "mode", "timestamp",
                "input", "prediction", "decision", "explanation", "expected_effect", "execution"):
        assert key in d, key
    for key in ("snapshot_id", "workload_ids", "available_devices", "current_workload",
                "pending_jobs", "service_sla", "business_deadline"):
        assert key in d["input"], key
    for key in ("workload_duration_p95", "release_duration_p99", "startup_duration_p99",
                "recovery_duration_p99", "confidence"):
        assert key in d["prediction"], key
    for key in ("action", "source_workload", "target_workload", "execute_at",
                "latest_start_at", "safety_margin", "fallback_policy"):
        assert key in d["decision"], key
    for key in ("reasons", "constraints", "rejected_alternatives", "evidence_refs"):
        assert key in d["explanation"], key
    for key in ("productive_gpu_hours", "qualified_requests", "completed_jobs",
                "estimated_cost", "sla_risk"):
        assert key in d["expected_effect"], key
    for key in ("operation_id", "status", "actual_result"):
        assert key in d["execution"], key
    assert d["explanation"]["rejected_alternatives"]
    assert d["execution"]["status"] == "shadow_recorded"
    assert d["validation"]["side_effect_free"] is True
    assert d["validation"]["executable"] is False
    assert d["execution"]["actual_result"] is None


def test_execute_when_window_fits_and_uses_real_predictions():
    d = dc.evaluate(snapshot(), WORKLOADS, {}, HISTORY, now=NOW_0728, mode="simulation")
    assert d["input"]["current_workload"] is None
    assert d["decision"]["action"] == "execute_job"
    assert d["decision"]["target_workload"] == "wan-video"
    assert d["prediction"]["workload_duration_p95"] == 840.0
    assert d["expected_effect"]["completed_jobs"] == 1
    assert d["expected_effect"]["productive_gpu_hours"] == pytest.approx(2 * 840 / 3600, abs=1e-3)
    assert d["expected_effect"]["estimated_cost"] is None  # no rate supplied -> unknown
    assert d["explanation"]["rejected_alternatives"][0]["action"] == "hold"
    refs = {e["ref"] for e in d["explanation"]["evidence_refs"] if e["source"] == "measured"}
    assert "run_time_predictor.p95:job-1" in refs
    assert "handoff_events.release.p99" in refs


def test_missing_evidence_defers_without_guessing():
    d = dc.evaluate(snapshot("job-x"), WORKLOADS, {}, {}, now=NOW_0728)
    assert d["decision"]["action"] == "defer"
    assert d["prediction"]["confidence"] == 0.0
    assert d["expected_effect"]["productive_gpu_hours"] is None
    assert d["expected_effect"]["completed_jobs"] == 0
    assert any("缺少" in reason for reason in d["explanation"]["reasons"])
    assert any(e["source"] == "unknown" for e in d["explanation"]["evidence_refs"])
    assert d["validation"]["missing_evidence"]


def test_partial_missing_handoff_evidence_defers():
    history = {"job_predictions": HISTORY["job_predictions"], "release": {"seconds": 120, "samples": 4}}
    d = dc.evaluate(snapshot(), WORKLOADS, {}, history, now=NOW_0728)
    assert d["decision"]["action"] == "defer"
    assert any("恢复" in item for item in d["validation"]["missing_evidence"])


def test_cannot_fit_switches_early_when_running_other_workload():
    history = {
        "job_predictions": {"job-1": {"status": "ok", "p95Seconds": 1700.0, "sampleCount": 20, "confidence": 0.8}},
        "release": HISTORY["release"], "startup": HISTORY["startup"], "recovery": HISTORY["recovery"],
    }
    d = dc.evaluate(snapshot(current_workload="wan-video"), WORKLOADS, {}, history, now=NOW_0728)
    assert d["decision"]["action"] == "switch"
    assert d["decision"]["target_workload"] == "qwen-online"
    assert d["decision"]["execute_at"] is not None
    assert d["explanation"]["rejected_alternatives"][0]["action"] == "execute_job"
    assert "超出" in d["explanation"]["rejected_alternatives"][0]["reason"]


def test_service_window_blocks_preempting_online_inference():
    d = dc.evaluate(snapshot(), WORKLOADS, {}, HISTORY, now=NOW_1000)
    assert d["input"]["current_workload"] == "qwen-online"
    assert d["decision"]["action"] == "hold"
    assert d["decision"]["target_workload"] == "qwen-online"
    assert any("在线推理" in r for r in d["explanation"]["reasons"])
    assert any(c.get("name") == "service_window" and c.get("satisfied") is False for c in d["explanation"]["constraints"])


def test_no_pending_jobs_is_idle_and_zero_effect():
    snap = snapshot()
    snap["pending_jobs"] = []
    d = dc.evaluate(snap, WORKLOADS, {}, HISTORY, now=NOW_0728)
    assert d["decision"]["action"] in ("idle", "hold")
    assert d["expected_effect"]["completed_jobs"] == 0
    assert d["expected_effect"]["productive_gpu_hours"] in (0.0, None)


def test_decision_is_deterministic_and_mode_does_not_change_logic():
    a = dc.evaluate(snapshot(), WORKLOADS, {}, HISTORY, now=NOW_0728, mode="shadow")
    b = dc.evaluate(snapshot(), WORKLOADS, {}, HISTORY, now=NOW_0728, mode="shadow")
    c = dc.evaluate(snapshot(), WORKLOADS, {}, HISTORY, now=NOW_0728, mode="replay")
    assert a["decision_id"] == b["decision_id"]
    assert a["decision"] == c["decision"]
    assert c["execution"]["status"] == "simulated_replay"


def test_execution_gate_only_allows_active_production_decisions():
    shadow = dc.evaluate(snapshot(current_workload="wan-video"),
                          WORKLOADS, {}, {**HISTORY, "job_predictions": {"job-1": {"status": "ok", "p95Seconds": 1700.0, "sampleCount": 20}}},
                          now=NOW_0728, mode="shadow")
    assert dc.validate_for_execution(shadow, "smart-tide", "v1")[0] is False
    prod = dc.evaluate(snapshot(current_workload="wan-video"),
                       WORKLOADS, {}, {**HISTORY, "job_predictions": {"job-1": {"status": "ok", "p95Seconds": 1700.0, "sampleCount": 20}}},
                       now=NOW_0728, mode="production")
    ok, errors = dc.validate_for_execution(prod, "smart-tide", "v1")
    assert ok, errors
    assert dc.validate_for_execution(prod, "other-policy", "v1")[0] is False
    assert dc.validate_for_execution(prod, "smart-tide", "v2")[0] is False


def test_invalid_inputs_raise_decision_error():
    with pytest.raises(dc.DecisionError):
        dc.evaluate(snapshot(), [], {}, {}, now=NOW_0728)
    with pytest.raises(dc.DecisionError):
        dc.evaluate(snapshot(), WORKLOADS, {}, {}, now=NOW_0728, mode="live")
    with pytest.raises(dc.DecisionError):
        dc.evaluate({"pending_jobs": "nope"}, WORKLOADS, {}, {}, now=NOW_0728)


def test_policy_safety_margin_and_fallback_are_honoured():
    d = dc.evaluate(snapshot(), WORKLOADS, {}, HISTORY, now=NOW_0728,
                    policy={"safety_margin_seconds": 900, "fallback_policy": "fixed_window"})
    # 840 + 270 + 900 = 2010 > 1920 -> cannot fit
    assert d["decision"]["action"] != "execute_job"
    assert d["decision"]["safety_margin"] == 900.0
    assert d["decision"]["fallback_policy"] == "fixed_window"
