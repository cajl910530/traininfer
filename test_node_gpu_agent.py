#!/usr/bin/env python3
"""Tests for P5-6: node-level GPU agent.

Pinned behaviour: quota and memory are reported independently, unknown stays
unknown, and "quota held but memory free" is surfaced as a decision input rather
than being flattened into an idle GPU.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import node_gpu_agent as nga  # noqa: E402


def make(tmp_path: Path) -> nga.NodeGpuAgent:
    return nga.NodeGpuAgent(tmp_path / "node_gpu_agent.db")


def test_unknown_inputs_stay_unknown(tmp_path):
    agent = make(tmp_path)
    report = agent.record_report(node="gpu-node-1", gpu_id="GPU0")
    assert report["k8sAllocatedGb"] is None
    assert report["vramUsedGb"] is None
    # 总量未知时不能算“可复用”
    assert report["reusableGb"] is None
    assert "K8S_ALLOCATION_UNKNOWN" in report["diagnostics"]
    assert "VRAM_USAGE_UNKNOWN" in report["diagnostics"]
    assert "quota_held_memory_free" not in report["diagnostics"]


def test_reusable_capacity_requires_both_numbers(tmp_path):
    agent = make(tmp_path)
    report = agent.record_report(
        node="gpu-node-1",
        gpu_id="GPU0",
        k8s_allocated_gb=40.0,
        vram_used_gb=2.0,
        vram_total_gb=80.0,
    )
    assert report["reusableGb"] == pytest.approx(78.0)


def test_quota_held_memory_free_detected(tmp_path):
    agent = make(tmp_path)
    agent.record_report(
        node="gpu-node-1",
        gpu_id="GPU0",
        k8s_allocated_gb=40.0,
        vram_used_gb=0.5,
        vram_total_gb=80.0,
    )
    candidates = agent.reclaim_candidates()
    assert len(candidates) == 1
    assert candidates[0]["k8sAllocatedGb"] == pytest.approx(40.0)
    assert candidates[0]["reusableGb"] == pytest.approx(79.5)
    assert "quota_held_memory_free" in candidates[0]["diagnostics"]


def test_busy_gpu_is_not_a_reclaim_candidate(tmp_path):
    agent = make(tmp_path)
    agent.record_report(
        node="gpu-node-1",
        gpu_id="GPU0",
        k8s_allocated_gb=40.0,
        vram_used_gb=60.0,
        vram_total_gb=80.0,
    )
    assert agent.reclaim_candidates() == []


def test_asleep_without_resume_cost_is_flagged(tmp_path):
    agent = make(tmp_path)
    report = agent.record_report(
        node="gpu-node-2", gpu_id="GPU0", sleep_state="asleep", vram_total_gb=80.0
    )
    assert "RESUME_COST_UNMEASURED" in report["diagnostics"]


def test_invalid_sleep_state_and_source_rejected(tmp_path):
    agent = make(tmp_path)
    with pytest.raises(ValueError):
        agent.record_report(node="n", gpu_id="GPU0", sleep_state="hibernating")
    with pytest.raises(ValueError):
        agent.record_report(node="n", gpu_id="GPU0", source="guessed")


def test_latest_report_wins_per_gpu(tmp_path):
    agent = make(tmp_path)
    agent.record_report(
        node="n1", gpu_id="GPU0", vram_used_gb=70.0, vram_total_gb=80.0,
        reported_at="2026-12-14T00:00:00+00:00",
    )
    agent.record_report(
        node="n1", gpu_id="GPU0", vram_used_gb=1.0, vram_total_gb=80.0,
        reported_at="2026-12-14T01:00:00+00:00",
    )
    latest = agent.latest_per_gpu()
    assert len(latest) == 1
    assert latest[0]["vramUsedGb"] == pytest.approx(1.0)


def test_summary_counts_unknowns(tmp_path):
    agent = make(tmp_path)
    agent.record_report(node="n1", gpu_id="GPU0", vram_used_gb=1.0, vram_total_gb=80.0)
    agent.record_report(node="n1", gpu_id="GPU1")
    agent.record_report(node="n2", gpu_id="GPU0", sleep_state="asleep", vram_total_gb=80.0)

    summary = agent.summary()
    assert summary["gpuCount"] == 3
    assert summary["nodes"] == ["n1", "n2"]
    assert summary["asleep"] == 1
    assert summary["unknownVram"] == 2
    assert summary["unknownQuota"] == 3
    assert summary["totalReusableGb"] == pytest.approx(79.0)


def test_parse_nvidia_smi_csv():
    gpus = nga.parse_nvidia_smi_csv(
        "0, 1024, 81920\n1, 0, 81920\n"
    )
    assert gpus[0]["gpuId"] == "GPU0"
    assert gpus[0]["vramUsedGb"] == pytest.approx(1.0)
    assert gpus[1]["vramUsedGb"] == pytest.approx(0.0)


def test_parse_nvidia_smi_handles_unavailable_memory():
    gpus = nga.parse_nvidia_smi_csv("0, N/A, 81920\n")
    assert gpus[0]["vramUsedGb"] is None
    assert gpus[0]["vramTotalGb"] == pytest.approx(80.0)


def test_cli_reports_unavailable_without_gpu(capsys, monkeypatch):
    monkeypatch.setattr(nga, "collect_from_nvidia_smi", lambda timeout=10: [])
    code = nga.main(["--node", "n1", "--print-only"])
    assert code == 1
    assert '"status": "unavailable"' in capsys.readouterr().out
