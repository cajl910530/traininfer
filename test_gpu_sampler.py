#!/usr/bin/env python3
"""Tests for the node-level GPU sampler.

The sampler must never invent data, so most of these tests are about what it
*refuses* to do: no nvidia-smi -> no rows; unreadable cluster state -> owner
``unknown`` rather than ``idle``.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))
sys.path.insert(0, str(ROOT / "scripts" / "collect"))

import gpu_sampler  # noqa: E402


GPU_CSV = "0, GPU-abc, NVIDIA GeForce RTX 4090, 73, 18432, 24564, 61, 210.5"
APP_CSV = "GPU-abc, 4242, 18000, python"


class FakeReader:
    def __init__(self, gpus_csv=GPU_CSV, apps_csv=APP_CSV, fail=None):
        self.gpus_csv = gpus_csv
        self.apps_csv = apps_csv
        self.fail = fail

    def read_gpus(self):
        if self.fail:
            raise gpu_sampler.SamplerError(self.fail)
        return _parse(self.gpus_csv)

    def read_apps(self):
        return _parse_apps(self.apps_csv)


def _parse(csv_text):
    readings = []
    for line in csv_text.splitlines():
        if not line.strip():
            continue
        parts = [p.strip() for p in line.split(",")]
        values = {
            "utilization": gpu_sampler._parse_float(parts[3]),
            "memory_used": gpu_sampler._parse_float(parts[4]),
            "memory_total": gpu_sampler._parse_float(parts[5]),
            "temperature": gpu_sampler._parse_float(parts[6]),
            "power": gpu_sampler._parse_float(parts[7]),
        }
        readings.append(
            gpu_sampler.GpuReading(
                index=parts[0],
                uuid=parts[1],
                name=parts[2],
                utilization_pct=values["utilization"],
                memory_used_mb=values["memory_used"],
                memory_total_mb=values["memory_total"],
                temperature_c=values["temperature"],
                power_w=values["power"],
                missing_fields=[k for k, v in values.items() if v is None],
            )
        )
    return readings


def _parse_apps(csv_text):
    apps = []
    for line in csv_text.splitlines():
        if not line.strip():
            continue
        parts = [p.strip() for p in line.split(",")]
        apps.append(
            gpu_sampler.ComputeApp(
                gpu_uuid=parts[0],
                pid=parts[1],
                used_memory_mb=gpu_sampler._parse_float(parts[2]),
                process_name=parts[3],
            )
        )
    return apps


class FakeSidecar:
    def __init__(self, ready=None):
        self.ready = ready or {"sdmai-vllm": 1, "sdmai-wan22": 0, "sdmai-grpo": 0}

    def deployment_ready_replicas(self, name):
        return self.ready.get(name)


def make_config(tmp_path, **kwargs):
    return gpu_sampler.SamplerConfig(
        data_dir=tmp_path,
        node_uid="node-a",
        pool_id="pool-a",
        collector_id="test-collector",
        **kwargs,
    )


def read_samples(db_path):
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute("SELECT * FROM device_samples")]


def read_gpu_usage(db_path):
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute("SELECT * FROM gpu_usage")]


# ---------------------------------------------------------------------------
# owner resolution
# ---------------------------------------------------------------------------


def test_single_ready_workload_owns_the_gpu():
    decision = gpu_sampler.resolve_owner(
        gpu_uuid="GPU-abc",
        apps=[],
        ready_workloads={"sdmai-vllm": 1, "sdmai-wan22": 0},
        workload_map={"sdmai-vllm": "text", "sdmai-wan22": "video"},
        sidecar_ok=True,
        handoff_phase=None,
        handoff_readable=True,
    )
    assert decision.owner == "text"


def test_no_workload_and_no_process_is_idle():
    decision = gpu_sampler.resolve_owner(
        gpu_uuid="GPU-abc",
        apps=[],
        ready_workloads={"sdmai-vllm": 0, "sdmai-wan22": 0},
        workload_map={"sdmai-vllm": "text", "sdmai-wan22": "video"},
        sidecar_ok=True,
        handoff_phase=None,
        handoff_readable=True,
    )
    assert decision.owner == "idle"


def test_unreadable_cluster_is_unknown_not_idle():
    decision = gpu_sampler.resolve_owner(
        gpu_uuid="GPU-abc",
        apps=[],
        ready_workloads={"sdmai-vllm": None},
        workload_map={"sdmai-vllm": "text"},
        sidecar_ok=False,
        handoff_phase=None,
        handoff_readable=True,
    )
    assert decision.owner == "unknown"


def test_unreadable_handoff_state_is_unknown():
    decision = gpu_sampler.resolve_owner(
        gpu_uuid="GPU-abc",
        apps=[],
        ready_workloads={"sdmai-vllm": 0},
        workload_map={"sdmai-vllm": "text"},
        sidecar_ok=True,
        handoff_phase=None,
        handoff_readable=False,
    )
    assert decision.owner == "unknown"


def test_two_ready_workloads_is_ambiguous():
    decision = gpu_sampler.resolve_owner(
        gpu_uuid="GPU-abc",
        apps=[],
        ready_workloads={"sdmai-vllm": 1, "sdmai-wan22": 1},
        workload_map={"sdmai-vllm": "text", "sdmai-wan22": "video"},
        sidecar_ok=True,
        handoff_phase=None,
        handoff_readable=True,
    )
    assert decision.owner == "unknown"


def test_orphan_compute_process_is_unknown():
    decision = gpu_sampler.resolve_owner(
        gpu_uuid="GPU-abc",
        apps=[gpu_sampler.ComputeApp("GPU-abc", "1", 100.0, "python")],
        ready_workloads={"sdmai-vllm": 0},
        workload_map={"sdmai-vllm": "text"},
        sidecar_ok=True,
        handoff_phase=None,
        handoff_readable=True,
    )
    assert decision.owner == "unknown"


def test_active_handoff_wins_over_workloads():
    decision = gpu_sampler.resolve_owner(
        gpu_uuid="GPU-abc",
        apps=[],
        ready_workloads={"sdmai-vllm": 1},
        workload_map={"sdmai-vllm": "text"},
        sidecar_ok=True,
        handoff_phase="DRAIN",
        handoff_readable=True,
    )
    assert decision.owner == "transition"


# ---------------------------------------------------------------------------
# nvidia-smi parsing
# ---------------------------------------------------------------------------


def test_parse_float_handles_not_available():
    assert gpu_sampler._parse_float("[N/A]") is None
    assert gpu_sampler._parse_float("") is None
    assert gpu_sampler._parse_float(" 73 ") == 73.0


def test_missing_nvidia_smi_writes_nothing(tmp_path):
    config = make_config(tmp_path)
    with pytest.raises(gpu_sampler.SamplerError):
        gpu_sampler.collect_once(config, reader=FakeReader(fail="nvidia-smi not found"))
    assert not config.device_db.exists()
    assert not config.profiling_db.exists()


def test_core_fields_missing_are_skipped(tmp_path):
    config = make_config(tmp_path)
    reader = FakeReader(gpus_csv="0, GPU-abc, RTX, [N/A], [N/A], 24564, 61, 210.5")
    report = gpu_sampler.collect_once(config, reader=reader, sidecar=FakeSidecar())
    assert report["written"] == []
    assert report["skipped"][0]["reason"] == "core telemetry missing"
    assert not config.device_db.exists()


# ---------------------------------------------------------------------------
# end to end
# ---------------------------------------------------------------------------


def test_sample_is_persisted_to_both_stores(tmp_path, monkeypatch):
    monkeypatch.setattr(gpu_sampler, "active_handoff_phase", lambda db: (None, True))
    config = make_config(tmp_path)
    report = gpu_sampler.collect_once(config, reader=FakeReader(), sidecar=FakeSidecar())

    assert report["written"][0]["owner"] == "text"
    samples = read_samples(config.device_db)
    assert len(samples) == 1
    assert samples[0]["owner"] == "text"
    assert samples[0]["busy_pct"] == 73.0
    assert json.loads(samples[0]["metadata_json"])["poolId"] == "pool-a"

    usage = read_gpu_usage(config.profiling_db)
    assert len(usage) == 1
    assert usage[0]["source"] == "measured"
    assert usage[0]["utilization"] == 73.0
    assert usage[0]["memory_used_gb"] == pytest.approx(18.0)


def test_dry_run_writes_nothing(tmp_path, monkeypatch):
    monkeypatch.setattr(gpu_sampler, "active_handoff_phase", lambda db: (None, True))
    config = make_config(tmp_path, dry_run=True)
    report = gpu_sampler.collect_once(config, reader=FakeReader(), sidecar=FakeSidecar())
    assert report["written"][0]["dryRun"] is True
    assert not config.device_db.exists()
    assert not config.profiling_db.exists()


def test_partial_quality_when_optional_fields_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(gpu_sampler, "active_handoff_phase", lambda db: (None, True))
    config = make_config(tmp_path)
    reader = FakeReader(gpus_csv="0, GPU-abc, RTX, 40, 1024, 24564, [N/A], [N/A]")
    report = gpu_sampler.collect_once(config, reader=reader, sidecar=FakeSidecar())
    assert report["written"][0]["quality"] == "partial"
    samples = read_samples(config.device_db)
    assert samples[0]["quality"] == "partial"
    assert "temperature" in json.loads(samples[0]["metadata_json"])["missingFields"]


def test_workload_map_override(tmp_path, monkeypatch):
    monkeypatch.setattr(gpu_sampler, "active_handoff_phase", lambda db: (None, True))
    config = make_config(tmp_path, workload_map={"sdmai-wan22": "video"})
    sidecar = FakeSidecar(ready={"sdmai-wan22": 1})
    report = gpu_sampler.collect_once(config, reader=FakeReader(), sidecar=sidecar)
    assert report["written"][0]["owner"] == "video"
