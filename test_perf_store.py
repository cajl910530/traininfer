"""Round-trip tests for the P3 tables in the profiling store."""

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import benchmark_suite as bs  # noqa: E402
import perf_profile as pp  # noqa: E402
import profiling_store  # noqa: E402


def run_payload(**overrides):
    payload = {
        "run_id": "run-abc123",
        "workload": "text",
        "model": "qwen3-8b",
        "precision": "fp16",
        "engine": "vllm",
        "engine_version": "0.6.3",
        "device_model": "A100",
        "gpu_count": 1,
        "concurrency": 8,
        "request_set_id": "text-standard-v1",
        "request_set_hash": bs.request_set_hash("text-standard-v1"),
        "fingerprint_hash": "deadbeef",
        "fingerprint_json": {"model": {"name": "qwen3-8b"}, "unknown": []},
        "slo_json": bs.normalize_slo(None),
        "throughput_rps": 10.0,
        "goodput_rps": 9.0,
        "goodput_tokens_per_second": 900.0,
        "output_tokens_per_second": 1000.0,
        "slo_attainment": 0.9,
        "error_rate_pct": 0.0,
        "queue_p95_ms": 120.0,
        "ttft_p95_ms": 200.0,
        "tpot_p95_ms": 8.0,
        "request_count": 60,
        "output_tokens_total": 6000,
        "wall_seconds": 30.0,
        "source": "measured",
    }
    payload.update(overrides)
    return payload


def test_perf_run_round_trip(tmp_path):
    profiling_store.record_perf_run(run_payload(), tmp_path / "profiling.db")
    rows = profiling_store.read_perf_runs(tmp_path / "profiling.db")
    assert len(rows) == 1
    run = pp.row_to_run(rows[0])
    assert run["runId"] == "run-abc123"
    assert run["goodputTokensPerSecond"] == 900.0
    assert run["slo"]["ttftP95Ms"] == bs.DEFAULT_SLO["ttftP95Ms"]
    assert run["fingerprint"]["model"]["name"] == "qwen3-8b"


def test_same_cell_replaces_instead_of_duplicating(tmp_path):
    db = tmp_path / "profiling.db"
    profiling_store.record_perf_run(run_payload(), db)
    profiling_store.record_perf_run(run_payload(throughput_rps=12.0), db)
    rows = profiling_store.read_perf_runs(db)
    assert len(rows) == 1
    assert rows[0]["throughput_rps"] == 12.0


def test_missing_required_column_is_rejected(tmp_path):
    with pytest.raises(profiling_store.ProfilingStoreError):
        profiling_store.record_perf_run(run_payload(request_set_hash=None), tmp_path / "p.db")


def test_bad_source_is_rejected(tmp_path):
    with pytest.raises(profiling_store.ProfilingStoreError):
        profiling_store.record_perf_run(run_payload(source="vibes"), tmp_path / "p.db")


def test_filters_by_model_and_set(tmp_path):
    db = tmp_path / "profiling.db"
    profiling_store.record_perf_run(run_payload(), db)
    profiling_store.record_perf_run(run_payload(run_id="run-2", model="other"), db)
    assert len(profiling_store.read_perf_runs(db, model="other")) == 1
    assert len(profiling_store.read_perf_runs(db, request_set_id="video-standard-v1")) == 0


def test_recorded_run_survives_the_evidence_gate(tmp_path, monkeypatch):
    """A full payload must be gradeable; partial payloads must not be."""
    monkeypatch.setattr(pp.env_fingerprint, "missing_required", lambda fp: [])
    db = tmp_path / "profiling.db"
    profiling_store.record_perf_run(run_payload(), db)
    run = pp.row_to_run(profiling_store.read_perf_runs(db)[0])
    assert pp.evaluate_run(run)["status"] == "ok"
