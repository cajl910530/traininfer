#!/usr/bin/env python3
"""Tests for the exclusive-deployment baseline.

A benchmark that silently leaves production scaled down, or that records a
number nobody measured, is worse than no benchmark.  Most tests below are about
those two failure modes.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import exclusive_baseline as eb  # noqa: E402


class FakeBackend:
    def __init__(self, replicas, ready=None, pods=None, fail_scale=None):
        self.replicas = dict(replicas)
        self.ready = dict(ready or replicas)
        self._pods = {uid: (["pod"] if count else []) for uid, count in self.replicas.items()}
        if pods is not None:
            for uid, items in pods.items():
                self._pods[uid] = items
        self.fail_scale = fail_scale or set()
        self.scale_calls = []

    def deployment(self, uid):
        return {
            "replicas": self.replicas.get(uid, 0),
            "readyReplicas": self.ready.get(uid, 0),
        }

    def scale(self, uid, replicas):
        # fail_scale blocks *restoring* (scaling back up), which is the case the
        # runner must report as restoreFailed.
        if uid in self.fail_scale and replicas > 0:
            raise RuntimeError(f"scale {uid} blocked")
        self.scale_calls.append((uid, replicas))
        self.replicas[uid] = replicas
        self.ready[uid] = replicas
        self._pods[uid] = ["pod"] * replicas

    def pods(self, uid):
        return self._pods.get(uid, [])


def workloads():
    return {
        "sdmai-vllm": SimpleNamespace(kind="text", endpoint="http://vllm:8000", smoke_payload={"model": "qwen"}),
        "sdmai-wan22": SimpleNamespace(kind="video", endpoint="http://comfy:8188", smoke_payload={"1": {}}),
    }


def ok_http(url, payload, timeout):
    return {"choices": [{"message": {"content": "ok"}}], "usage": {"completion_tokens": 3}}


@pytest.fixture(autouse=True)
def open_gate(monkeypatch):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")


def config(tmp_path, **kwargs):
    return eb.BaselineConfig(mode="exclusive", workload_uid="sdmai-vllm", data_dir=tmp_path, **kwargs)


def test_gate_closed_refuses_before_touching_cluster(tmp_path, monkeypatch):
    monkeypatch.delenv("TRAININFER_BASELINE_EXECUTION", raising=False)
    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 1})
    with pytest.raises(eb.BaselineBlocked):
        eb.run_baseline(config(tmp_path), backend, workloads(), confirm=True, http=ok_http)
    assert backend.scale_calls == []


def test_missing_confirm_refuses(tmp_path):
    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 1})
    with pytest.raises(eb.BaselineBlocked):
        eb.run_baseline(config(tmp_path), backend, workloads(), confirm=False, http=ok_http)
    assert backend.scale_calls == []


def test_exclusive_mode_stops_other_workload_and_restores(tmp_path):
    recorded = []
    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 1})
    report = eb.run_baseline(
        config(tmp_path, requests=2),
        backend,
        workloads(),
        confirm=True,
        http=ok_http,
        recorder=recorded.append,
    )
    assert report["status"] == "ok"
    assert backend.scale_calls[0] == ("sdmai-wan22", 0)
    # Restored in the finally block, after the measurement.
    assert backend.replicas == {"sdmai-vllm": 1, "sdmai-wan22": 1}
    assert report["restored"] is True
    assert recorded[0]["mode"] == "exclusive-text"
    assert recorded[0]["source"] == "measured"


def test_tidal_mode_does_not_scale_anything(tmp_path):
    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 0})
    report = eb.run_baseline(
        eb.BaselineConfig(mode="tidal", workload_uid="sdmai-vllm", data_dir=tmp_path, requests=2),
        backend,
        workloads(),
        confirm=True,
        http=ok_http,
        recorder=lambda row: None,
    )
    assert report["status"] == "ok"
    assert backend.scale_calls == []
    assert report["restored"] is None


def test_no_successful_requests_writes_nothing(tmp_path):
    def failing(url, payload, timeout):
        raise OSError("connection refused")

    recorded = []
    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 0})
    report = eb.run_baseline(
        config(tmp_path, requests=2),
        backend,
        workloads(),
        confirm=True,
        http=failing,
        recorder=recorded.append,
    )
    assert report["status"] == "no_successful_requests"
    assert recorded == []
    assert report["measurement"]["failures"]


def test_failure_still_restores_replicas(tmp_path):
    def failing(url, payload, timeout):
        raise OSError("boom")

    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 1})
    report = eb.run_baseline(
        config(tmp_path, requests=1),
        backend,
        workloads(),
        confirm=True,
        http=failing,
        recorder=lambda row: None,
    )
    assert backend.replicas["sdmai-wan22"] == 1
    assert report["restored"] is True


def test_restore_failure_is_reported_loudly(tmp_path):
    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 1}, fail_scale={"sdmai-wan22"})
    report = eb.run_baseline(
        config(tmp_path, requests=1),
        backend,
        workloads(),
        confirm=True,
        http=ok_http,
        recorder=lambda row: None,
    )
    assert report["status"] == "restoreFailed"
    assert report["restored"] is False
    assert report["restoreErrors"]


def test_workload_not_ready_is_refused(tmp_path):
    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 0}, ready={"sdmai-vllm": 0})
    with pytest.raises(eb.BaselineError):
        eb.run_baseline(config(tmp_path, requests=1), backend, workloads(), confirm=True, http=ok_http)


def test_metrics_are_computed_from_real_latencies(tmp_path):
    recorded = []
    backend = FakeBackend({"sdmai-vllm": 1, "sdmai-wan22": 0})
    eb.run_baseline(
        config(tmp_path, requests=3),
        backend,
        workloads(),
        confirm=True,
        http=ok_http,
        recorder=recorded.append,
    )
    row = recorded[0]
    assert row["avg_latency"] is not None
    assert row["p95_latency"] is not None
    assert row["throughput"] is not None
    assert row["gpu_count"] == 1


def test_p95_uses_linear_interpolation():
    assert eb._p95([10.0]) == 10.0
    assert eb._p95([10.0, 20.0]) == pytest.approx(19.5)
    assert eb._p95([1.0, 2.0, 3.0, 4.0]) == pytest.approx(3.85)


def test_unknown_workload_is_rejected(tmp_path):
    backend = FakeBackend({"sdmai-vllm": 1})
    with pytest.raises(eb.BaselineError):
        eb.run_baseline(
            eb.BaselineConfig(mode="exclusive", workload_uid="nope", data_dir=tmp_path),
            backend,
            workloads(),
            confirm=True,
            http=ok_http,
        )
