#!/usr/bin/env python3
"""P5-4 启动成本测量的行为约束：门禁、分段、不伪造、必恢复。"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent / "console"))

import handoff_driver  # noqa: E402
import profiling_store  # noqa: E402
import startup_profile  # noqa: E402


class FakeBackend:
    """Minimal cluster double: replica counts, pod list, declared mounts."""

    def __init__(self, uid="sdmai-vllm", replicas=1, mounts=None, never_ready=False):
        self.uid = uid
        self.replicas = {uid: replicas}
        self.ready = {uid: replicas}
        self.mounts = mounts if mounts is not None else ["/root/.cache", "/diagnostics"]
        self.scale_calls = []
        self.never_ready = never_ready

    def deployment(self, uid):
        ready = 0 if self.never_ready else self.ready.get(uid, 0)
        return {
            "replicas": self.replicas.get(uid, 0),
            "readyReplicas": ready,
            "availableReplicas": ready,
            "resourceVersion": "1",
        }

    def scale(self, uid, replicas):
        self.scale_calls.append((uid, replicas))
        self.replicas[uid] = replicas
        self.ready[uid] = replicas

    def pods(self, uid):
        return [] if self.replicas.get(uid, 0) == 0 else [{"metadata": {"name": "p1"}}]

    def cache_mounts(self, uid):
        return list(self.mounts)


def workloads():
    return handoff_driver.default_workloads()


def make_config(tmp_path, **kwargs):
    params = dict(
        workload_uid="sdmai-vllm",
        data_dir=Path(tmp_path),
        requests=4,
        max_tokens=8,
        poll_interval_s=0.0,
        ready_timeout_s=1.0,
        scale_down_timeout_s=1.0,
        first_request_timeout_s=5.0,
        first_retry_delay_s=0.0,
    )
    params.update(kwargs)
    return startup_profile.StartupConfig(**params)


class FakeHttp:
    def __init__(self, fail_first=0):
        self.fail_first = fail_first
        self.calls = 0

    def __call__(self, url, payload, timeout):
        self.calls += 1
        if self.calls <= self.fail_first:
            raise OSError("connection refused")
        return {"choices": [{"message": {"content": "ok"}}], "usage": {"completion_tokens": 2}}


def test_gate_closed_changes_nothing(monkeypatch, tmp_path):
    monkeypatch.delenv("TRAININFER_STARTUP_EXECUTION", raising=False)
    backend = FakeBackend()
    with pytest.raises(startup_profile.StartupProfileBlocked):
        startup_profile.run_startup_profile(
            make_config(tmp_path), backend, workloads(), confirm=True
        )
    assert backend.scale_calls == []


def test_confirm_required(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_STARTUP_EXECUTION", "1")
    backend = FakeBackend()
    with pytest.raises(startup_profile.StartupProfileBlocked):
        startup_profile.run_startup_profile(
            make_config(tmp_path), backend, workloads(), confirm=False
        )
    assert backend.scale_calls == []


def test_video_workload_is_refused(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_STARTUP_EXECUTION", "1")
    config = make_config(tmp_path, workload_uid="sdmai-wan22")
    with pytest.raises(startup_profile.StartupProfileError):
        startup_profile.run_startup_profile(
            config, FakeBackend(uid="sdmai-wan22"), workloads(), confirm=True
        )


def test_cold_profile_reports_phases_and_restores(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_STARTUP_EXECUTION", "1")
    backend = FakeBackend(replicas=1)
    recorded = []
    report = startup_profile.run_startup_profile(
        make_config(tmp_path),
        backend,
        workloads(),
        confirm=True,
        http=FakeHttp(),
        recorder=recorded.append,
    )

    assert report["status"] == "ok"
    assert report["readySeconds"] is not None
    assert report["coldTotalSeconds"] is not None
    assert report["readyToFirstSuccessSeconds"] is not None
    assert report["firstRequestMs"] >= 0
    assert report["warm"]["requests"] == 4
    # 首次请求单独记，不混进稳态
    assert report["coldToWarmLatencyRatio"] is not None
    assert report["evidence"]["state"] == "mounted"
    assert "/root/.cache" in report["evidence"]["cacheMounts"]
    # 收尾必须还原到测量前的副本数
    assert backend.replicas["sdmai-vllm"] == 1
    assert ("sdmai-vllm", 1) in backend.scale_calls
    assert report["restored"] is True
    assert recorded and recorded[0]["status"] == "ok"


def test_pre_first_success_failures_are_counted(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_STARTUP_EXECUTION", "1")
    report = startup_profile.run_startup_profile(
        make_config(tmp_path),
        FakeBackend(),
        workloads(),
        confirm=True,
        http=FakeHttp(fail_first=2),
    )
    assert report["status"] == "ok"
    assert report["preFirstSuccessFailures"] == 2


def test_no_first_success_refuses_to_publish(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_STARTUP_EXECUTION", "1")

    class DeadHttp:
        def __call__(self, url, payload, timeout):
            raise OSError("connection refused")

    backend = FakeBackend()
    recorded = []
    report = startup_profile.run_startup_profile(
        make_config(tmp_path),
        backend,
        workloads(),
        confirm=True,
        http=DeadHttp(),
        recorder=recorded.append,
    )
    assert report["status"] == "first_request_failed"
    assert "coldTotalSeconds" not in report
    assert recorded == []
    assert backend.replicas["sdmai-vllm"] == 1


def test_unknown_cache_state_is_not_absent(tmp_path):
    class NoReader:
        pass

    evidence = startup_profile.cache_evidence(NoReader(), "sdmai-vllm")
    assert evidence["state"] == "unknown"
    assert evidence["reason"] == "backend_has_no_cache_mount_reader"


def test_no_mounts_means_absent():
    class Empty:
        def cache_mounts(self, uid):
            return []

    assert startup_profile.cache_evidence(Empty(), "x")["state"] == "absent"


def test_classify_mounts_separates_cache_and_model():
    classified = startup_profile.classify_mounts(
        ["/root/.cache", "/opt/vllm/vllm_model", "/diagnostics", "/usr/local/cuda"]
    )
    assert classified["cacheMounts"] == ["/root/.cache"]
    assert classified["modelMounts"] == ["/opt/vllm/vllm_model"]


def test_compare_arms_needs_both():
    out = startup_profile.compare_arms({"status": "ok"}, None)
    assert out["status"] == "insufficient_arms"
    assert out["delta"] is None


def test_compare_arms_rejects_mismatched_config():
    cold = {"status": "ok", "workload": "sdmai-vllm", "model": "qwen", "coldTotalSeconds": 300.0,
            "evidence": {"state": "mounted"}, "firstRequestMs": 900.0}
    warm = {"status": "ok", "workload": "sdmai-vllm", "model": "other", "coldTotalSeconds": 20.0,
            "evidence": {"state": "mounted"}, "firstRequestMs": 200.0}
    out = startup_profile.compare_arms(cold, warm)
    assert out["status"] == "arms_not_comparable"
    assert out["delta"] is None


def test_compare_arms_reports_negative_saving_honestly():
    cold = {"status": "ok", "workload": "sdmai-vllm", "model": "qwen", "coldTotalSeconds": 300.0,
            "readySeconds": 280.0, "evidence": {"state": "mounted"}, "firstRequestMs": 900.0}
    warm = {"status": "ok", "workload": "sdmai-vllm", "model": "qwen", "coldTotalSeconds": 320.0,
            "readySeconds": 300.0, "evidence": {"state": "mounted"}, "firstRequestMs": 950.0}
    out = startup_profile.compare_arms(cold, warm)
    assert out["status"] == "ok"
    assert out["delta"]["savedSeconds"] == -20.0
    assert out["delta"]["savedPct"] < 0


def test_store_refuses_non_ok_profile(tmp_path):
    db = Path(tmp_path) / "profiling.db"
    with pytest.raises(profiling_store.ProfilingStoreError):
        profiling_store.record_startup_profile(
            {"status": "first_request_failed", "workload": "sdmai-vllm", "arm": "cold"}, db
        )


def test_store_roundtrip(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_STARTUP_EXECUTION", "1")
    db = Path(tmp_path) / "profiling.db"
    report = startup_profile.run_startup_profile(
        make_config(tmp_path), FakeBackend(), workloads(), confirm=True, http=FakeHttp()
    )
    profiling_store.record_startup_profile(report, db)
    rows = profiling_store.read_startup_profiles(db, workload="sdmai-vllm")
    assert len(rows) == 1
    assert rows[0]["arm"] == "cold"
    assert rows[0]["cache_state"] == "mounted"
    assert rows[0]["ready_seconds"] is not None
    assert rows[0]["source"] == "measured"


# --- passive observation -------------------------------------------------
#
# A tidal cluster reconciles replicas every minute, so the active probe's own
# scale-down gets reverted underneath it and the probe ends up timing the
# controller instead of the workload.  These tests pin the read-only mode:
# never scale, take readiness from the API server, and refuse to publish a cold
# start the probe did not actually witness.

import datetime as _dt  # noqa: E402


def _ts(epoch):
    return _dt.datetime.fromtimestamp(epoch, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class ObserveBackend:
    """Serves a scripted sequence of pod lists; records any scale attempt."""

    def __init__(self, pods_sequence, mounts=("/root/.cache",)):
        self._sequence = [list(item) for item in pods_sequence]
        self.mounts = list(mounts)
        self.scale_calls = []
        self.pod_calls = 0

    def deployment(self, uid):
        return {"replicas": 1, "readyReplicas": 1, "availableReplicas": 1, "resourceVersion": "1"}

    def scale(self, uid, replicas):  # pragma: no cover - must never be called
        self.scale_calls.append((uid, replicas))

    def pods(self, uid):
        self.pod_calls += 1
        if len(self._sequence) > 1:
            return self._sequence.pop(0)
        return self._sequence[0] if self._sequence else []

    def cache_mounts(self, uid):
        return list(self.mounts)


def _pod(name, created_epoch, ready_epoch=None, node="sdmai"):
    conditions = [{"type": "Initialized", "status": "True"}]
    if ready_epoch is None:
        conditions.append({"type": "Ready", "status": "False", "reason": "ContainersNotReady"})
    else:
        conditions.append({"type": "Ready", "status": "True", "lastTransitionTime": _ts(ready_epoch)})
    return {
        "metadata": {
            "name": name,
            "creationTimestamp": _ts(created_epoch),
            "ownerReferences": [{"kind": "ReplicaSet", "name": "sdmai-vllm-bc954fbcd"}],
        },
        "spec": {"nodeName": node},
        "status": {"phase": "Running", "startTime": _ts(created_epoch), "conditions": conditions},
    }


def _witnessed(created, ready, name="p1"):
    """Pod list seen *before* readiness, then the same pod ready."""
    return [[_pod(name, created)], [_pod(name, created, ready)]]


def test_observe_never_scales_and_needs_no_gate(monkeypatch, tmp_path):
    monkeypatch.delenv("TRAININFER_STARTUP_EXECUTION", raising=False)
    now = _dt.datetime.now(_dt.timezone.utc).timestamp()
    backend = ObserveBackend(_witnessed(now - 30, now - 5))
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path), backend, workloads(), http=FakeHttp()
    )
    assert backend.scale_calls == []
    assert report["mode"] == "passive-observe"
    assert report["status"] == "ok"
    assert report["joinedAfterReady"] is False


def test_observe_takes_readiness_from_api_transition(tmp_path):
    now = _dt.datetime.now(_dt.timezone.utc).timestamp()
    created, ready = now - 300, now - 180
    backend = ObserveBackend(_witnessed(created, ready))
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path), backend, workloads(), http=FakeHttp()
    )
    # 120s is creationTimestamp -> Ready lastTransitionTime, not polling latency.
    assert report["readySeconds"] == 120.0
    assert report["readyToFirstSuccessSeconds"] is not None
    assert report["coldTotalSeconds"] >= report["readySeconds"]
    assert report["firstRequestIsCold"] is True


def test_observe_leaves_scale_to_zero_null(tmp_path):
    now = _dt.datetime.now(_dt.timezone.utc).timestamp()
    backend = ObserveBackend(_witnessed(now - 200, now - 100))
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path), backend, workloads(), http=FakeHttp()
    )
    assert report["scaleToZeroSeconds"] is None
    assert report["scaleToZeroReason"]
    assert report["scaleActions"] == []


def test_observe_joining_after_ready_publishes_no_cold_cost(tmp_path):
    """The probe saw the pod already ready: it never witnessed the cold start."""
    now = _dt.datetime.now(_dt.timezone.utc).timestamp()
    backend = ObserveBackend([[_pod("p1", now - 200, now - 100)]])
    recorded = []
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path), backend, workloads(), http=FakeHttp(), recorder=recorded.append
    )
    assert report["joinedAfterReady"] is True
    assert report["status"] == "partial"
    assert report["readySeconds"] == 100.0          # API fact, still valid
    assert report["readyToFirstSuccessSeconds"] is None
    assert report["coldTotalSeconds"] is None
    assert report["coldToWarmLatencyRatio"] is None
    assert report["firstRequestIsCold"] is False
    assert report["coldTotalLowerBoundSeconds"] == 100.0
    assert report["coldTotalUpperBoundSeconds"] >= 200.0
    assert recorded == []                            # nothing written to the store


def test_observe_without_pod_reports_no_pod(tmp_path):
    backend = ObserveBackend([[]])
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path), backend, workloads(), http=FakeHttp()
    )
    assert report["status"] == "no_pod"
    assert "readySeconds" not in report


def test_observe_pod_disappearing_publishes_nothing(tmp_path):
    now = _dt.datetime.now(_dt.timezone.utc).timestamp()
    backend = ObserveBackend([[_pod("p1", now - 60)], []])
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path, ready_timeout_s=2.0), backend, workloads(), http=FakeHttp()
    )
    assert report["status"] == "pod_disappeared"
    assert "coldTotalSeconds" not in report


def test_observe_ready_timeout_publishes_nothing(tmp_path):
    now = _dt.datetime.now(_dt.timezone.utc).timestamp()
    backend = ObserveBackend([[_pod("p1", now - 60)]])
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path, ready_timeout_s=0.2, poll_interval_s=0.01),
        backend,
        workloads(),
        http=FakeHttp(),
    )
    assert report["status"] == "ready_timeout"
    assert "coldTotalSeconds" not in report


def test_observe_first_request_failure_publishes_nothing(tmp_path):
    now = _dt.datetime.now(_dt.timezone.utc).timestamp()
    backend = ObserveBackend(_witnessed(now - 200, now - 100))

    class DeadHttp:
        def __call__(self, url, payload, timeout):
            raise OSError("connection refused")

    report = startup_profile.observe_startup_profile(
        make_config(tmp_path, first_request_timeout_s=0.2, first_retry_delay_s=0.01),
        backend,
        workloads(),
        http=DeadHttp(),
    )
    assert report["status"] == "first_request_failed"
    assert "coldTotalSeconds" not in report
    assert "readyToFirstSuccessSeconds" not in report


def test_observe_anchors_on_newest_pod(tmp_path):
    now = _dt.datetime.now(_dt.timezone.utc).timestamp()
    old = _pod("old", now - 900, now - 800)
    new = _pod("new", now - 120)
    backend = ObserveBackend([[old, new], [old, _pod("new", now - 120, now - 60)]])
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path), backend, workloads(), http=FakeHttp()
    )
    assert report["pod"]["name"] == "new"
    assert report["readySeconds"] == 60.0


def test_observe_pod_without_creation_timestamp_refuses(tmp_path):
    pod = _pod("p1", 0)
    pod["metadata"]["creationTimestamp"] = None
    backend = ObserveBackend([[pod]])
    report = startup_profile.observe_startup_profile(
        make_config(tmp_path), backend, workloads(), http=FakeHttp()
    )
    assert report["status"] == "no_pod_created_timestamp"
    assert "readySeconds" not in report


def test_observe_video_workload_is_refused(tmp_path):
    with pytest.raises(startup_profile.StartupProfileError):
        startup_profile.observe_startup_profile(
            make_config(tmp_path, workload_uid="sdmai-wan22"),
            ObserveBackend([[]]),
            workloads(),
            http=FakeHttp(),
        )


def test_store_refuses_probe_that_joined_after_ready(tmp_path):
    """The store is the last line of defence against a late probe's fake cold cost."""
    db = Path(tmp_path) / "profiling.db"
    with pytest.raises(profiling_store.ProfilingStoreError):
        profiling_store.record_startup_profile(
            {
                "status": "ok",
                "workload": "sdmai-vllm",
                "arm": "cold",
                "joinedAfterReady": True,
                "coldTotalSeconds": 212.05,
            },
            db,
        )
    assert profiling_store.read_startup_profiles(db) == []


def test_compare_arms_refuses_partial_cold_arm():
    cold = {
        "status": "partial",
        "workload": "sdmai-vllm",
        "model": "qwen3-coder:30b",
        "coldTotalSeconds": None,
        "readySeconds": 141.0,
    }
    warm = {
        "status": "ok",
        "workload": "sdmai-vllm",
        "model": "qwen3-coder:30b",
        "coldTotalSeconds": 90.0,
        "readySeconds": 80.0,
    }
    result = startup_profile.compare_arms(cold, warm)
    assert result["status"] == "arm_not_ok"
    assert result["delta"] is None
