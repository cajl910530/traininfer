#!/usr/bin/env python3
"""视频独占基线与 tidal-text 共存探测：只在真测到时才允许出数字。"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent / "console"))

import handoff_driver  # noqa: E402
import video_baseline  # noqa: E402

VIDEO = "sdmai-wan22"
TEXT = "sdmai-vllm"
WORKFLOW = {"prompt": {"1": {"class_type": "UNETLoader", "inputs": {"unet_name": "wan.safetensors"}}}}


class FakeBackend:
    def __init__(self, replicas=None, ready_kinds=None):
        self.replicas = dict(replicas or {VIDEO: 0, TEXT: 1})
        # 哪些 uid 能在多副本时真正 Ready
        self.ready_kinds = set(ready_kinds or {VIDEO, TEXT})
        self.scale_calls = []

    def deployment(self, uid):
        reps = self.replicas.get(uid, 0)
        ready = reps if (reps and uid in self.ready_kinds) else 0
        return {"replicas": reps, "readyReplicas": ready, "availableReplicas": ready, "resourceVersion": "7"}

    def scale(self, uid, replicas):
        self.scale_calls.append((uid, replicas))
        self.replicas[uid] = replicas

    def pods(self, uid):
        return [] if self.replicas.get(uid, 0) == 0 else [{"metadata": {"name": f"{uid}-pod"}}]


class FakeJobClient:
    def __init__(self, report):
        self.report = report
        self.specs = []

    def create(self, manifest):
        self.specs.append(manifest)
        return manifest

    def status(self, name):
        return {"succeeded": 1}

    def logs(self, name):
        return "\n".join(
            [
                "booting",
                "@@RESULT@@" + __import__("json").dumps(self.report),
            ]
        )


def make_config(tmp_path, **kwargs):
    params = dict(
        data_dir=Path(tmp_path),
        video_uid=VIDEO,
        text_uid=TEXT,
        workflow=WORKFLOW,
        requests=1,
        timeout_s=60.0,
        ready_timeout_s=1.0,
        poll_interval_s=0.0,
    )
    params.update(kwargs)
    return video_baseline.VideoBaselineConfig(**params)


def test_gate_and_confirm_required(monkeypatch, tmp_path):
    monkeypatch.delenv("TRAININFER_BASELINE_EXECUTION", raising=False)
    backend = FakeBackend()
    with pytest.raises(video_baseline.BaselineBlocked):
        video_baseline.run_video_baseline(
            make_config(tmp_path), backend, FakeJobClient({"latenciesMs": [1.0]}), confirm=True
        )
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    with pytest.raises(video_baseline.BaselineBlocked):
        video_baseline.run_video_baseline(
            make_config(tmp_path), backend, FakeJobClient({"latenciesMs": [1.0]}), confirm=False
        )
    assert backend.scale_calls == []


def test_video_baseline_records_measured_and_restores(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    backend = FakeBackend()
    recorded = []
    report = video_baseline.run_video_baseline(
        make_config(tmp_path),
        backend,
        FakeJobClient({"latenciesMs": [600000.0], "submitMs": [8.0], "failures": []}),
        confirm=True,
        recorder=recorded.append,
    )

    assert report["status"] == "ok"
    # 独占：必须先把文本停下，并等到 Pod 真的消失
    assert backend.scale_calls[0] == (TEXT, 0)
    assert report["textStopSeconds"] is not None
    metric = report["cardComparison"]
    assert metric["mode"] == "exclusive-video"
    assert metric["source"] == "measured"
    assert metric["avg_latency"] == 600000.0
    assert metric["throughput"] == pytest.approx(1 / 600.0, rel=1e-3)  # 落库保留 6 位
    assert report["videoStartupIncluded"] is False
    # 收尾还原到原始副本数
    assert backend.replicas == {VIDEO: 0, TEXT: 1}
    assert recorded and recorded[0]["mode"] == "exclusive-video"


def test_video_never_ready_is_not_a_measurement(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    backend = FakeBackend(ready_kinds={TEXT})  # 视频卡在启动
    recorded = []
    report = video_baseline.run_video_baseline(
        make_config(tmp_path),
        backend,
        FakeJobClient({"latenciesMs": [1.0]}),
        confirm=True,
        recorder=recorded.append,
    )
    assert report["status"] == "video_never_ready"
    assert "cardComparison" not in report
    assert recorded == []
    assert backend.replicas == {VIDEO: 0, TEXT: 1}


def test_job_failure_is_propagated_with_logs(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")

    class FailingJob:
        def create(self, manifest):
            return manifest

        def status(self, name):
            return {"failed": 1}

        def logs(self, name):
            return "RuntimeError: CUDA error: out of memory"

    recorded = []
    report = video_baseline.run_video_baseline(
        make_config(tmp_path), FakeBackend(), FailingJob(), confirm=True, recorder=recorded.append
    )
    assert report["status"] == "job_failed"
    assert "out of memory" in report["job"]["logsTail"]
    assert recorded == []


def test_tidal_text_blocked_when_both_cannot_be_ready(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    # 视频能起，文本起不来（配额互斥时就是这个形态）
    backend = FakeBackend(replicas={VIDEO: 0, TEXT: 0}, ready_kinds={VIDEO})
    recorded = []
    config = video_baseline.TidalTextConfig(**make_config(tmp_path).__dict__)
    report = video_baseline.run_tidal_text(
        config,
        backend,
        handoff_driver.default_workloads(),
        confirm=True,
        recorder=recorded.append,
    )
    assert report["status"] == "co_residency_blocked"
    assert "不存在可测" in report["message"]
    assert recorded == []
    assert backend.replicas == {VIDEO: 0, TEXT: 0}


def test_tidal_text_measures_only_when_co_resident(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    backend = FakeBackend(replicas={VIDEO: 1, TEXT: 1})
    recorded = []

    def fake_http(url, payload, timeout):
        return {"choices": [{"message": {"content": "ok"}}], "usage": {"completion_tokens": 10}}

    config = video_baseline.TidalTextConfig(
        **{**make_config(tmp_path).__dict__, "text_requests": 4}
    )
    report = video_baseline.run_tidal_text(
        config,
        backend,
        handoff_driver.default_workloads(),
        confirm=True,
        http=fake_http,
        recorder=recorded.append,
        companion_probe=lambda: {"accepting": True, "reason": "reached_validator_empty_prompt_rejected"},
    )
    assert report["status"] == "ok"
    assert report["coResidencyKind"] == "companion_accepting_jobs"
    assert report["coResidencySeconds"] is not None
    metric = report["cardComparison"]
    assert metric["mode"] == "tidal-text"
    assert metric["source"] == "measured"
    assert report["measurement"]["tokens"] == 40
    assert recorded and recorded[0]["mode"] == "tidal-text"
    assert backend.replicas == {VIDEO: 1, TEXT: 1}


def test_tidal_text_without_successful_request_is_refused(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    backend = FakeBackend(replicas={VIDEO: 1, TEXT: 1})
    recorded = []

    def dead_http(url, payload, timeout):
        raise OSError("connection refused")

    config = video_baseline.TidalTextConfig(**make_config(tmp_path).__dict__)
    report = video_baseline.run_tidal_text(
        config,
        backend,
        handoff_driver.default_workloads(),
        confirm=True,
        http=dead_http,
        recorder=recorded.append,
    )
    assert report["status"] == "no_successful_requests"
    assert recorded == []


# --- "both Ready" is not "both working" ----------------------------------
#
# A companion that is resident but refuses submissions still holds its card, so
# the text number is "text beside an idle reservation", not the contended figure
# the tidal claim rests on.  Such a number must never reach the baseline store.


def _co_resident_backend():
    return FakeBackend(replicas={VIDEO: 1, TEXT: 1})


def _ok_http(url, payload, timeout):
    return {"choices": [{"message": {"content": "ok"}}], "usage": {"completion_tokens": 10}}


def test_tidal_text_not_persisted_when_companion_is_gated(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    recorded = []
    config = video_baseline.TidalTextConfig(
        **{**make_config(tmp_path).__dict__, "text_requests": 4}
    )
    report = video_baseline.run_tidal_text(
        config,
        _co_resident_backend(),
        handoff_driver.default_workloads(),
        confirm=True,
        http=_ok_http,
        recorder=recorded.append,
        companion_probe=lambda: {"accepting": False, "reason": "submission_gate_rejected"},
    )
    assert report["status"] == "companion_not_accepting_jobs"
    assert report["coResidencyKind"] == "companion_resident_but_not_accepting_jobs"
    assert report["cardComparison"]["throughput"] is not None  # measured, but not stored
    assert recorded == []


def test_tidal_text_unverified_companion_is_not_persisted(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    recorded = []
    config = video_baseline.TidalTextConfig(**make_config(tmp_path).__dict__)
    report = video_baseline.run_tidal_text(
        config,
        _co_resident_backend(),
        handoff_driver.default_workloads(),
        confirm=True,
        http=_ok_http,
        recorder=recorded.append,
    )
    assert report["status"] == "companion_unverified"
    assert report["coResidencyKind"] == "companion_resident_unverified"
    assert report["companionAdmission"]["accepting"] is None
    assert recorded == []


def test_tidal_text_probe_failure_does_not_fake_acceptance(monkeypatch, tmp_path):
    monkeypatch.setenv("TRAININFER_BASELINE_EXECUTION", "1")
    recorded = []

    def broken_probe():
        raise RuntimeError("job client unavailable")

    config = video_baseline.TidalTextConfig(**make_config(tmp_path).__dict__)
    report = video_baseline.run_tidal_text(
        config,
        _co_resident_backend(),
        handoff_driver.default_workloads(),
        confirm=True,
        http=_ok_http,
        recorder=recorded.append,
        companion_probe=broken_probe,
    )
    assert report["status"] == "companion_unverified"
    assert report["companionAdmission"]["accepting"] is None
    assert "companion_probe_failed" in report["companionAdmission"]["reason"]
    assert recorded == []


def test_pod_summary_carries_scheduler_verdict():
    """A blocked report must show what the scheduler refused, not just 'quota'."""
    backend = FakeBackend(replicas={VIDEO: 1, TEXT: 1})
    backend.pods = lambda uid: [
        {
            "metadata": {"name": "wan22-pod"},
            "status": {
                "phase": "Pending",
                "conditions": [
                    {
                        "type": "PodScheduled",
                        "status": "False",
                        "reason": "Unschedulable",
                        "message": "0/1 nodes are available: 1 CardInsufficientMemory.",
                    }
                ],
            },
        }
    ]
    summary = video_baseline._pod_summary(backend, VIDEO)
    assert summary["phases"] == {"Pending": 1}
    assert any("CardInsufficientMemory" in reason for reason in summary["reasons"])


def test_pod_summary_ignores_healthy_conditions():
    backend = FakeBackend(replicas={VIDEO: 1, TEXT: 1})
    backend.pods = lambda uid: [
        {
            "metadata": {"name": "wan22-pod"},
            "status": {
                "phase": "Running",
                "conditions": [
                    {"type": "PodScheduled", "status": "True"},
                    {"type": "Ready", "status": "False", "reason": "ContainersNotReady"},
                ],
            },
        }
    ]
    summary = video_baseline._pod_summary(backend, VIDEO)
    assert summary["reasons"] == []
