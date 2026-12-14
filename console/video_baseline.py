#!/usr/bin/env python3
"""Video baseline + tidal co-residency probe.

Two measurements the text-side baseline cannot produce:

``exclusive-video``
    The video workload alone on the card, doing one standardised Wan2.2
    workflow.  This is the counterfactual for "tidal lets us run video at
    night": without it, the video throughput we report is unfalsifiable.

``tidal-text``
    Text measured while the video workload is *also* resident, i.e. the state a
    time-sharing scheduler would have to reach for co-residency to be real.
    This module first checks that co-residency actually happens — both pods
    Ready — and only then measures.  If the manifests ask for the whole card
    each, co-residency is impossible and the probe says so with the pod-level
    reason instead of reporting a made-up shared number.

Safety is the same as the exclusive text baseline: double gate
(``TRAININFER_BASELINE_EXECUTION=1`` + ``confirm=True``), replica snapshot, and
restore in ``finally`` with the result reported (``restoreFailed`` on failure).
"""

from __future__ import annotations

import statistics
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from _timeutil import utc_now

from exclusive_baseline import (
    BaselineBlocked,
    BaselineConfig,
    BaselineError,
    _p95,
    gate_enabled,
    measure_text,
)


def _pod_summary(backend: Any, uid: str) -> Dict[str, Any]:
    try:
        pods = backend.pods(uid) or []
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)}
    phases: Dict[str, int] = {}
    reasons: List[str] = []
    for pod in pods:
        status = pod.get("status") or {}
        phase = status.get("phase") or "Unknown"
        phases[phase] = phases.get(phase, 0) + 1
        for container in status.get("containerStatuses") or []:
            waiting = (container.get("state") or {}).get("waiting") or {}
            if waiting.get("reason"):
                reasons.append(f"{waiting.get('reason')}: {waiting.get('message') or ''}".strip())
        # A pod stuck Pending carries the scheduler's own verdict in its
        # PodScheduled condition (e.g. CardInsufficientMemory).  Without it a
        # blocked report says "quota conflict" without showing what the
        # scheduler actually refused, which is the only evidence that matters.
        for condition in status.get("conditions") or []:
            if condition.get("status") == "True":
                continue
            reason = condition.get("reason")
            if reason and reason not in ("ContainersNotReady",):
                reasons.append(
                    f"{condition.get('type')}/{reason}: {condition.get('message') or ''}".strip()
                )
    return {"count": len(pods), "phases": phases, "reasons": reasons[:5]}


def _wait_until(predicate: Callable[[], bool], timeout_s: float, poll_s: float) -> Optional[float]:
    started = time.perf_counter()
    deadline = started + timeout_s
    while time.perf_counter() < deadline:
        if predicate():
            return round(time.perf_counter() - started, 2)
        time.sleep(poll_s)
    return None


@dataclass
class VideoBaselineConfig:
    data_dir: Path
    video_uid: str
    text_uid: str
    workflow: Dict[str, Any]
    requests: int = 1
    timeout_s: float = 1500.0
    namespace: str = "gpu-lab"
    image: str = "docker.io/library/python:3.12-slim-bookworm"
    ready_timeout_s: float = 900.0
    poll_interval_s: float = 5.0
    note: str = ""
    job_name: str = ""

    def __post_init__(self) -> None:
        if self.requests <= 0:
            raise BaselineError("requests must be positive")
        if not self.workflow:
            raise BaselineError("需要标准化的视频工作流（ComfyUI prompt 图）")


def _record(metric: Dict[str, Any], config: VideoBaselineConfig, recorder=None) -> None:
    if recorder is not None:
        recorder(metric)
        return
    import profiling_store

    profiling_store.record_card_comparison(metric, config.data_dir / "profiling.db")


def run_video_baseline(
    config: VideoBaselineConfig,
    backend: Any,
    job_client: Any,
    confirm: bool = False,
    recorder: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> Dict[str, Any]:
    """Video alone on the card, measured from inside the cluster."""
    from incluster_measure import JobSpec, run_job

    if not gate_enabled():
        raise BaselineBlocked(
            "基线执行被门禁阻止：需设置 TRAININFER_BASELINE_EXECUTION=1"
        )
    if not confirm:
        raise BaselineBlocked("基线执行需要显式 confirm=True")

    stamp = time.strftime("%Y%m%d-%H%M%S", time.gmtime())
    job_name = config.job_name or f"traininfer-video-baseline-{stamp}"
    report: Dict[str, Any] = {
        "mode": "exclusive-video",
        "workload": config.video_uid,
        "namespace": config.namespace,
        "startedAt": utc_now().isoformat() + "Z",
        "status": "running",
        "scaleActions": [],
        "note": config.note,
    }

    original: Dict[str, int] = {}
    try:
        for uid in (config.text_uid, config.video_uid):
            original[uid] = int(backend.deployment(uid).get("replicas") or 0)
        report["replicasBefore"] = dict(original)

        # 1. Exclusive: the text workload has to be gone, not just scaled.
        if original[config.text_uid] != 0:
            backend.scale(config.text_uid, 0)
            report["scaleActions"].append(
                {"uid": config.text_uid, "from": original[config.text_uid], "to": 0}
            )
        text_gone = _wait_until(
            lambda: not backend.pods(config.text_uid), 300.0, config.poll_interval_s
        )
        if text_gone is None:
            report["status"] = "text_would_not_stop"
            report["textPods"] = _pod_summary(backend, config.text_uid)
            return report
        report["textStopSeconds"] = text_gone

        # 2. Start video cold and time it — the video phase of a tidal cycle
        #    pays this cost every single night.
        backend.scale(config.video_uid, 1)
        report["scaleActions"].append({"uid": config.video_uid, "from": 0, "to": 1})
        video_ready = _wait_until(
            lambda: int(backend.deployment(config.video_uid).get("readyReplicas") or 0) >= 1,
            config.ready_timeout_s,
            config.poll_interval_s,
        )
        report["videoReadySeconds"] = video_ready
        if video_ready is None:
            report["status"] = "video_never_ready"
            report["videoPods"] = _pod_summary(backend, config.video_uid)
            return report

        # 3. Measure from inside the cluster: ComfyUI has no host route.
        spec = JobSpec(
            name=job_name,
            namespace=config.namespace,
            endpoint="http://sdmai-wan22:8188",
            body=config.workflow,
            requests=config.requests,
            timeout_s=config.timeout_s,
            poll_interval_s=config.poll_interval_s,
            image=config.image,
        )
        job_report = run_job(spec, job_client)
        report["job"] = job_report
        if job_report.get("status") != "succeeded":
            report["status"] = job_report.get("status", "job_failed")
            return report

        measurement = job_report.get("measurement") or {}
        latencies = [float(v) for v in measurement.get("latenciesMs") or []]
        if not latencies:
            report["status"] = "no_successful_requests"
            report["message"] = "没有成功的视频任务，拒绝写入任何性能数字"
            return report

        wall_seconds = sum(latencies) / 1000.0
        metric = {
            "mode": "exclusive-video",
            "gpu_count": 1,
            "throughput": round(len(latencies) / wall_seconds, 6) if wall_seconds else None,
            "avg_latency": round(statistics.fmean(latencies), 2),
            "p95_latency": round(_p95(latencies), 2) if _p95(latencies) is not None else None,
            "memory_gb": None,
            "power_w": None,
            "cost_efficiency": None,
            "test_date": utc_now().date().isoformat(),
            "model_name": "Wan2.2-T2V-14B-fp8",
            "gpu_model": None,
            "source": "measured",
        }
        report["cardComparison"] = metric
        report["throughputUnit"] = "videos/s"
        report["videoStartupIncluded"] = False
        _record(metric, config, recorder)
        report["status"] = "ok"
        return report
    finally:
        restore_errors: List[str] = []
        for uid, replicas in original.items():
            try:
                if int(backend.deployment(uid).get("replicas") or 0) != replicas:
                    backend.scale(uid, replicas)
            except Exception as exc:  # noqa: BLE001
                restore_errors.append(f"{uid}: {exc}")
        if original:
            report["restored"] = not restore_errors
            if restore_errors:
                report["restoreErrors"] = restore_errors
                report["status"] = "restoreFailed"
        report["finishedAt"] = utc_now().isoformat() + "Z"


@dataclass
class TidalTextConfig(VideoBaselineConfig):
    """Same knobs; the workflow is unused here but keeps the CLI uniform."""

    text_requests: int = 8
    text_max_tokens: int = 32


def run_tidal_text(
    config: TidalTextConfig,
    backend: Any,
    workloads: Dict[str, Any],
    confirm: bool = False,
    http: Optional[Callable[..., Dict[str, Any]]] = None,
    recorder: Optional[Callable[[Dict[str, Any]], None]] = None,
    companion_probe: Optional[Callable[[], Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Text throughput while the video workload is resident.

    The number only exists if both workloads really are Ready at the same time;
    otherwise the report says ``co_residency_blocked`` with the pod-level reason
    and writes nothing.  A "shared deployment" figure that came from a
    sequential run would be a fiction, and this is the exact figure the tidal
    savings claim is built on.
    """
    from exclusive_baseline import _http_json as default_http

    http = http or default_http
    if not gate_enabled():
        raise BaselineBlocked(
            "基线执行被门禁阻止：需设置 TRAININFER_BASELINE_EXECUTION=1"
        )
    if not confirm:
        raise BaselineBlocked("基线执行需要显式 confirm=True")

    spec = workloads.get(config.text_uid)
    if spec is None:
        raise BaselineError(f"未知文本工作负载 {config.text_uid}")

    report: Dict[str, Any] = {
        "mode": "tidal-text",
        "workload": config.text_uid,
        "companion": config.video_uid,
        "startedAt": utc_now().isoformat() + "Z",
        "status": "running",
        "scaleActions": [],
        "note": config.note,
    }
    original: Dict[str, int] = {}
    try:
        for uid in (config.text_uid, config.video_uid):
            original[uid] = int(backend.deployment(uid).get("replicas") or 0)
        report["replicasBefore"] = dict(original)

        for uid in (config.video_uid, config.text_uid):
            if int(backend.deployment(uid).get("replicas") or 0) < 1:
                backend.scale(uid, 1)
                report["scaleActions"].append({"uid": uid, "from": 0, "to": 1})

        waited = _wait_until(
            lambda: all(
                int(backend.deployment(uid).get("readyReplicas") or 0) >= 1
                for uid in (config.text_uid, config.video_uid)
            ),
            config.ready_timeout_s,
            config.poll_interval_s,
        )
        report["coResidencySeconds"] = waited
        if waited is None:
            report["status"] = "co_residency_blocked"
            report["textPods"] = _pod_summary(backend, config.text_uid)
            report["videoPods"] = _pod_summary(backend, config.video_uid)
            report["message"] = (
                "两个工作负载无法同时就绪：GPU 配额互斥时潮汐只能分时，"
                "不存在可测的「共享」态"
            )
            return report

        # "Both Ready" is not "both working".  A companion that is resident but
        # refuses submissions (nightly admission gate) still holds its card, so
        # the text number below would be "text next to an idle reservation" —
        # not the contended figure the tidal claim rests on.  Probe it, and
        # refuse to persist a co-residency row that was never contended.
        admission: Dict[str, Any] = {
            "accepting": None,
            "reason": "companion_probe_not_provided",
        }
        if companion_probe is not None:
            try:
                admission = companion_probe() or admission
            except Exception as exc:  # noqa: BLE001 - evidence failure must not fake a value
                admission = {"accepting": None, "reason": f"companion_probe_failed: {exc}"}
        report["companionAdmission"] = admission
        accepting = admission.get("accepting")
        report["coResidencyKind"] = (
            "companion_accepting_jobs"
            if accepting is True
            else "companion_resident_but_not_accepting_jobs"
            if accepting is False
            else "companion_resident_unverified"
        )

        baseline_config = BaselineConfig(
            mode="tidal",
            workload_uid=config.text_uid,
            data_dir=config.data_dir,
            requests=config.text_requests,
            max_tokens=config.text_max_tokens,
            timeout_s=config.timeout_s,
            model=None,
            note=config.note,
        )
        model = (getattr(spec, "smoke_payload", None) or {}).get("model", "default")
        measurement = measure_text(spec.endpoint, model, baseline_config, http=http)
        report["measurement"] = measurement.to_dict()
        latencies = list(measurement.latencies_ms)
        if not latencies:
            report["status"] = "no_successful_requests"
            report["message"] = "文本侧没有成功请求，拒绝写入任何数字"
            return report

        wall_seconds = sum(latencies) / 1000.0
        metric = {
            "mode": "tidal-text",
            "gpu_count": 1,
            "throughput": round(measurement.tokens / wall_seconds, 3)
            if measurement.tokens and wall_seconds
            else None,
            "avg_latency": round(statistics.fmean(latencies), 2),
            "p95_latency": round(_p95(latencies), 2) if _p95(latencies) is not None else None,
            "memory_gb": None,
            "power_w": None,
            "cost_efficiency": None,
            "test_date": utc_now().date().isoformat(),
            "model_name": model,
            "gpu_model": None,
            "source": "measured",
        }
        report["cardComparison"] = metric
        if accepting is not True:
            # Keep the measurement visible in the report, but never write a
            # co-residency row that was not actually contended.
            report["status"] = (
                "companion_not_accepting_jobs" if accepting is False else "companion_unverified"
            )
            report["message"] = (
                "文本侧数字已测得，但伴随工作负载未被证实能接单，"
                "该数字不代表争用态，拒绝写入基线库"
            )
            return report
        _record(metric, config, recorder)
        report["status"] = "ok"
        return report
    finally:
        restore_errors: List[str] = []
        for uid, replicas in original.items():
            try:
                if int(backend.deployment(uid).get("replicas") or 0) != replicas:
                    backend.scale(uid, replicas)
            except Exception as exc:  # noqa: BLE001
                restore_errors.append(f"{uid}: {exc}")
        if original:
            report["restored"] = not restore_errors
            if restore_errors:
                report["restoreErrors"] = restore_errors
                report["status"] = "restoreFailed"
        report["finishedAt"] = utc_now().isoformat() + "Z"
