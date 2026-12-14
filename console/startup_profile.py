#!/usr/bin/env python3
"""Startup cost profile — what a tidal switch actually costs in wall-clock time.

The tidal claim ("switch in 15 seconds") is only meaningful next to a measured
cold start: scale to zero, scale back up, and time every phase until the
workload is *serving a real request*.  This module measures that, and refuses to
invent any phase it did not observe.

Design rules
------------

* **Double gate** — ``TRAININFER_STARTUP_EXECUTION=1`` *and* ``confirm=True``.
  A cold-start probe stops a serving workload; it must never run by accident.
* **Phases, not a single number.**  ``scaleToZeroSeconds`` (pod must be gone
  before the card is really free), ``readySeconds`` (scale→availableReplica),
  ``readyToFirstSuccessSeconds`` (the hump most people forget: ``/health`` is up
  long before the first token arrives), ``coldTotalSeconds`` (scale→first
  success).  A single "startup time" hides where the money goes.
* **First request is measured, not optimised away.**  The cold first request is
  the user-visible cost of a switch, so it is recorded as ``firstRequestMs``
  together with how many attempts failed before the first success.  Warm
  steady-state numbers are recorded separately and never blended into it.
* **Cache evidence is evidence of *mounting*, not of *hitting*.**  We record the
  cache/model mounts we can see in the Deployment spec and label it
  ``mounted`` / ``absent``.  Claiming a cache hit would require reading the
  engine's own logs, which this probe does not have.
* **Two arms or no delta.**  ``compare_arms`` needs a cold arm *and* a warm arm
  measured under matching config (same workload, model, card, cache mounts).  If
  either is missing it returns ``delta: null`` with an explicit ``reason`` —
  a "saved 40%" claim with one arm is a guess.
* **Restore in ``finally``.**  Replica counts are snapshotted first and put back
  even when the probe raises; a failed restore is reported, never swallowed.
"""

from __future__ import annotations

import datetime
import json
import os
import statistics
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from _timeutil import utc_now

ARMS = ("cold", "warm")


class StartupProfileError(RuntimeError):
    """Raised when the profile cannot run or cannot be trusted."""


class StartupProfileBlocked(StartupProfileError):
    """Raised when the execution gate is closed."""


def gate_enabled() -> bool:
    return os.environ.get("TRAININFER_STARTUP_EXECUTION") == "1"


@dataclass
class StartupConfig:
    """One arm of a startup measurement."""

    workload_uid: str
    data_dir: Path
    arm: str = "cold"
    requests: int = 6
    max_tokens: int = 16
    model: Optional[str] = None
    timeout_s: float = 120.0
    first_request_timeout_s: float = 300.0
    ready_timeout_s: float = 900.0
    scale_down_timeout_s: float = 300.0
    poll_interval_s: float = 3.0
    first_retry_delay_s: float = 2.0
    note: str = ""

    def __post_init__(self) -> None:
        if self.arm not in ARMS:
            raise StartupProfileError(f"arm must be one of {ARMS}, got {self.arm!r}")
        if self.requests <= 0:
            raise StartupProfileError("requests must be positive")


@dataclass
class PhaseTimeline:
    """Wall-clock marks for one startup, so the phases can be re-derived."""

    marks: Dict[str, float] = field(default_factory=dict)
    clock: Callable[[], float] = time.perf_counter
    origin: float = field(default_factory=time.perf_counter)

    def mark(self, name: str) -> float:
        value = self.clock()
        self.marks[name] = value
        return value

    def seconds(self, start: str, end: str) -> Optional[float]:
        if start not in self.marks or end not in self.marks:
            return None
        return round(self.marks[end] - self.marks[start], 2)

    def to_dict(self) -> Dict[str, Any]:
        if not self.marks:
            return {}
        base = min(self.marks.values())
        return {
            name: round(value - base, 2) for name, value in sorted(self.marks.items(), key=lambda kv: kv[1])
        }


def _http_json(url: str, payload: Optional[Dict[str, Any]], timeout: float) -> Dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read()
    return json.loads(body) if body else {}


def _p95(values: List[float]) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = 0.95 * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


CACHE_HINTS = (".cache", "compile", "torch", "triton", "inductor")
MODEL_HINTS = ("model", "weight", "hf_home", "huggingface")


def classify_mounts(mounts: List[str]) -> Dict[str, List[str]]:
    """Split declared volume mounts into cache / model buckets by path only."""
    cache: List[str] = []
    model: List[str] = []
    for path in mounts:
        low = path.lower()
        if any(hint in low for hint in CACHE_HINTS):
            cache.append(path)
        elif any(hint in low for hint in MODEL_HINTS):
            model.append(path)
    return {"cacheMounts": sorted(cache), "modelMounts": sorted(model)}


def cache_evidence(backend: Any, uid: str) -> Dict[str, Any]:
    """Report which cache/model mounts are declared for this workload.

    This is evidence of *declaration*, not of a cache hit: with no access to the
    engine's own load timing we can only say the cache directory is (or is not)
    mounted.  Absence of the sidecar accessor is ``unknown`` — reporting it as
    "no cache" would make a later comparison look like a cache win.
    """
    reader = getattr(backend, "cache_mounts", None)
    if reader is None:
        return {"state": "unknown", "reason": "backend_has_no_cache_mount_reader", "allMounts": []}
    try:
        mounts = list(reader(uid) or [])
    except Exception as exc:  # noqa: BLE001 - evidence failure must not fake a value
        return {"state": "unknown", "reason": f"cache_mount_read_failed: {exc}", "allMounts": []}
    classified = classify_mounts(mounts)
    if not classified["cacheMounts"] and not classified["modelMounts"]:
        return {
            "state": "absent",
            "reason": "no_cache_or_model_mount_declared",
            "allMounts": sorted(mounts),
            **classified,
        }
    return {"state": "mounted", "reason": "", "allMounts": sorted(mounts), **classified}


def _wait_for(predicate: Callable[[], bool], timeout_s: float, poll_s: float, label: str) -> float:
    started = time.perf_counter()
    deadline = started + timeout_s
    while time.perf_counter() < deadline:
        if predicate():
            return round(time.perf_counter() - started, 2)
        time.sleep(poll_s)
    raise StartupProfileError(f"{label} 在 {timeout_s:.0f}s 内未达成")


def _chat_once(
    endpoint: str,
    model: str,
    config: StartupConfig,
    http: Callable[..., Dict[str, Any]],
    timeout: float,
) -> Dict[str, Any]:
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": "Reply with the single word: ok"}],
        "max_tokens": config.max_tokens,
    }
    started = time.perf_counter()
    result = http(endpoint + "/v1/chat/completions", payload, timeout)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    if not result.get("choices"):
        raise StartupProfileError("no choices returned")
    usage = result.get("usage") or {}
    return {
        "ms": elapsed_ms,
        "tokens": usage.get("completion_tokens") if isinstance(usage.get("completion_tokens"), int) else None,
    }


def run_startup_profile(
    config: StartupConfig,
    backend: Any,
    workloads: Dict[str, Any],
    confirm: bool = False,
    http: Callable[..., Dict[str, Any]] = _http_json,
    recorder: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> Dict[str, Any]:
    """Stop one workload, start it again, and time every phase until it serves."""
    if not gate_enabled():
        raise StartupProfileBlocked(
            "启动成本测量被门禁阻止：需设置 TRAININFER_STARTUP_EXECUTION=1"
        )
    if not confirm:
        raise StartupProfileBlocked("启动成本测量需要显式 confirm=True")

    spec = workloads.get(config.workload_uid)
    if spec is None:
        raise StartupProfileError(f"未知工作负载 {config.workload_uid}")
    if getattr(spec, "kind", None) != "text":
        raise StartupProfileError(
            "启动成本测量目前只支持文本工作负载（视频侧首帧成本需 ComfyUI 自身日志）"
        )

    model = config.model or (getattr(spec, "smoke_payload", None) or {}).get("model", "default")
    report: Dict[str, Any] = {
        "arm": config.arm,
        "workload": config.workload_uid,
        "model": model,
        "note": config.note,
        "startedAt": utc_now().isoformat() + "Z",
        "status": "running",
        "source": "measured",
        "evidence": cache_evidence(backend, config.workload_uid),
        "scaleActions": [],
    }
    timeline = PhaseTimeline()

    original: Optional[int] = None
    try:
        timeline.mark("probeStart")
        original = int(backend.deployment(config.workload_uid).get("replicas") or 0)
        report["replicasBefore"] = original

        # 1. Free the card.  A pod that is merely terminating still holds VRAM,
        #    so wait for the pod list to be empty before calling the card free.
        timeline.mark("scaleDownStart")
        if original != 0:
            backend.scale(config.workload_uid, 0)
            report["scaleActions"].append({"uid": config.workload_uid, "from": original, "to": 0})
        timeline.mark("scaleDownIssued")
        down_seconds = _wait_for(
            lambda: not backend.pods(config.workload_uid),
            config.scale_down_timeout_s,
            config.poll_interval_s,
            "pod 退出",
        )
        timeline.mark("cardFree")
        report["scaleToZeroSeconds"] = down_seconds

        # 2. Cold start: scale up and wait for a ready replica.
        timeline.mark("scaleUpIssued")
        backend.scale(config.workload_uid, 1)
        report["scaleActions"].append({"uid": config.workload_uid, "from": 0, "to": 1})
        ready_seconds = _wait_for(
            lambda: int(backend.deployment(config.workload_uid).get("readyReplicas") or 0) >= 1,
            config.ready_timeout_s,
            config.poll_interval_s,
            "就绪副本",
        )
        timeline.mark("ready")
        report["readySeconds"] = ready_seconds

        # 3. The first request is the user-visible cost of the switch.  Failures
        #    before the first success are recorded, not hidden by a retry loop.
        attempts: List[str] = []
        first: Optional[Dict[str, Any]] = None
        deadline = time.monotonic() + config.first_request_timeout_s
        while time.monotonic() < deadline:
            try:
                first = _chat_once(spec.endpoint, model, config, http, config.first_request_timeout_s)
                break
            except (StartupProfileError, urllib.error.URLError, OSError, ValueError) as exc:
                attempts.append(str(exc))
                time.sleep(config.first_retry_delay_s)
        if first is None:
            report["status"] = "first_request_failed"
            report["firstRequestErrors"] = attempts
            report["message"] = "就绪后仍无一次成功请求，拒绝给出任何启动耗时结论"
            return report
        timeline.mark("firstSuccess")
        report["firstRequestMs"] = round(first["ms"], 2)
        report["preFirstSuccessFailures"] = len(attempts)
        if attempts:
            report["firstRequestErrors"] = attempts[-3:]
        report["readyToFirstSuccessSeconds"] = timeline.seconds("ready", "firstSuccess")
        report["coldTotalSeconds"] = timeline.seconds("scaleUpIssued", "firstSuccess")
        report["switchTotalSeconds"] = timeline.seconds("probeStart", "firstSuccess")

        # 4. Warm steady state, measured separately from the cold first request.
        latencies: List[float] = [first["ms"]]
        tokens = first.get("tokens") or 0
        warm_failures: List[str] = []
        for index in range(config.requests):
            try:
                sample = _chat_once(spec.endpoint, model, config, http, config.timeout_s)
            except (StartupProfileError, urllib.error.URLError, OSError, ValueError) as exc:
                warm_failures.append(f"request {index}: {exc}")
                continue
            latencies.append(sample["ms"])
            tokens += sample.get("tokens") or 0

        if len(latencies) < 2:
            report["status"] = "no_warm_samples"
            report["message"] = "除首次请求外没有成功样本，无法给出稳态延迟"
            return report

        warm_latencies = latencies[1:]
        wall_seconds = sum(warm_latencies) / 1000.0
        report["warm"] = {
            "requests": len(warm_latencies),
            "p50Ms": round(statistics.median(warm_latencies), 2),
            "p95Ms": round(_p95(warm_latencies), 2),
            "minMs": round(min(warm_latencies), 2),
            "maxMs": round(max(warm_latencies), 2),
            "tokensPerSecond": round(tokens / wall_seconds, 3) if tokens and wall_seconds else None,
            "failures": warm_failures,
        }
        report["coldToWarmLatencyRatio"] = (
            round(first["ms"] / statistics.median(warm_latencies), 3)
            if warm_latencies and statistics.median(warm_latencies)
            else None
        )
        report["phases"] = timeline.to_dict()
        report["status"] = "ok"
    finally:
        restore_errors: List[str] = []
        if original is not None:
            try:
                current = int(backend.deployment(config.workload_uid).get("replicas") or 0)
                if current != original:
                    backend.scale(config.workload_uid, original)
            except Exception as exc:  # noqa: BLE001
                restore_errors.append(f"{config.workload_uid}: {exc}")
            report["restored"] = not restore_errors
            if restore_errors:
                report["restoreErrors"] = restore_errors
                report["status"] = "restoreFailed"
        report["finishedAt"] = utc_now().isoformat() + "Z"

    if recorder is not None and report.get("status") == "ok":
        recorder(report)
    return report


def _parse_ts(value: Optional[str]) -> Optional[float]:
    """Parse a Kubernetes RFC3339 timestamp into epoch seconds."""
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.timestamp()


def _pod_by_name(pods: List[Dict[str, Any]], name: str) -> Optional[Dict[str, Any]]:
    for pod in pods:
        if (pod.get("metadata") or {}).get("name") == name:
            return pod
    return None


def _pod_is_ready(pod: Dict[str, Any]) -> bool:
    for condition in (pod.get("status") or {}).get("conditions") or []:
        if condition.get("type") == "Ready":
            return condition.get("status") == "True"
    return False


def _pod_ready_transition(pod: Dict[str, Any]) -> Optional[float]:
    """Epoch at which the pod's ``Ready`` condition last flipped to True.

    ``lastTransitionTime`` comes from the API server, so the readiness moment
    does not inherit this probe's polling latency.
    """
    for condition in (pod.get("status") or {}).get("conditions") or []:
        if condition.get("type") == "Ready" and condition.get("status") == "True":
            return _parse_ts(condition.get("lastTransitionTime"))
    return None


def _pod_summary(pod: Dict[str, Any]) -> Dict[str, Any]:
    meta = pod.get("metadata") or {}
    status = pod.get("status") or {}
    return {
        "name": meta.get("name"),
        "createdAt": meta.get("creationTimestamp"),
        "node": (pod.get("spec") or {}).get("nodeName"),
        "owner": [ref.get("name") for ref in (meta.get("ownerReferences") or [])],
        "phase": status.get("phase"),
        "startTime": status.get("startTime"),
    }


def observe_startup_profile(
    config: StartupConfig,
    backend: Any,
    workloads: Dict[str, Any],
    http: Callable[..., Dict[str, Any]] = _http_json,
    recorder: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> Dict[str, Any]:
    """Time a cold start that is *already happening* — without touching replicas.

    The active probe (``run_startup_profile``) scales a workload to zero and back.
    On a tidal cluster that is unsafe: ``sdmai-tidal`` reconciles replicas every
    minute, so the probe's own scale-down gets reverted underneath it and the
    measurement silently measures the controller instead of the workload.

    This mode never writes to the cluster.  It anchors on the pod's
    ``creationTimestamp`` and the API server's ``Ready`` transition, then issues
    real business requests.  Phases it cannot have observed stay ``null`` with a
    reason — in particular ``scaleToZeroSeconds``, which a passive probe never
    sees.
    """
    spec = workloads.get(config.workload_uid)
    if spec is None:
        raise StartupProfileError(f"未知工作负载 {config.workload_uid}")
    if getattr(spec, "kind", None) != "text":
        raise StartupProfileError("被动观测目前只支持文本工作负载")

    model = config.model or (getattr(spec, "smoke_payload", None) or {}).get("model", "default")
    report: Dict[str, Any] = {
        "arm": config.arm,
        "workload": config.workload_uid,
        "model": model,
        "note": config.note,
        "mode": "passive-observe",
        "startedAt": utc_now().isoformat() + "Z",
        "status": "running",
        "source": "measured",
        "evidence": cache_evidence(backend, config.workload_uid),
        "scaleActions": [],
        "scaleToZeroSeconds": None,
        "scaleToZeroReason": "被动观测不缩容，未观测到缩容阶段",
    }

    pods = list(backend.pods(config.workload_uid) or [])
    if not pods:
        report["status"] = "no_pod"
        report["message"] = "当前没有 Pod，无冷启动可观测"
        return report

    pod = max(
        pods,
        key=lambda item: _parse_ts((item.get("metadata") or {}).get("creationTimestamp")) or 0.0,
    )
    summary = _pod_summary(pod)
    name = summary["name"]
    created = _parse_ts(summary["createdAt"])
    report["pod"] = summary
    if created is None:
        report["status"] = "no_pod_created_timestamp"
        report["message"] = "Pod 缺少 creationTimestamp，无法锚定冷启动起点"
        return report
    observed_from = time.time()
    report["observedFromSeconds"] = round(max(observed_from - created, 0.0), 2)

    # 1. Readiness, taken from the API server's own transition time.
    #    Whether the probe saw the pod *before* it was ready is the honest test
    #    for "did I witness this cold start": comparing wall clocks would misjudge
    #    it under skew between this host and the API server.
    joined_after_ready = _pod_is_ready(pod)
    current = pod
    deadline = time.time() + config.ready_timeout_s
    while not _pod_is_ready(current) and time.time() < deadline:
        time.sleep(config.poll_interval_s)
        found = _pod_by_name(list(backend.pods(config.workload_uid) or []), name)
        if found is None:
            report["status"] = "pod_disappeared"
            report["message"] = "观测期间 Pod 消失（可能被控制器重建），拒绝给出冷启动结论"
            return report
        current = found
    if not _pod_is_ready(current):
        report["status"] = "ready_timeout"
        report["message"] = f"Pod 在 {config.ready_timeout_s:.0f}s 内未就绪"
        return report
    # Fall back to detection time only when the API omits the transition stamp.
    ready_epoch = _pod_ready_transition(current) or time.time()
    report["readySeconds"] = round(ready_epoch - created, 2)

    # A probe that joined *after* readiness cannot know when the first request
    # could have succeeded: its own "first success" is just a warm request made
    # late.  Publishing that gap as the cold hump — or its total as the cold
    # start — would fabricate the number the whole feature exists to measure.
    report["joinedAfterReady"] = joined_after_ready

    # 2. First real request — the user-visible cost of the switch.
    attempts: List[str] = []
    first: Optional[Dict[str, Any]] = None
    first_success_epoch: Optional[float] = None
    deadline = time.monotonic() + config.first_request_timeout_s
    while time.monotonic() < deadline:
        try:
            first = _chat_once(spec.endpoint, model, config, http, config.first_request_timeout_s)
            first_success_epoch = time.time()
            break
        except (StartupProfileError, urllib.error.URLError, OSError, ValueError) as exc:
            attempts.append(str(exc))
            time.sleep(config.first_retry_delay_s)
    if first is None or first_success_epoch is None:
        report["status"] = "first_request_failed"
        report["firstRequestErrors"] = attempts[-3:]
        report["message"] = "就绪后仍无一次成功请求，拒绝给出任何启动耗时结论"
        return report

    report["firstRequestMs"] = round(first["ms"], 2)
    report["preFirstSuccessFailures"] = len(attempts)
    if attempts:
        report["firstRequestErrors"] = attempts[-3:]
    report["firstRequestIsCold"] = not joined_after_ready
    if joined_after_ready:
        report["readyToFirstSuccessSeconds"] = None
        report["readyToFirstSuccessReason"] = "观测在就绪之后才开始，无法得知真实首次成功时刻"
        report["coldTotalSeconds"] = None
        report["coldTotalUpperBoundSeconds"] = round(first_success_epoch - created, 2)
        report["coldTotalLowerBoundSeconds"] = report["readySeconds"]
        report["coldTotalReason"] = (
            "仅能给出区间：真实冷启动总耗时介于就绪时间与本次观测到的首次成功之间"
        )
    else:
        report["readyToFirstSuccessSeconds"] = round(first_success_epoch - ready_epoch, 2)
        report["coldTotalSeconds"] = round(first_success_epoch - created, 2)

    # 3. Warm steady state, kept separate from the cold first request.
    latencies: List[float] = [first["ms"]]
    tokens = first.get("tokens") or 0
    warm_failures: List[str] = []
    for index in range(config.requests):
        try:
            sample = _chat_once(spec.endpoint, model, config, http, config.timeout_s)
        except (StartupProfileError, urllib.error.URLError, OSError, ValueError) as exc:
            warm_failures.append(f"request {index}: {exc}")
            continue
        latencies.append(sample["ms"])
        tokens += sample.get("tokens") or 0

    if len(latencies) < 2:
        report["status"] = "no_warm_samples"
        report["message"] = "除首次请求外没有成功样本，无法给出稳态延迟"
        return report

    warm_latencies = latencies[1:]
    wall_seconds = sum(warm_latencies) / 1000.0
    report["warm"] = {
        "requests": len(warm_latencies),
        "p50Ms": round(statistics.median(warm_latencies), 2),
        "p95Ms": round(_p95(warm_latencies), 2),
        "minMs": round(min(warm_latencies), 2),
        "maxMs": round(max(warm_latencies), 2),
        "tokensPerSecond": round(tokens / wall_seconds, 3) if tokens and wall_seconds else None,
        "failures": warm_failures,
    }
    report["coldToWarmLatencyRatio"] = (
        round(first["ms"] / statistics.median(warm_latencies), 3)
        if warm_latencies and statistics.median(warm_latencies) and not joined_after_ready
        else None
    )
    report["status"] = "partial" if joined_after_ready else "ok"
    if joined_after_ready:
        report["message"] = (
            "就绪时间来自 API 权威记录，但本次观测加入过晚，未测得冷启动首请求成本；"
            "仅保留就绪耗时与区间，不写入启动成本库"
        )
    report["finishedAt"] = utc_now().isoformat() + "Z"

    if recorder is not None and report["status"] == "ok":
        recorder(report)
    return report


def compare_arms(cold: Optional[Dict[str, Any]], warm: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Compute the reuse benefit — only when both arms are real and comparable."""
    if not cold or not warm:
        return {
            "status": "insufficient_arms",
            "delta": None,
            "reason": "需要 cold 与 warm 两次实测才能算复用收益",
        }
    if cold.get("status") != "ok" or warm.get("status") != "ok":
        return {
            "status": "arm_not_ok",
            "delta": None,
            "reason": f"cold={cold.get('status')} warm={warm.get('status')}",
            "arms": {"cold": cold.get("status"), "warm": warm.get("status")},
        }

    mismatches = [
        key
        for key in ("workload", "model")
        if cold.get(key) != warm.get(key)
    ]
    cold_evidence = (cold.get("evidence") or {}).get("state")
    warm_evidence = (warm.get("evidence") or {}).get("state")
    if cold_evidence != warm_evidence:
        mismatches.append("cacheEvidence")
    if mismatches:
        return {
            "status": "arms_not_comparable",
            "delta": None,
            "reason": f"两臂配置不一致: {sorted(set(mismatches))}",
        }

    def _get(arm: Dict[str, Any], key: str) -> Optional[float]:
        value = arm.get(key)
        return float(value) if isinstance(value, (int, float)) else None

    cold_total = _get(cold, "coldTotalSeconds")
    warm_total = _get(warm, "coldTotalSeconds")
    cold_ready = _get(cold, "readySeconds")
    warm_ready = _get(warm, "readySeconds")
    if cold_total is None or warm_total is None:
        return {"status": "missing_phase", "delta": None, "reason": "两臂都缺 coldTotalSeconds"}

    delta_seconds = round(cold_total - warm_total, 2)
    return {
        "status": "ok",
        "delta": {
            "coldTotalSeconds": cold_total,
            "warmTotalSeconds": warm_total,
            "savedSeconds": delta_seconds,
            "savedPct": round(delta_seconds / cold_total * 100.0, 2) if cold_total else None,
            "readySecondsSaved": (
                round(cold_ready - warm_ready, 2)
                if cold_ready is not None and warm_ready is not None
                else None
            ),
            "coldFirstRequestMs": _get(cold, "firstRequestMs"),
            "warmFirstRequestMs": _get(warm, "firstRequestMs"),
        },
        "note": "负的 savedSeconds 表示「复用」这一臂反而更慢——照样如实报告",
    }


def record_profile(report: Dict[str, Any], db_path: Path) -> None:
    """Persist a successful profile so later analysis does not re-run the probe."""
    import profiling_store

    profiling_store.record_startup_profile(report, db_path)
