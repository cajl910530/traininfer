#!/usr/bin/env python3
"""Exclusive-deployment baseline — the control group for the savings claim.

"Tidal saves a card" only means something next to a measured counterfactual:
the same workload, alone on the GPU, doing the same standardised work.  This
module produces that measurement.

Safety rules (a benchmark that corrupts production is worse than no benchmark):

* **Double gate.** ``TRAININFER_BASELINE_EXECUTION=1`` *and* an explicit
  ``confirm=True``.  Without both it refuses and changes nothing.
* **Restore in ``finally``.** Whatever replicas existed before the run are put
  back even if the measurement throws — and the restore result is reported.
* **No silent scaling.** Every scale operation is recorded with the uid, the old
  value and the new value in the returned report; a partially restored cluster
  is reported as ``restoreFailed``, never swallowed.
* **No invented numbers.** With zero successful requests the result is
  ``status="no_successful_requests"`` and nothing is written.

Two modes:

* ``exclusive`` — the other workloads are scaled to zero first, so the measured
  throughput is what one card delivers alone.
* ``tidal`` — the cluster is left as-is; this is the shared-deployment number.

Standardised work is deliberately small (short prompts, few requests): the point
is a repeatable control, not a load test of production.
"""

from __future__ import annotations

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

MODES = ("exclusive", "tidal")


class BaselineError(RuntimeError):
    """Raised when the baseline cannot run or cannot be trusted."""


class BaselineBlocked(BaselineError):
    """Raised when the safety gate is closed."""


@dataclass
class BaselineConfig:
    mode: str
    workload_uid: str
    data_dir: Path
    requests: int = 8
    max_tokens: int = 32
    timeout_s: float = 60.0
    model: Optional[str] = None
    note: str = ""

    def __post_init__(self) -> None:
        if self.mode not in MODES:
            raise BaselineError(f"mode must be one of {MODES}, got {self.mode!r}")
        if self.requests <= 0:
            raise BaselineError("requests must be positive")


@dataclass
class Measurement:
    latencies_ms: List[float] = field(default_factory=list)
    tokens: int = 0
    failures: List[str] = field(default_factory=list)
    started_at: str = ""
    finished_at: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "latenciesMs": [round(v, 2) for v in self.latencies_ms],
            "tokens": self.tokens,
            "failures": self.failures,
            "startedAt": self.started_at,
            "finishedAt": self.finished_at,
        }


def gate_enabled() -> bool:
    return os.environ.get("TRAININFER_BASELINE_EXECUTION") == "1"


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


def _http_json(url: str, payload: Optional[Dict[str, Any]], timeout: float) -> Dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read()
    return json.loads(body) if body else {}


def measure_text(
    endpoint: str,
    model: str,
    config: BaselineConfig,
    http: Callable[..., Dict[str, Any]] = _http_json,
) -> Measurement:
    """Sequential short chat completions — the standardised text workload."""
    measurement = Measurement(started_at=utc_now().isoformat() + "Z")
    for index in range(config.requests):
        payload = {
            "model": model,
            "messages": [{"role": "user", "content": "Reply with the single word: ok"}],
            "max_tokens": config.max_tokens,
        }
        started = time.perf_counter()
        try:
            result = http(endpoint + "/v1/chat/completions", payload, config.timeout_s)
        except (urllib.error.URLError, OSError, ValueError) as exc:
            measurement.failures.append(f"request {index}: {exc}")
            continue
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        if not result.get("choices"):
            measurement.failures.append(f"request {index}: no choices returned")
            continue
        measurement.latencies_ms.append(elapsed_ms)
        usage = result.get("usage") or {}
        completion_tokens = usage.get("completion_tokens")
        if isinstance(completion_tokens, int):
            measurement.tokens += completion_tokens
    measurement.finished_at = utc_now().isoformat() + "Z"
    return measurement


def measure_video(
    endpoint: str,
    workflow: Dict[str, Any],
    config: BaselineConfig,
    http: Callable[..., Dict[str, Any]] = _http_json,
    poll_interval: float = 5.0,
) -> Measurement:
    """Sequential real video workflows — one prompt is already expensive."""
    measurement = Measurement(started_at=utc_now().isoformat() + "Z")
    for index in range(config.requests):
        started = time.perf_counter()
        try:
            submitted = http(endpoint + "/prompt", workflow, config.timeout_s)
            prompt_id = submitted.get("prompt_id")
            if not prompt_id:
                measurement.failures.append(f"request {index}: no prompt_id")
                continue
            deadline = time.monotonic() + max(config.timeout_s, 600.0)
            completed = False
            while time.monotonic() < deadline:
                time.sleep(poll_interval)
                record = http(endpoint + f"/history/{prompt_id}", None, config.timeout_s)
                payload = record.get(prompt_id) if isinstance(record, dict) else None
                if payload:
                    status = (payload.get("status") or {}).get("status_str")
                    if status == "success":
                        completed = True
                        break
                    measurement.failures.append(f"request {index}: status={status}")
                    break
            if completed:
                measurement.latencies_ms.append((time.perf_counter() - started) * 1000.0)
        except (urllib.error.URLError, OSError, ValueError) as exc:
            measurement.failures.append(f"request {index}: {exc}")
    measurement.finished_at = utc_now().isoformat() + "Z"
    return measurement


def _latest_gpu_power(db_path: Path) -> Optional[float]:
    try:
        import profiling_store

        rows = profiling_store.read_gpu_usage(db_path, limit=1)
    except Exception:  # noqa: BLE001
        return None
    if not rows:
        return None
    return rows[0].get("power_w")


def run_baseline(
    config: BaselineConfig,
    backend: Any,
    workloads: Dict[str, Any],
    confirm: bool = False,
    http: Callable[..., Dict[str, Any]] = _http_json,
    recorder: Optional[Callable[[Dict[str, Any]], None]] = None,
) -> Dict[str, Any]:
    """Run one baseline measurement and persist it as ``source='measured'``."""
    if not gate_enabled():
        raise BaselineBlocked(
            "基线执行被门禁阻止：需设置 TRAININFER_BASELINE_EXECUTION=1"
        )
    if not confirm:
        raise BaselineBlocked("基线执行需要显式 confirm=True")

    spec = workloads.get(config.workload_uid)
    if spec is None:
        raise BaselineError(f"未知工作负载 {config.workload_uid}")

    report: Dict[str, Any] = {
        "mode": config.mode,
        "workload": config.workload_uid,
        "kind": spec.kind,
        "note": config.note,
        "startedAt": utc_now().isoformat() + "Z",
        "scaleActions": [],
        "restored": None,
        "status": "running",
    }

    original: Dict[str, int] = {}
    to_stop: List[str] = []
    try:
        # Snapshot every workload so restore is exact, not assumed.
        for uid in workloads:
            try:
                original[uid] = int(backend.deployment(uid)["replicas"])
            except Exception as exc:  # noqa: BLE001
                raise BaselineError(f"读取 {uid} 副本数失败: {exc}") from exc

        if config.mode == "exclusive":
            to_stop = [uid for uid in workloads if uid != config.workload_uid and original.get(uid, 0) > 0]
            for uid in to_stop:
                backend.scale(uid, 0)
                report["scaleActions"].append({"uid": uid, "from": original[uid], "to": 0})
            # Exclusive means exclusive: wait until the other pods are gone.
            for uid in to_stop:
                deadline = time.monotonic() + 300
                while time.monotonic() < deadline:
                    if not backend.pods(uid):
                        break
                    time.sleep(5)
                else:
                    raise BaselineError(f"{uid} 的 Pod 在 300 秒内未退出，放弃测量")

        ready = int(backend.deployment(config.workload_uid).get("readyReplicas") or 0)
        if ready < 1:
            raise BaselineError(f"{config.workload_uid} 无就绪副本，无法测量")

        if spec.kind == "text":
            model = config.model or (spec.smoke_payload or {}).get("model", "default")
            measurement = measure_text(spec.endpoint, model, config, http=http)
        else:
            workflow = spec.smoke_payload
            if not workflow:
                raise BaselineError(f"{config.workload_uid} 没有标准化视频工作流")
            measurement = measure_video(spec.endpoint, workflow, config, http=http)

        report["measurement"] = measurement.to_dict()
        successful = len(measurement.latencies_ms)
        if successful == 0:
            report["status"] = "no_successful_requests"
            report["message"] = "没有成功请求，拒绝写入任何性能数字"
            return report

        window_seconds = sum(measurement.latencies_ms) / 1000.0
        throughput = (measurement.tokens / window_seconds) if measurement.tokens and window_seconds else None
        avg_latency = statistics.fmean(measurement.latencies_ms)
        p95_latency = _p95(measurement.latencies_ms)

        card_comparison = {
            "mode": f"{config.mode}-{spec.kind}",
            "gpu_count": 1,
            "throughput": round(throughput, 3) if throughput is not None else None,
            "avg_latency": round(avg_latency, 2),
            "p95_latency": round(p95_latency, 2) if p95_latency is not None else None,
            "memory_gb": None,
            "power_w": _latest_gpu_power(config.data_dir / "profiling.db"),
            "cost_efficiency": None,
            "test_date": utc_now().date().isoformat(),
            "model_name": config.model or (spec.smoke_payload or {}).get("model"),
            "gpu_model": None,
            "source": "measured",
        }
        report["cardComparison"] = card_comparison

        if recorder is None:
            import profiling_store

            profiling_store.record_card_comparison(
                card_comparison, config.data_dir / "profiling.db"
            )
        else:
            recorder(card_comparison)

        report["status"] = "ok"
        report["throughputNote"] = (
            "throughput 为 tokens/s（文本）或 prompts/s（视频）；请求量很小，仅用于对照"
        )
        return report
    finally:
        # Restore whatever this run changed, and say plainly whether it worked.
        restore_errors: List[str] = []
        for action in report.get("scaleActions", []):
            try:
                backend.scale(action["uid"], action["from"])
            except Exception as exc:  # noqa: BLE001
                restore_errors.append(f"{action['uid']}: {exc}")
        if report.get("scaleActions"):
            report["restored"] = not restore_errors
            report["restoreErrors"] = restore_errors
            if restore_errors:
                report["status"] = "restoreFailed"
        report["finishedAt"] = utc_now().isoformat() + "Z"
