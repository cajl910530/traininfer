#!/usr/bin/env python3
"""Handoff execution driver — the single executor for GPU workload handoffs.

Before this module existed, ``handoff_executor.HandoffExecutor`` only stored
operations: nothing in production ever called ``transition_phase``, so an
intent submitted from the console was accepted and then never executed.

This driver turns an accepted operation into a real, auditable handoff:

    PREFLIGHT -> QUIESCE -> DRAIN -> RELEASE -> START -> VERIFY -> OPEN -> SUCCEEDED

with rollback to the source workload when START or VERIFY fails.

Design rules
------------
* **Single writer.** Only this driver scales workloads.  Console, CronJob and
  policy code submit intents; they never touch replicas.
* **Evidence, not assertions.**  Every phase records what was actually observed
  (pod count, GPU memory, probe result).  ``SUCCEEDED`` requires positive
  business evidence, enforced by ``HandoffExecutor.transition_phase``.
* **GPU release is verified, not assumed.**  A pod disappearing does not mean
  the device plugin released the GPU.  ``RELEASE`` waits for a real memory
  reading; when no probe is configured the operation is BLOCKED instead of
  silently continuing.
* **Injectable I/O.**  All cluster / HTTP access goes through
  :class:`HandoffBackend` and :class:`GpuReleaseProbe`, so the state machine is
  unit-testable without a cluster.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

from handoff_executor import HandoffExecutor, HandoffOutcome, HandoffPhase


class BackendError(RuntimeError):
    """Raised when a cluster / endpoint operation fails."""


class HandoffBlocked(RuntimeError):
    """Raised when a phase cannot proceed safely (becomes BLOCKED)."""


# ---------------------------------------------------------------------------
# Backend protocol
# ---------------------------------------------------------------------------

class HandoffBackend:
    """Cluster + workload access used by the driver.

    Implementations must be side-effect honest: ``scale`` really scales,
    ``verify`` really issues a business request.
    """

    def deployment(self, uid: str) -> Dict[str, Any]:
        raise NotImplementedError

    def scale(self, uid: str, replicas: int) -> None:
        raise NotImplementedError

    def pods(self, uid: str) -> List[Dict[str, Any]]:
        raise NotImplementedError

    def cache_mounts(self, uid: str) -> List[str]:
        """Declared volume mounts for ``uid`` — evidence for startup profiling.

        The base backend has no way to read a Deployment spec, and returning
        ``[]`` would be read as "no cache mounted", so this raises instead of
        guessing.  Callers that want a soft answer use ``startup_profile``'s
        ``cache_evidence``, which turns the error into ``unknown``.
        """
        raise NotImplementedError

    def queue_empty(self, uid: str) -> bool:
        """True when the workload has no in-flight work left."""
        raise NotImplementedError

    def verify(self, uid: str) -> Dict[str, Any]:
        """Issue a real business request. Must raise BackendError on failure."""
        raise NotImplementedError

    def close_gate(self, pool_id: str, uid: str) -> Dict[str, Any]:
        """Stop admitting new requests to ``uid``."""
        raise NotImplementedError

    def open_gate(self, pool_id: str, uid: str) -> Dict[str, Any]:
        """Resume admitting requests to ``uid``."""
        raise NotImplementedError

    # -- sleep / wake (optional) -------------------------------------------
    # Default implementations report "unsupported" rather than silently
    # no-op'ing, so a sleep-mode handoff cannot pass on a backend that never
    # slept anything.
    def sleep_workload(self, uid: str, level: int) -> Dict[str, Any]:
        return {"supported": False, "reason": "backend_does_not_implement_sleep"}

    def wake_workload(self, uid: str) -> Dict[str, Any]:
        return {"supported": False, "reason": "backend_does_not_implement_wake"}

    def sleep_state(self, uid: str) -> Optional[bool]:
        """True/False when the workload reports it; ``None`` when unknown."""
        return None


# ---------------------------------------------------------------------------
# GPU release probe
# ---------------------------------------------------------------------------

class GpuReleaseProbe:
    """Reports actual GPU memory usage in MiB, or ``None`` when unknown."""

    def memory_used_mb(self) -> Optional[float]:
        raise NotImplementedError


class NullGpuProbe(GpuReleaseProbe):
    def memory_used_mb(self) -> Optional[float]:
        return None


class CommandGpuProbe(GpuReleaseProbe):
    """Run a shell command that prints used MiB (e.g. ``ssh node nvidia-smi``)."""

    def __init__(self, command: str, timeout: int = 15):
        self.command = command
        self.timeout = timeout

    def memory_used_mb(self) -> Optional[float]:
        try:
            result = subprocess.run(
                self.command, shell=True, capture_output=True, text=True, timeout=self.timeout
            )
            if result.returncode:
                return None
            return float(result.stdout.strip().splitlines()[0])
        except (ValueError, IndexError, subprocess.SubprocessError, OSError):
            return None


class HttpGpuProbe(GpuReleaseProbe):
    """Query a metrics endpoint that returns ``{"memoryUsedMb": <number>}``."""

    def __init__(self, url: str, timeout: int = 5):
        self.url = url
        self.timeout = timeout

    def memory_used_mb(self) -> Optional[float]:
        try:
            with urllib.request.urlopen(self.url, timeout=self.timeout) as resp:
                payload = json.loads(resp.read())
            value = payload.get("memoryUsedMb")
            return float(value) if value is not None else None
        except (urllib.error.URLError, ValueError, OSError):
            return None


class SamplerGpuProbe(GpuReleaseProbe):
    """Read the newest sample written by ``scripts/collect/gpu_sampler.py``.

    Only samples younger than ``max_age_seconds`` are trusted — a stale sample
    is treated as "unknown", never as "released".
    """

    def __init__(self, db_path=None, max_age_seconds: int = 120):
        self.db_path = db_path
        self.max_age_seconds = max_age_seconds

    def memory_used_mb(self) -> Optional[float]:
        try:
            import profiling_store

            rows = profiling_store.read_gpu_usage(self.db_path, limit=1)
        except Exception:  # noqa: BLE001
            return None
        if not rows:
            return None
        row = rows[0]
        if row.get("source") != "measured":
            return None
        used = row.get("memory_used_gb")
        if used is None:
            return None
        try:
            from datetime import datetime, timezone

            sampled = datetime.fromisoformat(str(row["timestamp"]).replace("Z", "+00:00"))
            if sampled.tzinfo is None:
                sampled = sampled.replace(tzinfo=timezone.utc)
            age = (datetime.now(timezone.utc) - sampled).total_seconds()
        except (KeyError, ValueError):
            return None
        if age > self.max_age_seconds:
            return None
        return float(used) * 1024.0


def build_gpu_probe(db_path=None) -> GpuReleaseProbe:
    """Pick a probe from the environment (explicit config wins)."""
    command = os.environ.get("TRAININFER_GPU_RELEASE_CMD")
    if command:
        return CommandGpuProbe(command)
    url = os.environ.get("TRAININFER_GPU_METRICS_URL")
    if url:
        return HttpGpuProbe(url)
    if os.environ.get("TRAININFER_GPU_PROBE", "sampler") == "sampler":
        return SamplerGpuProbe(db_path)
    return NullGpuProbe()


# ---------------------------------------------------------------------------
# Kubernetes / workload backend
# ---------------------------------------------------------------------------

@dataclass
class WorkloadSpec:
    """How to operate one workload."""

    uid: str                      # Deployment name
    kind: str                     # "text" | "video"
    endpoint: str                 # base URL for drain / verify probes
    label: Optional[str] = None   # pod label selector, defaults to app=<uid>
    smoke_payload: Optional[Dict[str, Any]] = None
    drain_path: str = "/queue"
    verify_timeout_s: int = 150
    # Sleep / wake (vLLM sleep mode). ``sleep_path`` empty means the workload
    # cannot sleep, and the driver must say so instead of pretending it did.
    sleep_path: Optional[str] = None
    wake_path: str = "/wake_up"
    sleeping_path: str = "/is_sleeping"

    @property
    def pod_label(self) -> str:
        return self.label or f"app={self.uid}"

    @property
    def can_sleep(self) -> bool:
        return bool(self.sleep_path)


class KubernetesBackend(HandoffBackend):
    """Backend talking to the kube-api-server sidecar and workload endpoints."""

    def __init__(
        self,
        sidecar_url: str,
        workloads: Dict[str, WorkloadSpec],
        timeout: int = 15,
        gate_hook: Optional[Callable[[str, str, bool], Dict[str, Any]]] = None,
    ):
        self.sidecar_url = sidecar_url.rstrip("/")
        self.workloads = workloads
        self.timeout = timeout
        self.gate_hook = gate_hook

    # -- sidecar helpers ---------------------------------------------------
    def _request(self, method: str, path: str, params=None, body=None):
        query = ""
        if params:
            from urllib.parse import urlencode

            query = "?" + urlencode({k: v for k, v in params.items() if v is not None})
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            self.sidecar_url + path + query, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                payload = resp.read()
        except urllib.error.HTTPError as exc:
            raise BackendError(f"{method} {path} failed: HTTP {exc.code}") from exc
        except (urllib.error.URLError, OSError) as exc:
            raise BackendError(f"{method} {path} failed: {exc}") from exc
        return json.loads(payload) if payload else {}

    def deployment(self, uid: str) -> Dict[str, Any]:
        payload = self._request("GET", f"/api/kube/deployments/{uid}")
        dep = payload.get("deployment") or {}
        spec = dep.get("spec") or {}
        status = dep.get("status") or {}
        meta = dep.get("metadata") or {}
        return {
            "replicas": spec.get("replicas", 0),
            "availableReplicas": status.get("availableReplicas", 0),
            "readyReplicas": status.get("readyReplicas", 0),
            "resourceVersion": meta.get("resourceVersion"),
        }

    def scale(self, uid: str, replicas: int) -> None:
        current = self.deployment(uid)
        self._request(
            "POST",
            f"/api/kube/deployments/{uid}/scale",
            body={
                "replicas": replicas,
                "currentReplicas": str(current["replicas"]),
                "resourceVersion": current.get("resourceVersion") or "",
            },
        )

    def pods(self, uid: str) -> List[Dict[str, Any]]:
        spec = self.workloads.get(uid)
        label = spec.pod_label if spec else f"app={uid}"
        payload = self._request("GET", "/api/kube/pods", params={"label": label})
        return payload.get("pods") or []

    def cache_mounts(self, uid: str) -> List[str]:
        """Every ``volumeMount.mountPath`` declared on the workload's containers."""
        payload = self._request("GET", f"/api/kube/deployments/{uid}")
        dep = payload.get("deployment") or {}
        template = ((dep.get("spec") or {}).get("template") or {}).get("spec") or {}
        mounts: List[str] = []
        for container in template.get("containers") or []:
            for mount in container.get("volumeMounts") or []:
                path = mount.get("mountPath")
                if path:
                    mounts.append(path)
        return sorted(set(mounts))

    # -- workload probes ---------------------------------------------------
    def _http(self, url: str, payload=None, timeout: int = 25):
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
        return json.loads(body) if body else {}

    def queue_empty(self, uid: str) -> bool:
        spec = self.workloads.get(uid)
        if spec is None:
            raise BackendError(f"unknown workload {uid}")
        if spec.kind == "video":
            queue = self._http(spec.endpoint + spec.drain_path)
            return not queue.get("queue_running") and not queue.get("queue_pending")
        # text: vLLM exposes running requests through /metrics
        try:
            with urllib.request.urlopen(spec.endpoint + "/metrics", timeout=self.timeout) as resp:
                text = resp.read().decode("utf-8", errors="replace")
        except (urllib.error.URLError, OSError) as exc:
            raise BackendError(f"text drain probe failed: {exc}") from exc
        running = 0
        for line in text.splitlines():
            if line.startswith("vllm:num_requests_running"):
                try:
                    running = float(line.split()[-1])
                except ValueError:
                    running = 0
                break
        return running == 0

    def verify(self, uid: str) -> Dict[str, Any]:
        spec = self.workloads.get(uid)
        if spec is None:
            raise BackendError(f"unknown workload {uid}")
        if spec.kind == "text":
            payload = {
                "model": (spec.smoke_payload or {}).get("model", "default"),
                "messages": [{"role": "user", "content": "Say hello."}],
                "max_tokens": 8,
            }
            result = self._http(spec.endpoint + "/v1/chat/completions", payload)
            if not result.get("choices"):
                raise BackendError("text verification returned no choices")
            return {
                "businessValidated": True,
                "probeResult": "chat_completion_ok",
                "model": payload["model"],
            }

        # video: submit a real workflow and wait for an MP4
        workflow = spec.smoke_payload
        if not workflow:
            raise BackendError(f"video workload {uid} has no smoke payload")
        submitted = self._http(spec.endpoint + "/prompt", workflow)
        prompt_id = submitted.get("prompt_id")
        if not prompt_id:
            raise BackendError("video verification got no prompt_id")
        deadline = time.monotonic() + spec.verify_timeout_s
        while time.monotonic() < deadline:
            record = self._http(spec.endpoint + f"/history/{prompt_id}").get(prompt_id)
            if record:
                status = (record.get("status") or {}).get("status_str")
                if status == "success":
                    files = [
                        item["filename"]
                        for output in (record.get("outputs") or {}).values()
                        for item in output.get("images", [])
                        if str(item.get("filename", "")).endswith(".mp4")
                    ]
                    if not files:
                        raise BackendError("video verification produced no MP4")
                    return {
                        "businessValidated": True,
                        "probeResult": "video_generated",
                        "promptId": prompt_id,
                        "files": files,
                    }
                if status == "error":
                    raise BackendError(f"video workflow failed: {record.get('status')}")
            time.sleep(3)
        raise BackendError("video verification timed out")

    # -- gate --------------------------------------------------------------
    def close_gate(self, pool_id: str, uid: str) -> Dict[str, Any]:
        if self.gate_hook:
            return self.gate_hook(pool_id, uid, True)
        return {"gateClosed": False, "reason": "no_gate_hook"}

    def open_gate(self, pool_id: str, uid: str) -> Dict[str, Any]:
        if self.gate_hook:
            return self.gate_hook(pool_id, uid, False)
        return {"gateOpened": False, "reason": "no_gate_hook"}

    # -- sleep / wake (vLLM sleep mode) ------------------------------------
    def _spec(self, uid: str) -> WorkloadSpec:
        spec = self.workloads.get(uid)
        if spec is None:
            raise BackendError(f"unknown workload {uid}")
        return spec

    def _workload_http(self, method: str, url: str, payload=None, timeout: int = 30):
        """Call a workload endpoint; HTTP errors surface as BackendError."""
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read()
        except urllib.error.HTTPError as exc:
            raise BackendError(f"{method} {url} failed: HTTP {exc.code}") from exc
        except (urllib.error.URLError, OSError) as exc:
            raise BackendError(f"{method} {url} failed: {exc}") from exc
        return json.loads(body) if body else {}

    def sleep_workload(self, uid: str, level: int) -> Dict[str, Any]:
        spec = self._spec(uid)
        if not spec.sleep_path:
            return {"supported": False, "reason": "workload_has_no_sleep_path"}
        path = spec.sleep_path
        if "{level}" in path:
            path = path.replace("{level}", str(level))
        elif "level=" not in path:
            path = f"{path}{'&' if '?' in path else '?'}level={level}"
        started = time.monotonic()
        response = self._workload_http("POST", spec.endpoint + path, {}, timeout=60)
        return {
            "supported": True,
            "acknowledged": True,
            "level": level,
            "seconds": round(time.monotonic() - started, 3),
            "response": response,
        }

    def wake_workload(self, uid: str) -> Dict[str, Any]:
        spec = self._spec(uid)
        if not spec.sleep_path:
            return {"supported": False, "reason": "workload_has_no_sleep_path"}
        started = time.monotonic()
        response = self._workload_http("POST", spec.endpoint + spec.wake_path, {}, timeout=120)
        return {
            "supported": True,
            "acknowledged": True,
            "seconds": round(time.monotonic() - started, 3),
            "response": response,
        }

    def sleep_state(self, uid: str) -> Optional[bool]:
        """Ask vLLM whether it is asleep. ``None`` when it cannot be known.

        Used only as corroboration; VRAM evidence stays primary because
        ``/is_sleeping`` is not part of every vLLM build.
        """
        spec = self._spec(uid)
        if not spec.sleep_path:
            return None
        try:
            payload = self._workload_http(
                "GET", spec.endpoint + spec.sleeping_path, timeout=10
            )
        except BackendError:
            return None
        value = payload.get("is_sleeping")
        return bool(value) if isinstance(value, bool) else None



# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------

@dataclass
class DriverConfig:
    preflight_timeout_s: int = 30
    quiesce_timeout_s: int = 60
    drain_timeout_s: int = 420
    release_timeout_s: int = 180
    gpu_release_threshold_mb: float = 2048.0
    start_timeout_s: int = 480
    verify_timeout_s: int = 180
    open_timeout_s: int = 60
    poll_interval_s: float = 3.0
    require_gpu_release: bool = True
    # ``scale``: 缩容到 0 再冷启动（默认，行为与本轮之前一致）。
    # ``sleep``: 源 Pod 保留、只切 vLLM sleep，目标用 wake 代替冷启动；
    #            要求两个工作负载常驻同一节点（K8s 侧允许共存）。
    release_mode: str = "scale"
    sleep_level: int = 1
    sleep_timeout_s: int = 90
    wake_timeout_s: int = 180

    def __post_init__(self) -> None:
        if self.release_mode not in {"scale", "sleep"}:
            raise ValueError(
                f"release_mode 只能是 scale 或 sleep，收到 {self.release_mode!r}"
            )


class HandoffDriver:
    """Executes one handoff operation end to end."""

    def __init__(
        self,
        executor: HandoffExecutor,
        backend: HandoffBackend,
        gpu_probe: Optional[GpuReleaseProbe] = None,
        config: Optional[DriverConfig] = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.executor = executor
        self.backend = backend
        self.gpu_probe = gpu_probe or NullGpuProbe()
        self.config = config or DriverConfig()
        self._sleep = sleep
        self._clock = clock

    # -- helpers -----------------------------------------------------------
    def _wait_for(self, predicate: Callable[[], bool], timeout_s: int, description: str) -> float:
        started = self._clock()
        deadline = started + timeout_s
        last_error: Optional[Exception] = None
        while self._clock() < deadline:
            try:
                if predicate():
                    return self._clock() - started
            except BackendError as exc:
                last_error = exc
            self._sleep(self.config.poll_interval_s)
        if last_error:
            raise BackendError(f"{description} failed: {last_error}") from last_error
        raise BackendError(f"{description} timed out after {timeout_s}s")

    def _phase_started(self) -> float:
        return self._clock()

    def _elapsed_ms(self, started: float) -> int:
        return max(0, int((self._clock() - started) * 1000))

    def _transition(self, operation_id, phase, evidence, started, outcome=None, error=None) -> bool:
        return self.executor.transition_phase(
            operation_id,
            phase,
            evidence,
            outcome=outcome,
            error=error,
            duration_ms=self._elapsed_ms(started),
        )

    # -- main entry --------------------------------------------------------
    def run(self, operation_id: str) -> Dict[str, Any]:
        """Execute the operation. Never raises; returns a summary dict."""
        operation = self.executor.get_operation(operation_id)
        if operation is None:
            return {"operationId": operation_id, "status": "not_found"}

        if operation.phase == HandoffPhase.BLOCKED:
            # 允许从 BLOCKED 重试：回到 PREFLIGHT 重新做前置检查
            self.executor.transition_phase(
                operation_id, HandoffPhase.PREFLIGHT, {"retry": True}
            )
            operation = self.executor.get_operation(operation_id)

        if operation.phase != HandoffPhase.PREFLIGHT:
            return {
                "operationId": operation_id,
                "status": "not_runnable",
                "phase": operation.phase.value,
            }

        source, target = operation.source_uid, operation.target_uid
        sleep_mode = self.config.release_mode == "sleep"
        needs_restore = False
        resume_started: Optional[float] = None
        phase_started = self._phase_started()

        try:
            # PREFLIGHT ----------------------------------------------------
            source_state = self.backend.deployment(source)
            target_state = self.backend.deployment(target)
            evidence = {
                "sourceReplicas": source_state["replicas"],
                "targetReplicas": target_state["replicas"],
                "sourceAvailable": source_state["availableReplicas"],
            }
            if source_state["replicas"] == 0 and target_state["replicas"] == 0:
                raise HandoffBlocked("both workloads are scaled to zero")
            phase_started = self._phase_started()
            self._transition(operation_id, HandoffPhase.QUIESCE, evidence, phase_started)

            # QUIESCE ------------------------------------------------------
            gate = self.backend.close_gate(operation.pool_id, source)
            evidence = {"gateClosed": bool(gate.get("gateClosed", True)), **gate}
            phase_started = self._phase_started()
            self._transition(operation_id, HandoffPhase.DRAIN, evidence, phase_started)

            # DRAIN --------------------------------------------------------
            waited = self._wait_for(
                lambda: self.backend.queue_empty(source),
                self.config.drain_timeout_s,
                "drain",
            )
            evidence = {"drained": True, "waitedSeconds": round(waited, 1)}
            phase_started = self._phase_started()
            self._transition(operation_id, HandoffPhase.RELEASE, evidence, phase_started)

            # RELEASE ------------------------------------------------------
            if sleep_mode:
                sleep_evidence = self._sleep_source(source)
                needs_restore = True
                gpu_evidence = self._wait_gpu_released()
                evidence = {
                    "releaseMode": "sleep",
                    "podsGone": False,
                    "sourceStillResident": True,
                    **sleep_evidence,
                    **gpu_evidence,
                }
            else:
                self.backend.scale(source, 0)
                needs_restore = True
                pods_waited = self._wait_for(
                    lambda: len(self.backend.pods(source)) == 0,
                    self.config.release_timeout_s,
                    "pod release",
                )
                gpu_evidence = self._wait_gpu_released()
                evidence = {
                    "releaseMode": "scale",
                    "podsGone": True,
                    "podWaitSeconds": round(pods_waited, 1),
                    "sleepAttempted": False,
                    "sleepSkippedReason": "release_mode=scale",
                    **gpu_evidence,
                }
            phase_started = self._phase_started()
            self._transition(operation_id, HandoffPhase.START, evidence, phase_started)

            # START --------------------------------------------------------
            if sleep_mode:
                target_state = self.backend.deployment(target)
                if target_state["availableReplicas"] < 1:
                    raise HandoffBlocked(
                        "sleep 模式要求目标工作负载常驻，才能用 wake 代替冷启动；"
                        f"当前 {target}: replicas={target_state['replicas']}, "
                        f"available={target_state['availableReplicas']}。"
                        "请先把目标按常驻副本部署，或改用 release_mode=scale"
                    )
                resume_started = self._clock()
                wake_evidence = self._wake_target(target)
                evidence = {
                    "targetStarted": True,
                    "startMode": "wake",
                    "availableReplicas": target_state["availableReplicas"],
                    **wake_evidence,
                }
            else:
                self.backend.scale(target, 1)
                start_waited = self._wait_for(
                    lambda: self.backend.deployment(target)["availableReplicas"] >= 1,
                    self.config.start_timeout_s,
                    "target start",
                )
                evidence = {
                    "targetStarted": True,
                    "startMode": "cold_start",
                    "availableReplicas": 1,
                    "startWaitSeconds": round(start_waited, 1),
                }
            phase_started = self._phase_started()
            self._transition(operation_id, HandoffPhase.VERIFY, evidence, phase_started)

            # VERIFY -------------------------------------------------------
            verify_evidence = self.backend.verify(target)
            evidence = {
                "handoffVerified": True,
                **verify_evidence,
            }
            if resume_started is not None:
                # wake 请求 → 业务验证通过，这一段才是真实的"唤醒成本"
                evidence["resumeCostSeconds"] = round(self._clock() - resume_started, 1)
            phase_started = self._phase_started()
            self._transition(operation_id, HandoffPhase.OPEN, evidence, phase_started)

            # OPEN ---------------------------------------------------------
            gate = self.backend.open_gate(operation.pool_id, target)
            evidence = {
                "gateOpened": bool(gate.get("gateOpened", True)),
                "gpuReleased": True,
                "businessValidated": True,
                **gate,
            }
            phase_started = self._phase_started()
            self._transition(
                operation_id,
                HandoffPhase.SUCCEEDED,
                evidence,
                phase_started,
                outcome=HandoffOutcome.COMPLETED,
            )
            return {
                "operationId": operation_id,
                "status": "succeeded",
                "phase": HandoffPhase.SUCCEEDED.value,
            }

        except HandoffBlocked as exc:
            # BLOCKED 也可能发生在源工作负载已经缩容/睡眠之后（例如显存未释放），
            # 此时必须先把源恢复，否则池子会停在"两个工作负载都不可用"的状态。
            rolled_back = False
            gate_restored = False
            if needs_restore:
                rolled_back = self._rollback(
                    operation_id, source, target, str(exc), sleep_mode=sleep_mode
                )
            else:
                # 源从未释放：它还在正常服务，只是 QUIESCE 把闸门关了。
                # 不重开闸门的话，一次失败的交接就会把整个池子挂死在拒绝服务状态。
                gate_restored = self._reopen_gate(operation_id, source)
            self._fail(operation_id, str(exc), phase_started, blocked=True,
                       rolled_back=rolled_back)
            return {
                "operationId": operation_id,
                "status": "blocked",
                "error": str(exc),
                "sourceRestored": rolled_back,
                "gateRestored": gate_restored,
            }

        except Exception as exc:  # noqa: BLE001 - 任何失败都要落到状态机
            rolled_back = False
            gate_restored = False
            if needs_restore:
                rolled_back = self._rollback(
                    operation_id, source, target, str(exc), sleep_mode=sleep_mode
                )
            else:
                gate_restored = self._reopen_gate(operation_id, source)
            self._fail(operation_id, str(exc), phase_started, rolled_back=rolled_back)
            return {
                "operationId": operation_id,
                "status": "rolled_back" if rolled_back else "failed",
                "error": str(exc),
                "gateRestored": gate_restored,
            }

    # -- sleep / wake ------------------------------------------------------
    def _sleep_source(self, uid: str) -> Dict[str, Any]:
        """Put the source to sleep. Raises HandoffBlocked when it did not sleep.

        Sleep is only an honest substitute for scaling down when the memory is
        really gone; otherwise the target cannot start and the whole handoff is
        a lie. So a sleep that is neither acknowledged nor corroborated by a
        VRAM drop blocks the operation instead of being recorded as success.
        """
        level = self.config.sleep_level
        result = self.backend.sleep_workload(uid, level)
        if not result.get("supported"):
            raise HandoffBlocked(
                "release_mode=sleep 但工作负载不支持 sleep："
                f"{result.get('reason', 'unknown')}（workload={uid}）"
            )
        # vLLM 的 /sleep 是同步返回的，但显存回收仍要几秒；先等它自己报告
        state = self._wait_sleep_state(uid, True, self.config.sleep_timeout_s)
        return {
            "sleepAttempted": True,
            "sleepAcknowledged": bool(result.get("acknowledged")),
            "sleepLevel": level,
            "sleepSeconds": result.get("seconds"),
            "sleepStateEndpoint": state,
        }

    def _wake_target(self, uid: str) -> Dict[str, Any]:
        result = self.backend.wake_workload(uid)
        if not result.get("supported"):
            raise HandoffBlocked(
                "目标工作负载不支持 wake，无法在 sleep 模式下接手："
                f"{result.get('reason', 'unknown')}（workload={uid}）"
            )
        state = self._wait_sleep_state(uid, False, self.config.wake_timeout_s)
        return {
            "wakeAcknowledged": bool(result.get("acknowledged")),
            "wakeSeconds": result.get("seconds"),
            "sleepStateEndpoint": state,
        }

    def _wait_sleep_state(
        self, uid: str, expected: bool, timeout_s: int
    ) -> Optional[bool]:
        """Poll ``/is_sleeping``；接口不存在时立即返回 ``None``（未知不猜测）。"""
        deadline = self._clock() + timeout_s
        last: Optional[bool] = None
        while self._clock() < deadline:
            last = self.backend.sleep_state(uid)
            if last is None:
                return None
            if last is expected:
                return last
            self._sleep(self.config.poll_interval_s)
        return last

    # -- GPU release -------------------------------------------------------
    def _wait_gpu_released(self) -> Dict[str, Any]:
        """Wait until actual GPU memory drops below the threshold."""
        threshold = self.config.gpu_release_threshold_mb
        started = self._clock()
        deadline = started + self.config.release_timeout_s
        last_seen: Optional[float] = None

        while self._clock() < deadline:
            used = self.gpu_probe.memory_used_mb()
            if used is not None:
                last_seen = used
                if used <= threshold:
                    return {
                        "gpuReleased": True,
                        "gpuMemoryUsedMb": round(used, 1),
                        "gpuReleaseWaitSeconds": round(self._clock() - started, 1),
                    }
            self._sleep(self.config.poll_interval_s)

        if not self.config.require_gpu_release:
            return {
                "gpuReleased": False,
                "gpuMemoryUsedMb": last_seen,
                "gpuReleaseVerified": False,
                "note": "gpu release probe unavailable; proceeding by configuration",
            }
        raise HandoffBlocked(
            "GPU 显存未确认释放"
            + (f"（最后读数 {last_seen:.0f} MiB，阈值 {threshold:.0f} MiB）" if last_seen is not None
               else "（没有可用的显存探针）")
        )

    # -- failure paths -----------------------------------------------------
    def _reopen_gate(self, operation_id: str, source: str) -> bool:
        operation = self.executor.get_operation(operation_id)
        if operation is None:
            return False
        try:
            result = self.backend.open_gate(operation.pool_id, source)
        except Exception:  # noqa: BLE001 - 闸门恢复失败要如实上报
            return False
        return bool(result.get("gateOpened", False))

    def _rollback(
        self, operation_id: str, source: str, target: str, reason: str,
        sleep_mode: bool = False,
    ) -> bool:
        """Restore the source workload. Returns True when it is serving again."""
        if sleep_mode:
            # 目标可能是被 wake 起来的，先让它回去睡，避免两个都占着显存
            try:
                self.backend.sleep_workload(target, self.config.sleep_level)
            except (BackendError, NotImplementedError):
                pass
            try:
                wake = self.backend.wake_workload(source)
                if not wake.get("supported"):
                    return False
                self._wait_sleep_state(source, False, self.config.wake_timeout_s)
                # wake 只是"接口说醒了"，真正能服务还要过一次业务探测
                self.backend.verify(source)
                self.backend.open_gate(
                    self.executor.get_operation(operation_id).pool_id, source
                )
                return True
            except Exception:  # noqa: BLE001 - 回滚失败必须如实上报
                return False

        try:
            self.backend.scale(target, 0)
        except BackendError:
            pass
        try:
            self.backend.scale(source, 1)
            self._wait_for(
                lambda: self.backend.deployment(source)["availableReplicas"] >= 1,
                self.config.start_timeout_s,
                "rollback start",
            )
            self.backend.open_gate(self.executor.get_operation(operation_id).pool_id, source)
            return True
        except Exception:  # noqa: BLE001 - 回滚失败必须如实上报
            return False

    def _fail(self, operation_id: str, error: str, started: float, blocked: bool = False,
              rolled_back: bool = False) -> None:
        operation = self.executor.get_operation(operation_id)
        if operation is None:
            return
        terminal = HandoffPhase.BLOCKED if blocked else HandoffPhase.FAILED
        if rolled_back and operation.phase in (HandoffPhase.START, HandoffPhase.VERIFY):
            terminal = HandoffPhase.ROLLED_BACK
        outcome = (
            HandoffOutcome.BLOCKED if blocked
            else HandoffOutcome.ROLLED_BACK if rolled_back
            else HandoffOutcome.FAILED
        )
        recorded = self.executor.transition_phase(
            operation_id,
            terminal,
            {"error": error, "rolledBack": rolled_back},
            outcome=outcome,
            error=error,
            duration_ms=self._elapsed_ms(started),
        )
        if not recorded and terminal != HandoffPhase.FAILED:
            # 状态机拒绝了该转移（例如当前阶段不允许进入 BLOCKED）。绝不能把
            # 操作留在中间态，否则看门狗和重试逻辑都会以为它还在跑。
            self.executor.transition_phase(
                operation_id,
                HandoffPhase.FAILED,
                {"error": error, "rolledBack": rolled_back,
                 "rejectedTerminal": terminal.value},
                outcome=HandoffOutcome.FAILED,
                error=error,
                duration_ms=self._elapsed_ms(started),
            )


# ---------------------------------------------------------------------------
# Workload registry helper
# ---------------------------------------------------------------------------

def default_workloads() -> Dict[str, WorkloadSpec]:
    """Workload specs for the sdmai text/video pair.

    Overridable through ``TRAININFER_HANDOFF_WORKLOADS`` (JSON file path) so the
    driver is not hard-wired to one cluster.
    """
    override = os.environ.get("TRAININFER_HANDOFF_WORKLOADS")
    if override and os.path.exists(override):
        with open(override, "r", encoding="utf-8") as stream:
            raw = json.load(stream)
        return {
            uid: WorkloadSpec(
                uid=uid,
                kind=spec["kind"],
                endpoint=spec["endpoint"],
                label=spec.get("label"),
                smoke_payload=spec.get("smokePayload"),
                drain_path=spec.get("drainPath", "/queue"),
                verify_timeout_s=spec.get("verifyTimeoutSeconds", 150),
                sleep_path=spec.get("sleepPath"),
                wake_path=spec.get("wakePath", "/wake_up"),
                sleeping_path=spec.get("sleepingPath", "/is_sleeping"),
            )
            for uid, spec in raw.items()
        }

    text_uid = os.environ.get("TRAININFER_TEXT_DEPLOYMENT", "sdmai-vllm")
    video_uid = os.environ.get("TRAININFER_VIDEO_DEPLOYMENT", "sdmai-wan22")
    return {
        text_uid: WorkloadSpec(
            uid=text_uid,
            kind="text",
            endpoint=os.environ.get("TRAININFER_TEXT_ENDPOINT", "http://192.168.110.186:11434"),
            smoke_payload={"model": os.environ.get("TRAININFER_TEXT_MODEL", "qwen3-coder:30b")},
            # vLLM 的 sleep 端点：POST /sleep?level=N，唤醒 POST /wake_up。
            # 只有 vLLM 侧真的用 --enable-sleep-mode 启动才有效；没有这个参数时
            # 调用会返回 404，driver 会如实报"不支持"而不是假装睡过了。
            sleep_path=os.environ.get("TRAININFER_TEXT_SLEEP_PATH", "/sleep?level={level}"),
        ),
        video_uid: WorkloadSpec(
            uid=video_uid,
            kind="video",
            endpoint=os.environ.get("TRAININFER_VIDEO_ENDPOINT", "http://sdmai-wan22:8188"),
            smoke_payload=_load_video_smoke(),
        ),
    }


def _load_video_smoke() -> Optional[Dict[str, Any]]:
    path = os.environ.get("TRAININFER_VIDEO_SMOKE", "deploy/local/sdmai-wan22-smoke.json")
    try:
        with open(path, "r", encoding="utf-8") as stream:
            return json.load(stream)
    except (OSError, ValueError):
        return None
