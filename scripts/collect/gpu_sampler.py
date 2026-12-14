#!/usr/bin/env python3
"""Node-level GPU sampler — the missing input of the whole platform.

Every revenue / card-hour / profiling number in this project is derived from
device telemetry.  Until something actually reads the GPU, all of those modules
are structurally empty.  This script is that "something".

Design rules (they matter more than the code):

1. **Never fabricate.**  If ``nvidia-smi`` is missing, fails, or returns
   unparsable core fields, nothing is written and the process exits non-zero.
   A missing sample is recoverable; a fabricated one poisons every downstream
   report and is very hard to find later.
2. **Never guess the owner.**  The workload type is resolved from evidence
   only: an in-flight handoff operation, or the set of deployments that the
   kube sidecar reports as *ready*.  Anything ambiguous becomes ``unknown`` —
   never ``idle``, never a default.
3. **Every row is ``source='measured'``.**  The console renders measured /
   estimated / demo differently; this script only ever writes measured.

Two stores are written on purpose:

* ``device_sampler.db`` (``device_samples``) — owner-aware samples, the input
  of card-hour accounting and the four-way time classification.
* ``profiling.db`` (``gpu_usage``) — the raw telemetry series consumed by
  ``GET /api/gpu/usage`` and by ``SamplerGpuProbe`` in ``handoff_driver``
  (the GPU-memory-released check during RELEASE).  Same reading, two views.

Usage::

    # one shot, for a CronJob
    python scripts/collect/gpu_sampler.py --once

    # foreground loop, 60s granularity
    python scripts/collect/gpu_sampler.py --interval 60

    # inspect without writing
    python scripts/collect/gpu_sampler.py --once --dry-run
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

# Console modules live next to this script's grandparent.
_CONSOLE = Path(__file__).resolve().parents[2] / "console"
if str(_CONSOLE) not in sys.path:
    sys.path.insert(0, str(_CONSOLE))

from _timeutil import utc_now_iso  # noqa: E402

DEFAULT_SIDECAR = "http://127.0.0.1:8090"
DEFAULT_INTERVAL = 60

# Deployment name -> workload type.  Override with --workload-map when the
# cluster naming changes; an unmapped deployment is simply not counted, which
# degrades to ``unknown`` rather than to a wrong answer.
DEFAULT_WORKLOAD_MAP: Dict[str, str] = {
    "sdmai-vllm": "text",
    "sdmai-wan22": "video",
    "sdmai-grpo": "train",
}

# Phases during which the GPU is being handed over: nobody owns it productively.
ACTIVE_HANDOFF_PHASES = {
    "PREFLIGHT",
    "QUIESCE",
    "DRAIN",
    "RELEASE",
    "START",
    "VERIFY",
    "OPEN",
}


class SamplerError(RuntimeError):
    """Raised when a sample cannot be taken honestly."""


# ---------------------------------------------------------------------------
# nvidia-smi
# ---------------------------------------------------------------------------


@dataclass
class GpuReading:
    """One parsed ``nvidia-smi`` GPU row."""

    index: str
    uuid: str
    name: str
    utilization_pct: Optional[float]
    memory_used_mb: Optional[float]
    memory_total_mb: Optional[float]
    temperature_c: Optional[float]
    power_w: Optional[float]
    missing_fields: List[str] = field(default_factory=list)

    @property
    def core_ok(self) -> bool:
        """Utilisation and memory must be present or the sample is useless."""
        return self.utilization_pct is not None and self.memory_used_mb is not None


@dataclass
class ComputeApp:
    gpu_uuid: str
    pid: str
    used_memory_mb: Optional[float]
    process_name: str


def _parse_float(raw: str) -> Optional[float]:
    text = (raw or "").strip()
    if not text or text.upper() in {"N/A", "[N/A]", "NOT SUPPORTED", "UNKNOWN"}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


class NvidiaSmiReader:
    """Thin, injectable wrapper around the ``nvidia-smi`` CLI."""

    GPU_FIELDS = (
        "index",
        "uuid",
        "name",
        "utilization.gpu",
        "memory.used",
        "memory.total",
        "temperature.gpu",
        "power.draw",
    )
    APP_FIELDS = ("gpu_uuid", "pid", "used_memory", "process_name")

    def __init__(self, binary: str = "nvidia-smi", timeout: float = 10.0):
        self.binary = binary
        self.timeout = timeout

    def _run(self, query: str, fields: Sequence[str]) -> str:
        cmd = [
            self.binary,
            f"--query-{query}={','.join(fields)}",
            "--format=csv,noheader,nounits",
        ]
        try:
            proc = subprocess.run(
                cmd, capture_output=True, text=True, timeout=self.timeout, check=False
            )
        except FileNotFoundError as exc:
            raise SamplerError(f"{self.binary} not found on this node: {exc}") from exc
        except subprocess.TimeoutExpired as exc:
            raise SamplerError(f"{self.binary} timed out after {self.timeout}s") from exc
        if proc.returncode != 0:
            raise SamplerError(
                f"{self.binary} exited {proc.returncode}: {(proc.stderr or '').strip()[:300]}"
            )
        return proc.stdout

    def read_gpus(self) -> List[GpuReading]:
        out = self._run("gpu", self.GPU_FIELDS)
        readings: List[GpuReading] = []
        for line in out.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = [p.strip() for p in line.split(",")]
            if len(parts) < len(self.GPU_FIELDS):
                raise SamplerError(f"unparsable nvidia-smi row: {line!r}")
            index, uuid_, name = parts[0], parts[1], parts[2]
            util = _parse_float(parts[3])
            mem_used = _parse_float(parts[4])
            mem_total = _parse_float(parts[5])
            temp = _parse_float(parts[6])
            power = _parse_float(parts[7])
            missing = [
                label
                for label, value in (
                    ("utilization", util),
                    ("memory_used", mem_used),
                    ("memory_total", mem_total),
                    ("temperature", temp),
                    ("power", power),
                )
                if value is None
            ]
            readings.append(
                GpuReading(
                    index=index,
                    uuid=uuid_,
                    name=name,
                    utilization_pct=util,
                    memory_used_mb=mem_used,
                    memory_total_mb=mem_total,
                    temperature_c=temp,
                    power_w=power,
                    missing_fields=missing,
                )
            )
        if not readings:
            raise SamplerError("nvidia-smi returned no GPU rows")
        return readings

    def read_apps(self) -> List[ComputeApp]:
        try:
            out = self._run("compute-apps", self.APP_FIELDS)
        except SamplerError:
            # Process listing is supporting evidence only; its absence must not
            # discard an otherwise good telemetry sample.
            return []
        apps: List[ComputeApp] = []
        for line in out.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = [p.strip() for p in line.split(",")]
            if len(parts) < len(self.APP_FIELDS):
                continue
            apps.append(
                ComputeApp(
                    gpu_uuid=parts[0],
                    pid=parts[1],
                    used_memory_mb=_parse_float(parts[2]),
                    process_name=parts[3],
                )
            )
        return apps


# ---------------------------------------------------------------------------
# Cluster evidence
# ---------------------------------------------------------------------------


class SidecarClient:
    """Read-only client for the kube-api-server sidecar."""

    def __init__(self, base_url: str = DEFAULT_SIDECAR, timeout: float = 5.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def deployment_ready_replicas(self, name: str) -> Optional[int]:
        """Ready replicas, or ``None`` when the sidecar cannot answer."""
        url = f"{self.base_url}/api/kube/deployments/{name}"
        try:
            with urllib.request.urlopen(url, timeout=self.timeout) as resp:
                payload = json.loads(resp.read())
        except (urllib.error.URLError, ValueError, OSError):
            return None
        deployment = payload.get("deployment") or {}
        status = deployment.get("status") or {}
        ready = status.get("readyReplicas")
        if ready is None:
            ready = status.get("availableReplicas")
        if ready is None:
            spec_replicas = (deployment.get("spec") or {}).get("replicas")
            # A deployment scaled to zero is a real answer; a missing field is not.
            ready = spec_replicas if spec_replicas == 0 else None
        try:
            return int(ready) if ready is not None else None
        except (TypeError, ValueError):
            return None


def active_handoff_phase(db_path: Optional[Path] = None) -> tuple[Optional[str], bool]:
    """Phase of an in-flight handoff operation, if any.

    Returns ``(phase, readable)``.  ``readable=False`` means the state machine
    could not be read — the caller must not treat that as "no handoff running".
    """
    try:
        import handoff_executor
    except ImportError:
        return None, False
    try:
        executor = handoff_executor.get_handoff_executor(
            str(db_path) if db_path else None
        )
        operations = executor.get_operations()
    except Exception:  # noqa: BLE001
        return None, False
    for op in operations:
        phase = getattr(op.phase, "value", str(op.phase))
        if phase in ACTIVE_HANDOFF_PHASES:
            return phase, True
    return None, True


# ---------------------------------------------------------------------------
# Owner resolution
# ---------------------------------------------------------------------------


@dataclass
class OwnerDecision:
    owner: str
    reason: str
    evidence: Dict[str, Any]


def resolve_owner(
    *,
    gpu_uuid: str,
    apps: Sequence[ComputeApp],
    ready_workloads: Dict[str, Optional[int]],
    workload_map: Dict[str, str],
    sidecar_ok: bool,
    handoff_phase: Optional[str],
    handoff_readable: bool,
) -> OwnerDecision:
    """Decide who owns the GPU, from evidence only."""
    evidence: Dict[str, Any] = {
        "readyReplicas": ready_workloads,
        "sidecarReachable": sidecar_ok,
        "handoffPhase": handoff_phase,
        "handoffStateReadable": handoff_readable,
        "computeApps": [
            {"pid": a.pid, "process": a.process_name, "usedMemoryMb": a.used_memory_mb}
            for a in apps
            if a.gpu_uuid == gpu_uuid
        ],
    }

    if handoff_phase:
        return OwnerDecision("transition", f"handoff in phase {handoff_phase}", evidence)

    if not sidecar_ok or not handoff_readable:
        # Cannot prove idleness -> unknown.  This is the whole point: an
        # unreachable control plane must not silently become "idle hours".
        return OwnerDecision(
            "unknown", "cluster state unreadable; refusing to assume idle", evidence
        )

    ready = [
        (name, workload_map[name])
        for name, replicas in ready_workloads.items()
        if name in workload_map and (replicas or 0) > 0
    ]
    if len(ready) > 1:
        return OwnerDecision(
            "unknown",
            "more than one workload ready: " + ", ".join(n for n, _ in ready),
            evidence,
        )
    if len(ready) == 1:
        name, workload = ready[0]
        return OwnerDecision(workload, f"{name} ready", evidence)

    if evidence["computeApps"]:
        return OwnerDecision(
            "unknown", "no mapped workload ready but GPU has compute processes", evidence
        )
    return OwnerDecision("idle", "no workload ready and no compute process", evidence)


# ---------------------------------------------------------------------------
# Sampling
# ---------------------------------------------------------------------------


@dataclass
class SamplerConfig:
    data_dir: Path
    node_uid: str
    pool_id: str
    collector_id: str
    sidecar_url: str = DEFAULT_SIDECAR
    workload_map: Dict[str, str] = field(default_factory=lambda: dict(DEFAULT_WORKLOAD_MAP))
    nvidia_smi: str = "nvidia-smi"
    dry_run: bool = False

    @property
    def device_db(self) -> Path:
        return self.data_dir / "device_sampler.db"

    @property
    def profiling_db(self) -> Path:
        return self.data_dir / "profiling.db"

    @property
    def handoff_db(self) -> Path:
        return self.data_dir / "handoff_executor.db"


def collect_once(
    config: SamplerConfig,
    reader: Optional[NvidiaSmiReader] = None,
    sidecar: Optional[SidecarClient] = None,
) -> Dict[str, Any]:
    """Take one sample per GPU and persist it.  Returns a JSON-able report."""
    import device_sampler
    import profiling_store

    reader = reader or NvidiaSmiReader(config.nvidia_smi)
    sidecar = sidecar or SidecarClient(config.sidecar_url)

    gpus = reader.read_gpus()
    apps = reader.read_apps()

    ready_workloads = {
        name: sidecar.deployment_ready_replicas(name) for name in config.workload_map
    }
    sidecar_ok = all(value is not None for value in ready_workloads.values())

    phase, handoff_readable = active_handoff_phase(config.handoff_db)

    sampled_at = utc_now_iso()
    sampler = None

    def _sampler():
        """Create the store lazily so a fully-skipped run leaves no empty DB."""
        nonlocal sampler
        if sampler is None:
            sampler = device_sampler.get_device_sampler(str(config.device_db))
        return sampler

    written: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []

    for gpu in gpus:
        if not gpu.core_ok:
            skipped.append(
                {
                    "gpuUuid": gpu.uuid,
                    "reason": "core telemetry missing",
                    "missingFields": gpu.missing_fields,
                }
            )
            continue

        decision = resolve_owner(
            gpu_uuid=gpu.uuid,
            apps=apps,
            ready_workloads=ready_workloads,
            workload_map=config.workload_map,
            sidecar_ok=sidecar_ok,
            handoff_phase=phase,
            handoff_readable=handoff_readable,
        )

        quality = "good" if not gpu.missing_fields else "partial"
        metadata = {
            "poolId": config.pool_id,
            "gpuIndex": gpu.index,
            "gpuName": gpu.name,
            "memoryTotalMb": gpu.memory_total_mb,
            "ownerReason": decision.reason,
            "ownerEvidence": decision.evidence,
            "missingFields": gpu.missing_fields,
        }

        record = {
            "timestamp": sampled_at,
            "gpu_id": gpu.uuid,
            "gpu_model": gpu.name,
            "utilization": gpu.utilization_pct,
            "memory_used_gb": (gpu.memory_used_mb or 0.0) / 1024.0,
            "memory_total_gb": (gpu.memory_total_mb / 1024.0) if gpu.memory_total_mb else None,
            "temperature": gpu.temperature_c,
            "power_w": gpu.power_w,
            "source": profiling_store.SOURCE_MEASURED,
        }

        entry = {
            "gpuUuid": gpu.uuid,
            "owner": decision.owner,
            "ownerReason": decision.reason,
            "quality": quality,
            "utilization": gpu.utilization_pct,
            "memoryUsedMb": gpu.memory_used_mb,
            "powerW": gpu.power_w,
            "temperatureC": gpu.temperature_c,
        }

        if config.dry_run:
            entry["dryRun"] = True
            written.append(entry)
            continue

        assert not config.dry_run
        store = _sampler()
        store.register_device(
            device_uuid=gpu.uuid,
            node_uid=config.node_uid,
            device_model=gpu.name,
            memory_total_bytes=int((gpu.memory_total_mb or 0) * 1024 * 1024) or None,
        )
        stored = store.record_sample(
            device_sampler.DeviceSample(
                sample_id=f"sample-{uuid.uuid4().hex[:16]}",
                device_uuid=gpu.uuid,
                node_uid=config.node_uid,
                sample_at=sampled_at,
                collector_id=config.collector_id,
                busy_pct=float(gpu.utilization_pct or 0.0),
                memory_bytes=int((gpu.memory_used_mb or 0.0) * 1024 * 1024),
                power_w=float(gpu.power_w or 0.0),
                temperature_c=float(gpu.temperature_c or 0.0),
                owner=decision.owner,
                quality=quality,
                metadata=metadata,
            )
        )
        profiling_store.record_gpu_usage(record, config.profiling_db)
        entry["stored"] = stored
        written.append(entry)

    return {
        "sampledAt": sampled_at,
        "nodeUid": config.node_uid,
        "poolId": config.pool_id,
        "sidecarReachable": sidecar_ok,
        "handoffPhase": phase,
        "handoffStateReadable": handoff_readable,
        "written": written,
        "skipped": skipped,
        "dryRun": config.dry_run,
    }


def _load_workload_map(raw: Optional[str]) -> Dict[str, str]:
    if not raw:
        return dict(DEFAULT_WORKLOAD_MAP)
    path = Path(raw)
    text = path.read_text(encoding="utf-8") if path.exists() else raw
    mapping = json.loads(text)
    if not isinstance(mapping, dict):
        raise SamplerError("workload map must be a JSON object of deployment -> type")
    return {str(k): str(v) for k, v in mapping.items()}


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Node-level GPU sampler")
    parser.add_argument("--data-dir", default=os.environ.get("TRAININFER_DATA_DIR", "console/data"))
    parser.add_argument("--node-uid", default=socket.gethostname())
    parser.add_argument("--pool-id", default=os.environ.get("TRAININFER_POOL_ID", "default"))
    parser.add_argument("--collector-id", default=None)
    parser.add_argument("--sidecar-url", default=os.environ.get("TRAININFER_SIDECAR_URL", DEFAULT_SIDECAR))
    parser.add_argument("--workload-map", default=None, help="JSON file or inline JSON: deployment -> workload type")
    parser.add_argument("--nvidia-smi", default="nvidia-smi")
    parser.add_argument("--interval", type=int, default=DEFAULT_INTERVAL)
    parser.add_argument("--duration", type=int, default=0, help="seconds; 0 = until interrupted")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    config = SamplerConfig(
        data_dir=Path(args.data_dir),
        node_uid=args.node_uid,
        pool_id=args.pool_id,
        collector_id=args.collector_id or f"gpu-sampler@{args.node_uid}",
        sidecar_url=args.sidecar_url,
        workload_map=_load_workload_map(args.workload_map),
        nvidia_smi=args.nvidia_smi,
        dry_run=args.dry_run,
    )

    deadline = time.time() + args.duration if args.duration else None
    exit_code = 0

    while True:
        try:
            report = collect_once(config)
            print(json.dumps(report, ensure_ascii=False), flush=True)
        except SamplerError as exc:
            # Nothing is written; a non-zero exit makes the CronJob visible.
            print(json.dumps({"error": str(exc), "written": []}, ensure_ascii=False), flush=True)
            exit_code = 2
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"error": f"unexpected: {exc}", "written": []}, ensure_ascii=False), flush=True)
            exit_code = 3

        if args.once or (deadline and time.time() >= deadline):
            break
        time.sleep(max(1, args.interval))

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
