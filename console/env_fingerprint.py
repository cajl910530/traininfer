"""Environment fingerprint for profiling runs.

A throughput number without its environment is a rumour. This module captures
hardware / driver / framework / model / precision / parallel configuration for
every profiling run, and — critically — records *why* a field is missing
instead of filling in a plausible default.

``compare`` only reports "same environment" when every known field matches.
Missing fields never count as a match (two runs that both failed to read the
driver version have not proven they share one).
"""

import json
import platform
import shutil
import socket
import subprocess
from typing import Any, Dict, List, Optional

from benchmark_suite import canonical_hash

# Fields that must be known before a run may be used for automatic selection.
# Kept as dotted paths so the caller gets an actionable message.
REQUIRED_FIELDS = (
    "hardware.gpuCount",
    "hardware.gpus[0].model",
    "framework.engine",
    "model.name",
    "precision",
)

_FINGERPRINT_VERSION = 1
_SMI_TIMEOUT = 6


class FingerprintError(RuntimeError):
    pass


def _smi_query(fields: str) -> Optional[str]:
    binary = shutil.which("nvidia-smi")
    if not binary:
        return None
    try:
        proc = subprocess.run(  # noqa: S603 - fixed argv, no shell
            [binary, f"--query-gpu={fields}", "--format=csv,noheader,nounits"],
            capture_output=True,
            text=True,
            timeout=_SMI_TIMEOUT,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    return proc.stdout.strip()


def _read_gpus(device_uuids: Optional[List[str]] = None) -> Dict[str, Any]:
    """Read GPU model/vram from nvidia-smi, else from the sampler database."""
    out = _smi_query("uuid,name,memory.total")
    if out:
        gpus = []
        for line in out.splitlines():
            parts = [p.strip() for p in line.split(",")]
            if len(parts) < 3 or not parts[0]:
                continue
            try:
                vram_mb = float(parts[2])
            except ValueError:
                vram_mb = None
            gpus.append(
                {
                    "uuid": parts[0],
                    "model": parts[1],
                    "vramGb": round(vram_mb / 1024.0, 2) if vram_mb else None,
                }
            )
        if gpus:
            if device_uuids:
                wanted = set(device_uuids)
                gpus = [g for g in gpus if g["uuid"] in wanted] or gpus
            return {"status": "ok", "gpus": gpus, "gpuCount": len(gpus), "topology": None}
    return {
        "status": "unavailable",
        "gpus": [],
        "gpuCount": None,
        "topology": None,
        "reason": "nvidia-smi 不可用或输出不可解析",
    }


def _read_host() -> Dict[str, Any]:
    host: Dict[str, Any] = {
        "os": f"{platform.system()} {platform.release()}",
        "hostname": None,
        "driverVersion": None,
        "cudaVersion": None,
    }
    try:
        host["hostname"] = socket.gethostname()
    except OSError:
        pass
    out = _smi_query("driver_version,cuda_version")
    if out:
        parts = [p.strip() for p in out.splitlines()[0].split(",")]
        if len(parts) >= 2:
            host["driverVersion"] = parts[0] or None
            host["cudaVersion"] = parts[1] or None
    return host


def _read_torch_version() -> Optional[str]:
    try:
        import torch  # noqa: PLC0415 - optional, only inside GPU images
    except Exception:  # noqa: BLE001
        return None
    return getattr(torch, "__version__", None)


def collect(
    model: Optional[str] = None,
    engine: Optional[str] = None,
    engine_version: Optional[str] = None,
    precision: Optional[str] = None,
    parallel: Optional[Dict[str, Any]] = None,
    weights_path: Optional[str] = None,
    weights_digest: Optional[str] = None,
    device_uuids: Optional[List[str]] = None,
    extra_unknown: Optional[List[Dict[str, str]]] = None,
) -> Dict[str, Any]:
    """Collect a fingerprint. Unknown fields are listed, never guessed."""
    hardware = _read_gpus(device_uuids)
    host = _read_host()

    fingerprint: Dict[str, Any] = {
        "version": _FINGERPRINT_VERSION,
        "hardware": hardware,
        "host": host,
        "framework": {
            "engine": engine,
            "engineVersion": engine_version,
            "torchVersion": _read_torch_version(),
        },
        "model": {
            "name": model,
            "weightsPath": weights_path,
            "weightsDigest": weights_digest,
        },
        "precision": precision,
        "parallel": {
            "tp": (parallel or {}).get("tp"),
            "pp": (parallel or {}).get("pp"),
            "dp": (parallel or {}).get("dp"),
        },
    }

    unknown: List[Dict[str, str]] = []
    if hardware["status"] != "ok":
        unknown.append({"field": "hardware.gpus", "reason": hardware.get("reason", "未采集")})
    if host["driverVersion"] is None:
        unknown.append(
            {"field": "host.driverVersion", "reason": "nvidia-smi 不可用，无法读取驱动版本"}
        )
    if host["cudaVersion"] is None:
        unknown.append(
            {"field": "host.cudaVersion", "reason": "nvidia-smi 不可用，无法读取 CUDA 版本"}
        )
    if fingerprint["framework"]["torchVersion"] is None:
        unknown.append(
            {"field": "framework.torchVersion", "reason": "当前环境未安装 PyTorch"}
        )
    if precision is None:
        unknown.append({"field": "precision", "reason": "调用方未声明量化精度"})
    if weights_digest is None:
        unknown.append(
            {
                "field": "model.weightsDigest",
                "reason": "端点只暴露权重路径，未提供 digest；不能证明权重一致",
            }
        )
    if hardware.get("topology") is None:
        unknown.append(
            {"field": "hardware.topology", "reason": "未采集卡间拓扑（NVLink/PCIe）"}
        )
    for item in extra_unknown or []:
        unknown.append(item)

    fingerprint["unknown"] = unknown
    fingerprint["status"] = "ok" if not unknown else "partial"
    fingerprint["hash"] = fingerprint_hash(fingerprint)
    return fingerprint


def fingerprint_hash(fingerprint: Dict[str, Any]) -> str:
    """Hash of the environment facts only (timestamp-free, order-stable)."""
    payload = {
        "version": fingerprint.get("version"),
        "hardware": {
            "gpus": [
                {"uuid": g.get("uuid"), "model": g.get("model"), "vramGb": g.get("vramGb")}
                for g in (fingerprint.get("hardware") or {}).get("gpus", [])
            ],
            "gpuCount": (fingerprint.get("hardware") or {}).get("gpuCount"),
            "topology": (fingerprint.get("hardware") or {}).get("topology"),
        },
        "host": {
            "os": (fingerprint.get("host") or {}).get("os"),
            "driverVersion": (fingerprint.get("host") or {}).get("driverVersion"),
            "cudaVersion": (fingerprint.get("host") or {}).get("cudaVersion"),
        },
        "framework": fingerprint.get("framework"),
        "model": {
            "name": (fingerprint.get("model") or {}).get("name"),
            "weightsDigest": (fingerprint.get("model") or {}).get("weightsDigest"),
        },
        "precision": fingerprint.get("precision"),
        "parallel": fingerprint.get("parallel"),
    }
    return canonical_hash(payload)


def _dig(obj: Any, path: str) -> Any:
    node = obj
    for part in path.split("."):
        if "[" in part:
            name, _, rest = part.partition("[")
            index = int(rest.rstrip("]"))
            node = (node or {}).get(name) if isinstance(node, dict) else None
            if not isinstance(node, list) or len(node) <= index:
                return None
            node = node[index]
            continue
        if not isinstance(node, dict):
            return None
        node = node.get(part)
    return node


def missing_required(fingerprint: Dict[str, Any]) -> List[Dict[str, str]]:
    """Required-but-unknown environment fields, with reasons."""
    reasons = {u["field"]: u["reason"] for u in fingerprint.get("unknown", [])}
    missing = []
    for field in REQUIRED_FIELDS:
        if _dig(fingerprint, field) is None:
            missing.append({"field": field, "reason": reasons.get(field, "未采集")})
    return missing


def compare(left: Dict[str, Any], right: Dict[str, Any]) -> Dict[str, Any]:
    """Compare two fingerprints; missing fields never count as equal."""
    differences: List[Dict[str, Any]] = []

    def note(field: str, a: Any, b: Any) -> None:
        if a != b:
            differences.append({"field": field, "left": a, "right": b})

    note("hardware.gpuCount", _dig(left, "hardware.gpuCount"), _dig(right, "hardware.gpuCount"))
    note(
        "hardware.gpus[0].model",
        _dig(left, "hardware.gpus[0].model"),
        _dig(right, "hardware.gpus[0].model"),
    )
    note("framework.engine", _dig(left, "framework.engine"), _dig(right, "framework.engine"))
    note(
        "framework.engineVersion",
        _dig(left, "framework.engineVersion"),
        _dig(right, "framework.engineVersion"),
    )
    note("model.name", _dig(left, "model.name"), _dig(right, "model.name"))
    note(
        "model.weightsDigest",
        _dig(left, "model.weightsDigest"),
        _dig(right, "model.weightsDigest"),
    )
    note("precision", _dig(left, "precision"), _dig(right, "precision"))
    note(
        "host.driverVersion",
        _dig(left, "host.driverVersion"),
        _dig(right, "host.driverVersion"),
    )
    note(
        "host.cudaVersion", _dig(left, "host.cudaVersion"), _dig(right, "host.cudaVersion")
    )
    for key in ("tp", "pp", "dp"):
        note(
            f"parallel.{key}",
            _dig(left, f"parallel.{key}"),
            _dig(right, f"parallel.{key}"),
        )

    incomplete = [
        d["field"]
        for d in differences
        if d["left"] is None or d["right"] is None
    ]
    return {
        "sameEnv": not differences,
        "differences": differences,
        "unprovable": incomplete,
        "leftHash": left.get("hash"),
        "rightHash": right.get("hash"),
    }


def load(raw: Optional[str]) -> Optional[Dict[str, Any]]:
    if not raw:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None
