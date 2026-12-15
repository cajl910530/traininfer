"""Real runtime snapshot for the unified scheduling decision center.

The snapshot is assembled **only** from measured local runtime stores.  A field
that cannot be measured stays ``None`` / absent and is listed in
``missing_fields`` — it is never zero-filled or guessed:

* ``queue.db``            -> pending jobs + currently running/started work types
* ``handoff_executor.db`` -> in-flight handoff operations and pool_state rows
* ``device_sampler.db``   -> fresh per-device samples (availability + owner hint)
* ``profiling.db``        -> fresh ``gpu_usage`` samples (utilization)

Freshness is checked against ``now``; stale samples are rejected and reported.
"""

from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

DEFAULT_MAX_SAMPLE_AGE_SECONDS = 300.0
# A sample slightly in the future is tolerated (clock skew), a far-future
# sample is treated as invalid.
FUTURE_TOLERANCE_SECONDS = 60.0

TERMINAL_HANDOFF_PHASES = (
    "SUCCEEDED",
    "FAILED",
    "ROLLED_BACK",
    "CANCELLED",
    "BLOCKED",
)

WORKLOAD_TYPE_ALIASES = {
    "inference": "inference",
    "text": "inference",
    "llm": "inference",
    "video": "video",
    "video_generation": "video",
    "training": "training",
    "train": "training",
    "grpo": "training",
}


def _parse_ts(value: Any) -> Optional[datetime]:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _sample_age_seconds(value: Any, now: datetime) -> Optional[float]:
    parsed = _parse_ts(value)
    if parsed is None:
        return None
    return (now - parsed).total_seconds()


def _is_fresh(value: Any, now: datetime, max_age: float) -> bool:
    age = _sample_age_seconds(value, now)
    return age is not None and -FUTURE_TOLERANCE_SECONDS <= age <= max_age


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def normalise_workload_type(value: Any) -> Optional[str]:
    if value is None:
        return None
    key = str(value).strip().lower()
    return WORKLOAD_TYPE_ALIASES.get(key)


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    return row is not None


def _read_running_jobs(queue_db: Path, pool_id: str) -> List[Dict[str, Any]]:
    if not queue_db.exists():
        return []
    try:
        with sqlite3.connect(str(queue_db)) as conn:
            conn.row_factory = sqlite3.Row
            if not _table_exists(conn, "work_queue"):
                return []
            rows = conn.execute(
                "SELECT work_id, work_type, priority, status, submitted_at, started_at "
                "FROM work_queue WHERE pool_id = ? AND status IN ('running','started') "
                "ORDER BY started_at DESC",
                (pool_id,),
            ).fetchall()
        return [dict(row) for row in rows]
    except sqlite3.Error:
        return []


def _read_pending_jobs(queue_db: Path, pool_id: str) -> List[Dict[str, Any]]:
    if not queue_db.exists():
        return []
    try:
        import decision_center

        rows = decision_center.load_pending_jobs(queue_db, pool_id)
    except Exception:  # noqa: BLE001 - missing evidence is reported upstream
        return []
    # ``load_pending_jobs`` includes running rows because they are not finished;
    # the snapshot separates them so a running job is never double-counted as a
    # job waiting to be dispatched.
    return [
        row
        for row in rows
        if str(row.get("status") or "").strip().lower()
        not in ("running", "started")
    ]


def _read_handoff_state(handoff_db: Path, pool_id: str, now: datetime) -> Dict[str, Any]:
    out: Dict[str, Any] = {
        "pool_state": None,
        "active_operation": None,
        "missing": [],
    }
    if not handoff_db.exists():
        out["missing"].append("handoff_executor.db")
        return out
    try:
        with sqlite3.connect(str(handoff_db)) as conn:
            conn.row_factory = sqlite3.Row
            if _table_exists(conn, "pool_states"):
                row = conn.execute(
                    "SELECT * FROM pool_states WHERE pool_id = ?", (pool_id,)
                ).fetchone()
                if row is not None:
                    out["pool_state"] = dict(row)
            if _table_exists(conn, "handoff_operations"):
                if out["pool_state"] and out["pool_state"].get("current_operation_id"):
                    row = conn.execute(
                        "SELECT operation_id, pool_id, phase, target, started_at, "
                        "updated_at FROM handoff_operations WHERE operation_id = ?",
                        (out["pool_state"]["current_operation_id"],),
                    ).fetchone()
                else:
                    row = conn.execute(
                        "SELECT operation_id, pool_id, phase, target, started_at, updated_at "
                        "FROM handoff_operations WHERE pool_id = ? "
                        "AND phase NOT IN (%s) ORDER BY updated_at DESC LIMIT 1"
                        % ",".join("?" for _ in TERMINAL_HANDOFF_PHASES),
                        (pool_id, *TERMINAL_HANDOFF_PHASES),
                    ).fetchone()
                if row is not None:
                    out["active_operation"] = dict(row)
    except sqlite3.Error as exc:  # noqa: BLE001
        out["missing"].append(f"handoff_executor.db:{exc}")
    return out


def _read_device_samples(
    sampler_db: Path, now: datetime, max_age: float
) -> Dict[str, Any]:
    result: Dict[str, Any] = {
        "available_devices": [],
        "observations": [],
        "observed_at": None,
        "missing": [],
    }
    if not sampler_db.exists():
        result["missing"].append("device_sampler.db")
        return result
    try:
        with sqlite3.connect(str(sampler_db)) as conn:
            conn.row_factory = sqlite3.Row
            if not _table_exists(conn, "device_samples"):
                result["missing"].append("device_samples")
                return result
            rows = conn.execute(
                "SELECT device_uuid, node_uid, sample_at, busy_pct, memory_bytes, "
                "owner, quality FROM device_samples ORDER BY sample_at DESC LIMIT 200"
            ).fetchall()
    except sqlite3.Error as exc:  # noqa: BLE001
        result["missing"].append(f"device_sampler.db:{exc}")
        return result

    latest_per_device: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        device = row["device_uuid"]
        if device in latest_per_device:
            continue
        latest_per_device[device] = dict(row)

    fresh: List[Dict[str, Any]] = []
    stale_devices: List[str] = []
    for device, sample in latest_per_device.items():
        if _is_fresh(sample.get("sample_at"), now, max_age):
            fresh.append(sample)
        else:
            stale_devices.append(device)

    fresh.sort(key=lambda s: s["device_uuid"])
    result["observations"] = [
        {
            "deviceUuid": s["device_uuid"],
            "nodeUid": s["node_uid"],
            "sampleAt": s["sample_at"],
            "busyPct": s["busy_pct"],
            "memoryBytes": s["memory_bytes"],
            "owner": s.get("owner"),
            "quality": s.get("quality"),
        }
        for s in fresh
    ]
    result["available_devices"] = [s["device_uuid"] for s in fresh]
    if fresh:
        result["observed_at"] = max(s["sample_at"] for s in fresh)
    if stale_devices:
        result["missing"].append("available_devices(fresh)")
    if not fresh:
        result["missing"].append("available_devices")
    return result


def _read_gpu_usage(
    profiling_db: Path, now: datetime, max_age: float
) -> Dict[str, Any]:
    result: Dict[str, Any] = {"latest": None, "missing": []}
    if not profiling_db.exists():
        result["missing"].append("profiling.db")
        return result
    try:
        with sqlite3.connect(str(profiling_db)) as conn:
            conn.row_factory = sqlite3.Row
            if not _table_exists(conn, "gpu_usage"):
                result["missing"].append("gpu_usage")
                return result
            latest = conn.execute(
                "SELECT timestamp, gpu_id, gpu_model, utilization, memory_used_gb, "
                "memory_total_gb, source FROM gpu_usage ORDER BY timestamp DESC LIMIT 1"
            ).fetchone()
            if latest is None:
                result["missing"].append("gpu_usage")
                return result
            latest = dict(latest)
            if not _is_fresh(latest.get("timestamp"), now, max_age):
                result["missing"].append("gpu_usage(fresh)")
                return result
            rows = conn.execute(
                "SELECT gpu_id, utilization FROM gpu_usage WHERE timestamp = ?",
                (latest["timestamp"],),
            ).fetchall()
    except sqlite3.Error as exc:  # noqa: BLE001
        result["missing"].append(f"profiling.db:{exc}")
        return result

    values = []
    gpu_ids = set()
    for row in rows:
        gpu_ids.add(row["gpu_id"])
        value = row["utilization"]
        if value is None:
            continue
        value = float(value)
        if value > 1.0:
            value = value / 100.0
        values.append(value)
    result["latest"] = {
        "sampledAt": latest["timestamp"],
        "utilization": round(sum(values) / len(values), 4) if values else None,
        "source": latest.get("source"),
        "gpuIds": sorted(gpu_ids),
    }
    return result


def _resolve_current_workload_from_queue(
    running_jobs: List[Dict[str, Any]],
) -> Dict[str, Any]:
    """Map currently running queue jobs to workload *types* (measured)."""
    types: List[str] = []
    for job in running_jobs:
        canonical = normalise_workload_type(job.get("work_type"))
        if canonical and canonical not in types:
            types.append(canonical)
    return {"types": types, "jobIds": [j.get("work_id") for j in running_jobs if j.get("work_id")]}


def build_runtime_snapshot(
    pool_id: str = "default",
    data_dir: Optional[Any] = None,
    now: Optional[datetime] = None,
    max_sample_age_seconds: float = DEFAULT_MAX_SAMPLE_AGE_SECONDS,
) -> Dict[str, Any]:
    """Assemble the measured runtime snapshot for ``pool_id``.

    The return value is a plain dict accepted by ``decision_center.evaluate`` as
    ``snapshot`` (it also carries provenance keys that ``evaluate`` ignores).
    """
    data_path = Path(data_dir or os.environ.get("TRAININFER_DATA_DIR", "data"))
    if now is None:
        now = datetime.now(timezone.utc)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)
    max_age = float(max_sample_age_seconds)
    pool_id = str(pool_id or "default")

    missing: List[str] = []
    sources: Dict[str, Any] = {}

    queue_db = data_path / "queue.db"
    pending_jobs = _read_pending_jobs(queue_db, pool_id)
    running_jobs = _read_running_jobs(queue_db, pool_id)
    running_types = _resolve_current_workload_from_queue(running_jobs)
    sources["queue"] = {
        "path": str(queue_db),
        "exists": queue_db.exists(),
        "pendingJobs": len(pending_jobs),
        "runningJobs": len(running_jobs),
    }
    if not queue_db.exists():
        missing.append("queue.db")

    handoff = _read_handoff_state(data_path / "handoff_executor.db", pool_id, now)
    missing.extend(handoff["missing"])
    pool_state = handoff.get("pool_state")
    active_op = handoff.get("active_operation")

    devices = _read_device_samples(
        data_path / "device_sampler.db", now, max_age
    )
    missing.extend(devices["missing"])
    if not devices["available_devices"] and "available_devices" not in missing:
        missing.append("available_devices")
    gpu_usage = _read_gpu_usage(data_path / "profiling.db", now, max_age)
    missing.extend(gpu_usage["missing"])

    # --- current workload: measured state only ---------------------------
    current_workload = None
    current_source = None
    desired_workload = None
    if pool_state:
        # pool_states.observed_state is written from the real state machine;
        # it is only trusted when it names a known workload type.
        observed = normalise_workload_type(pool_state.get("observed_state"))
        desired = normalise_workload_type(pool_state.get("desired_state"))
        if observed:
            current_workload = observed
            current_source = "handoff_executor.pool_states.observed_state"
        if desired:
            desired_workload = desired
    if current_workload is None and len(running_types["types"]) == 1:
        current_workload = running_types["types"][0]
        current_source = "queue.running"
    elif current_workload is None and len(running_types["types"]) > 1:
        missing.append("current_workload(ambiguous:多个运行中业务类型)")
    if current_workload is None and not any(
        field.startswith("current_workload") for field in missing
    ):
        missing.append("current_workload(queue.running)")

    # owner hint from fresh device samples: only usable when unanimous
    owners = {
        str(obs["owner"]).strip().lower()
        for obs in devices["observations"]
        if obs.get("owner")
    }
    observed_owner = None
    if len(owners) == 1:
        observed_owner = next(iter(owners))
    elif len(owners) > 1:
        missing.append("observed_owner(ambiguous)")

    snapshot: Dict[str, Any] = {
        "pool_id": pool_id,
        "snapshot_id": f"snap-{pool_id}-{_iso(now)}",
        "captured_at": _iso(now),
        "current_workload": current_workload,
        "current_workload_source": current_source,
        "desired_workload": desired_workload,
        "handoff_operation_id": active_op.get("operation_id") if active_op else None,
        "handoff_phase": active_op.get("phase") if active_op else None,
        "handoff_target": active_op.get("target") if active_op else None,
        "pending_jobs": pending_jobs,
        "running_jobs": running_jobs,
        "running_work_types": running_types["types"],
        "available_devices": devices["available_devices"],
        "gpu_count": len(devices["available_devices"])
        if devices["available_devices"]
        else None,
        "device_observations": devices["observations"],
        "observed_at": devices["observed_at"],
        "observed_owner": observed_owner,
        "gpu_usage": gpu_usage["latest"],
        "missing_fields": sorted(set(missing)),
        "sources": sources,
    }
    return snapshot


def apply_workload_mapping(
    snapshot: Dict[str, Any], workloads: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """Translate measured workload *types* into objective workload *names*.

    ``snapshot["current_workload"]`` may hold a measured type (``inference`` /
    ``video`` / ``training``).  When the objectives declare workload names
    (``qwen-online`` …), match by ``type``; ambiguous types are left unresolved
    and reported as missing instead of guessing.
    """
    out = dict(snapshot)
    current = out.get("current_workload")
    if current is None:
        return out
    names = {str(w.get("name")) for w in workloads if isinstance(w, dict) and w.get("name")}
    if current in names:
        return out
    canonical = normalise_workload_type(current)
    matches = [
        str(w["name"])
        for w in workloads
        if isinstance(w, dict)
        and w.get("name")
        and normalise_workload_type(w.get("type") or w.get("name")) == canonical
    ]
    if len(matches) == 1:
        out["current_workload"] = matches[0]
        out["current_workload_type"] = canonical
        out["current_workload_source"] = (
            f"{out.get('current_workload_source') or 'measured'}->type:{canonical}"
        )
    else:
        out["current_workload"] = None
        missing = set(out.get("missing_fields") or [])
        missing.add(
            f"current_workload(type:{canonical},matches:{len(matches)})"
            if canonical
            else f"current_workload(unknown:{current})"
        )
        out["missing_fields"] = sorted(missing)
    return out
