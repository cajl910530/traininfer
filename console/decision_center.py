"""Unified scheduling decision contract (M2).

One side-effect-free policy implementation shared by production, shadow,
historical replay and user-objective simulation:

    decision = evaluate(snapshot, workloads, objectives, history, now)

The evaluator never touches Kubernetes, SQLite or the network.  Callers
(``server.py`` / executors) build a snapshot and history from measured sources,
persist the returned record for audit, and only an executor may act on a
decision that ``validate_for_execution`` accepts in production mode.

Missing evidence is never replaced by a constant: a required component that is
``None`` forces ``action="defer"`` with an explicit reason.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import deadline_admission
import handoff_timing
import run_time_predictor

SHANGHAI = ZoneInfo("Asia/Shanghai")
SCHEMA_VERSION = "2026-12-01"
MODES = ("production", "shadow", "replay", "simulation")
ACTIONS = ("execute_job", "hold", "switch", "defer", "idle")
DEFAULT_SAFETY_MARGIN_SECONDS = 300.0

SAMPLE_OBJECTIVES = {
    "optimization": "minimize_cost",
    "workloads": [
        {
            "name": "qwen-online",
            "type": "inference",
            "priority": "critical",
            "availability": {"start": "08:00", "end": "23:00"},
            "sla": {"ttft_p99_ms": 1000, "success_rate": 0.999},
        },
        {
            "name": "wan-video",
            "type": "video",
            "priority": "normal",
            "deadline": "07:30",
            "target_jobs": 100,
        },
        {
            "name": "grpo-training",
            "type": "training",
            "priority": "low",
            "preemptible": True,
        },
    ],
}

SAMPLE_OBJECTIVES_YAML = """objectives:
  optimization: minimize_cost

workloads:
  - name: qwen-online
    type: inference
    priority: critical
    availability:
      start: "08:00"
      end: "23:00"
    sla:
      ttft_p99_ms: 1000
      success_rate: 0.999

  - name: wan-video
    type: video
    priority: normal
    deadline: "07:30"
    target_jobs: 100

  - name: grpo-training
    type: training
    priority: low
    preemptible: true
"""


class DecisionError(ValueError):
    """Invalid input to the unified decision contract."""


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------

def _iso(dt: Optional[datetime]) -> Optional[str]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_dt(value: Any) -> Optional[datetime]:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError as exc:
            raise DecisionError(f"时间格式非法: {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def _clock_on_day(day, hhmm: str, tz) -> datetime:
    hour, minute = str(hhmm).split(":")
    return datetime(day.year, day.month, day.day, int(hour), int(minute), tzinfo=tz)


def _next_clock(now_local: datetime, hhmm: str) -> datetime:
    """Next occurrence of local wall-clock time (today, or tomorrow if past)."""
    today = now_local.date()
    candidate = _clock_on_day(today, hhmm, now_local.tzinfo)
    if candidate <= now_local:
        candidate = _clock_on_day(today + timedelta(days=1), hhmm, now_local.tzinfo)
    return candidate


def _window_contains(now_local: datetime, start: str, end: str) -> bool:
    """Whether local time falls in an availability window (handles wrap-around)."""
    moments = now_local.hour * 60 + now_local.minute
    s = int(str(start).split(":")[0]) * 60 + int(str(start).split(":")[1])
    e = int(str(end).split(":")[0]) * 60 + int(str(end).split(":")[1])
    if s == e:
        return True
    if s < e:
        return s <= moments < e
    return moments >= s or moments < e


def _percentile(values: List[float], q: float) -> Optional[float]:
    data = sorted(float(v) for v in values if v is not None)
    if not data:
        return None
    if len(data) == 1:
        return data[0]
    pos = q * (len(data) - 1)
    lower = int(pos)
    upper = min(lower + 1, len(data) - 1)
    weight = pos - lower
    return round(data[lower] * (1 - weight) + data[upper] * weight, 2)


def _confidence(samples: Optional[int]) -> float:
    if not samples or samples <= 0:
        return 0.0
    return round(min(1.0, samples / (samples + 5.0)), 3)


def _stage_values(events: List[Dict[str, Any]], stages: Tuple[str, ...], q: float = 0.99) -> Optional[Dict[str, Any]]:
    """P-quantile of per-operation stage totals (only operations with all stages)."""
    per_op: Dict[str, Dict[str, float]] = {}
    for event in events or []:
        phase = event.get("phase")
        if phase not in stages or event.get("durationMs") is None:
            continue
        op = event.get("operationId") or "unknown"
        per_op.setdefault(op, {})[phase] = float(event["durationMs"]) / 1000.0
    totals = [
        sum(seen[s] for s in stages)
        for seen in per_op.values()
        if all(s in seen for s in stages)
    ]
    if not totals:
        return None
    return {"seconds": _percentile(totals, q), "samples": len(totals)}


def build_history(
    pending_jobs: List[Dict[str, Any]],
    queue_db: Optional[Path] = None,
    handoff_db: Optional[Path] = None,
) -> Dict[str, Any]:
    """Collect evidence for the decision from measured sources only.

    * job duration predictions come from ``run_time_predictor.predict``
      (which refuses to estimate when there is no history);
    * handoff stage costs come from completed handoff events.
    """
    predictions: Dict[str, Any] = {}
    for job in pending_jobs:
        job_id = str(job.get("work_id") or job.get("job_id") or "")
        if not job_id:
            continue
        work_type = job.get("work_type") or job.get("workflowType") or "video"
        payload = job.get("payload")
        if isinstance(payload, str):
            payload = run_time_predictor._parse_payload(payload)
        try:
            predictions[job_id] = run_time_predictor.predict(
                work_type, payload or {}, queue_db
            )
        except Exception as exc:  # noqa: BLE001 - surface as missing evidence
            predictions[job_id] = {"status": "error", "message": str(exc), "p95Seconds": None}

    history: Dict[str, Any] = {
        "job_predictions": predictions,
        "release": None,
        "startup": None,
        "recovery": None,
        "sources": {"jobPredictions": bool(predictions)},
    }
    if handoff_db:
        events = deadline_admission.load_handoff_events(handoff_db)
        release = _stage_values(events, ("QUIESCE", "DRAIN", "RELEASE"))
        startup_pct = handoff_timing.stage_percentiles(handoff_db, q=0.99, min_samples=1)
        start_stage = startup_pct.get("stages", {}).get("START", {})
        startup = (
            {"seconds": start_stage.get("p99Seconds"), "samples": start_stage.get("samples", 0)}
            if start_stage.get("p99Seconds") is not None
            else None
        )
        tail = _stage_values(events, ("VERIFY", "OPEN"))
        history["release"] = release
        history["startup"] = startup
        history["recovery"] = tail
        history["sources"]["handoffEvents"] = bool(events)
    return history


def load_pending_jobs(queue_db: Optional[Path], pool_id: str = "default") -> List[Dict[str, Any]]:
    """Read queued/accepted/running jobs from the real work queue (if any)."""
    if not queue_db or not Path(queue_db).exists():
        return []
    try:
        with sqlite3.connect(str(queue_db)) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT work_id, work_type, payload, priority, submitted_at, status "
                "FROM work_queue WHERE pool_id = ? AND status IN ('queued','accepted','running') "
                "ORDER BY priority ASC, submitted_at ASC",
                (pool_id,),
            ).fetchall()
        return [dict(row) for row in rows]
    except sqlite3.Error:
        return []


# ---------------------------------------------------------------------------
# Evaluation (pure)
# ---------------------------------------------------------------------------

def _normalise_workloads(workloads: Any) -> List[Dict[str, Any]]:
    if not isinstance(workloads, list) or not workloads:
        raise DecisionError("workloads 必须是非空列表")
    out = []
    for item in workloads:
        if not isinstance(item, dict) or not item.get("name"):
            raise DecisionError("每个 workload 必须包含 name")
        out.append(item)
    return out


def _normalise_snapshot(snapshot: Any) -> Dict[str, Any]:
    if not isinstance(snapshot, dict):
        raise DecisionError("snapshot 必须是对象")
    pending = snapshot.get("pending_jobs") or []
    if not isinstance(pending, list):
        raise DecisionError("snapshot.pending_jobs 必须是列表")
    return snapshot


def _priority_rank(value: Any) -> int:
    ranks = {"critical": 0, "high": 1, "normal": 2, "medium": 2, "low": 3}
    if isinstance(value, (int, float)):
        return int(value)
    return ranks.get(str(value or "normal").lower(), 2)


def _deadline_for(now: datetime, workloads: List[Dict[str, Any]], current_name: Optional[str]):
    """Earliest upcoming service start or business deadline, with its owner."""
    now_local = now.astimezone(SHANGHAI)
    candidates = []
    for wl in workloads:
        avail = wl.get("availability") or {}
        if avail.get("start"):
            owner_wl = wl["name"]
            if owner_wl != current_name:
                dt = _next_clock(now_local, avail["start"])
                candidates.append({
                    "at": dt, "workload": owner_wl,
                    "kind": "availability_start",
                    "label": f"{owner_wl} 服务开始({avail['start']})",
                })
        if avail.get("end") and wl["name"] == current_name:
            dt = _next_clock(now_local, avail["end"])
            candidates.append({
                "at": dt, "workload": wl["name"],
                "kind": "availability_end",
                "label": f"{wl['name']} 服务结束({avail['end']})",
            })
        if wl.get("deadline"):
            dt = _next_clock(now_local, wl["deadline"])
            candidates.append({
                "at": dt, "workload": wl["name"],
                "kind": "business_deadline",
                "label": f"{wl['name']} 截止({wl['deadline']})",
            })
    if not candidates:
        return None
    candidates.sort(key=lambda c: c["at"])
    chosen = candidates[0]
    chosen["remaining_seconds"] = round((chosen["at"] - now).total_seconds(), 2)
    return chosen


def _infer_current_workload(now_local: datetime, workloads: List[Dict[str, Any]]) -> Optional[str]:
    active = []
    for wl in workloads:
        avail = wl.get("availability") or {}
        if avail.get("start") and avail.get("end") and _window_contains(now_local, avail["start"], avail["end"]):
            active.append(wl)
    if not active:
        return None
    active.sort(key=lambda w: _priority_rank(w.get("priority")))
    return active[0]["name"]


def _safe_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def evaluate(
    snapshot: Dict[str, Any],
    workloads: List[Dict[str, Any]],
    objectives: Optional[Dict[str, Any]] = None,
    history: Optional[Dict[str, Any]] = None,
    now: Optional[datetime] = None,
    *,
    mode: str = "shadow",
    policy_id: str = "smart-tide",
    policy_version: str = "v1",
    policy: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Produce the unified scheduling decision. Pure and deterministic.

    ``now`` defaults to the current UTC time. All durations are seconds.
    """
    if mode not in MODES:
        raise DecisionError(f"mode 必须是 {MODES} 之一")
    snapshot = _normalise_snapshot(snapshot)
    workloads = _normalise_workloads(workloads)
    objectives = objectives if isinstance(objectives, dict) else {}
    history = history if isinstance(history, dict) else {}
    policy = policy if isinstance(policy, dict) else {}

    now_dt = _parse_dt(now) or datetime.now(timezone.utc)
    strategy = str(policy.get("strategy") or "").strip()
    if strategy in LEGACY_STRATEGIES:
        return _evaluate_legacy(
            snapshot,
            workloads,
            objectives,
            history,
            now_dt,
            mode=mode,
            policy_id=policy_id,
            policy_version=policy_version,
            policy=policy,
            strategy=strategy,
        )
    now_local = now_dt.astimezone(SHANGHAI)
    pool_id = str(snapshot.get("pool_id") or "default")
    snapshot_id = str(snapshot.get("snapshot_id") or f"snap-{pool_id}-{_iso(now_dt)}")
    margin = _safe_float(policy.get("safety_margin_seconds", DEFAULT_SAFETY_MARGIN_SECONDS))
    if margin is None or margin < 0:
        raise DecisionError("policy.safety_margin_seconds 必须是非负数")
    fallback_policy = str(policy.get("fallback_policy") or "fixed_window")
    billing_rate = _safe_float(policy.get("billing_rate_per_gpu_hour"))

    # --- current state -----------------------------------------------------
    declared_current = snapshot.get("current_workload")
    current_inferred = not declared_current and _infer_current_workload(now_local, workloads) is not None
    current_name = declared_current if declared_current else _infer_current_workload(now_local, workloads)
    current_wl = next((w for w in workloads if w["name"] == current_name), None)

    pending = sorted(
        [j for j in (snapshot.get("pending_jobs") or []) if isinstance(j, dict)],
        key=lambda j: (
            _priority_rank(j.get("priority")),
            str(j.get("submitted_at") or j.get("submittedAt") or ""),
        ),
    )
    target_job = pending[0] if pending else None
    target_workload_name = None
    if target_job:
        target_workload_name = (
            target_job.get("workload") or target_job.get("workload_name")
            or target_job.get("work_type") or target_job.get("name")
        )
        if target_workload_name not in {w["name"] for w in workloads}:
            # allow work_type fallback, e.g. work_type=video -> workload.name=wan-video
            target_workload_name = None

    # --- deadline / window --------------------------------------------------
    deadline_override = _parse_dt(snapshot.get("business_deadline"))
    deadline_info = None
    if deadline_override is not None:
        deadline_info = {
            "at": deadline_override, "workload": None, "kind": "declared",
            "label": "调用方指定截止时间",
        }
    if deadline_info is None:
        deadline_info = _deadline_for(now_dt, workloads, current_name)
    if deadline_info is not None:
        deadline_info["remaining_seconds"] = round((deadline_info["at"] - now_dt).total_seconds(), 2)

    # --- predictions from history ------------------------------------------
    preds = history.get("job_predictions") if isinstance(history.get("job_predictions"), dict) else {}
    target_job_id = str(target_job.get("work_id") or target_job.get("job_id") or "") if target_job else ""
    pred = preds.get(target_job_id) if target_job_id else None
    duration = None
    duration_prediction = None
    if isinstance(pred, dict):
        duration_prediction = pred
        if pred.get("status") == "ok":
            duration = _safe_float(pred.get("p95Seconds"))
    release = _safe_float((history.get("release") or {}).get("seconds"))
    recovery = _safe_float((history.get("recovery") or {}).get("seconds"))
    startup = _safe_float((history.get("startup") or {}).get("seconds"))

    # Confidence is the weakest link among the evidence pieces actually used.
    confidences = []
    if target_job is not None:
        confidences.append(_safe_float((pred or {}).get("confidence")) or _confidence((pred or {}).get("sampleCount")))
    for key in ("release", "startup", "recovery"):
        item = history.get(key) or {}
        if item:
            confidences.append(_confidence(item.get("samples")))
    confidence = round(min(confidences), 3) if confidences else 0.0

    # --- decision -----------------------------------------------------------
    reasons: List[str] = []
    if current_inferred:
        reasons.append(
            "未提供集群运行时快照的 current_workload；当前业务为按业务目标时间窗推断，执行前必须接入运行时快照"
        )
    constraints: List[Dict[str, Any]] = []
    rejected: List[Dict[str, Any]] = []
    missing: List[str] = []
    action = "hold"
    target_workload = target_workload_name
    execute_at = None
    latest_start_at = None
    components = {
        "workload_duration_p95": duration,
        "release_duration_p99": release,
        "startup_duration_p99": startup,
        "recovery_duration_p99": recovery,
    }

    if deadline_info is not None:
        reasons.append(
            f"当前 {now_local.strftime('%H:%M')}，下一约束：{deadline_info['label']}，"
            f"剩余窗口 {max(0.0, deadline_info['remaining_seconds']) / 60:.1f} 分钟"
        )
        constraints.append({
            "name": "window",
            "label": deadline_info["label"],
            "at": _iso(deadline_info["at"]),
            "remaining_seconds": deadline_info["remaining_seconds"],
        })
    else:
        reasons.append("目标中没有可用性窗口或截止时间，无法判断时间约束")

    service_blocked = False
    if target_job is not None and current_wl is not None:
        avail = current_wl.get("availability") or {}
        in_window = bool(avail.get("start") and avail.get("end") and _window_contains(now_local, avail["start"], avail["end"]))
        if in_window and str(current_wl.get("type") or "").lower() == "inference" and target_workload_name and target_workload_name != current_name:
            service_blocked = True
            action = "hold"
            target_workload = current_name
            reasons.append(
                f"当前在线推理服务 {current_name} 处于可用窗口，不能抢占资源执行 {target_workload_name}；等待服务窗口结束并完成交接"
            )
            rejected.append({
                "action": "execute_job",
                "reason": "与当前处于可用窗口的在线推理服务冲突",
            })
            constraints.append({"name": "service_window", "satisfied": False, "detail": f"{current_name} 在线服务占用中"})

    if service_blocked:
        pass
    elif target_job is None:
        action = "idle" if deadline_info is not None else "hold"
        target_workload = current_name
        reasons.append("等待队列为空，无需执行或切换")
        rejected.append({"action": "execute_job", "reason": "没有等待中的任务"})
    else:
        # Evidence required to admit another job before the deadline.
        if duration is None:
            missing.append(f"任务 {target_job_id or '(unknown)'} 缺少实测运行时长 P95")
        if deadline_info is not None:
            if release is None:
                missing.append("缺少已完成的资源释放阶段 P99")
            if recovery is None or startup is None:
                missing.append("缺少已完成的模型恢复/启动阶段 P99")

        if missing:
            action = "defer"
            target_workload = target_workload_name or current_name
            reasons.append("证据不足，拒绝乐观承诺可按时完成")
            reasons.extend(missing)
            rejected.append({"action": "execute_job", "reason": "；".join(missing)})
            constraints.append({"name": "evidence", "satisfied": False, "detail": "；".join(missing)})
        elif deadline_info is None:
            action = "defer"
            reasons.append("缺少截止时间，不能判断是否允许再执行一个任务")
            rejected.append({"action": "execute_job", "reason": "没有时间窗口约束"})
        else:
            # duration is known, release/recovery/startup known (unless no deadline)
            handoff_cost = (release or 0.0) + (startup or 0.0) + (recovery or 0.0)
            required = duration + handoff_cost + margin
            remaining = deadline_info["remaining_seconds"]
            latest_dt = deadline_info["at"] - timedelta(seconds=required)
            latest_start_at = _iso(latest_dt)
            constraints.append({
                "name": "time_budget",
                "required_seconds": round(required, 2),
                "remaining_seconds": remaining,
                "satisfied": required <= remaining,
            })
            if required <= remaining:
                action = "execute_job"
                execute_at = _iso(now_dt)
                slack = remaining - required
                reasons.append(
                    f"任务预计 P95 {duration:.0f}s + 交接 {handoff_cost:.0f}s + 安全余量 {margin:.0f}s "
                    f"= {required:.0f}s，窗口剩余 {remaining:.0f}s，可再执行 1 个任务，裕量 {slack:.0f}s"
                )
                rejected.append({
                    "action": "hold",
                    "reason": "当前窗口可容纳该任务，等待会浪费可用卡时",
                })
            else:
                overrun = required - remaining
                rejected.append({
                    "action": "execute_job",
                    "reason": f"预计超出窗口 {overrun:.0f}s（需要 {required:.0f}s，剩余 {remaining:.0f}s）",
                })
                # If we are not already on the workload that owns the deadline,
                # switch now so the service is ready in time.
                deadline_owner = deadline_info.get("workload")
                if deadline_owner and current_name and deadline_owner != current_name:
                    action = "switch"
                    target_workload = deadline_owner
                    execute_at = _iso(now_dt)
                    reasons.append(
                        f"无法再容纳 1 个完整任务（超出 {overrun:.0f}s），应提前切回 {deadline_owner}"
                    )
                else:
                    action = "hold"
                    target_workload = current_name or target_workload_name
                    reasons.append(
                        f"无法再容纳 1 个完整任务（超出 {overrun:.0f}s），保持当前状态并等待窗口"
                    )
                    rejected.append({
                        "action": "switch",
                        "reason": "当前没有正在运行的可切换业务，或已处于截止时间对应的业务",
                    })

    # --- expected effect (unknown stays null) ------------------------------
    gpu_count = snapshot.get("gpu_count")
    devices = snapshot.get("available_devices")
    if gpu_count is None and isinstance(devices, list):
        gpu_count = len(devices)
    gpu_count = int(gpu_count) if isinstance(gpu_count, (int, float)) else None

    productive_gpu_hours = None
    completed_jobs = 0
    if action == "execute_job" and duration is not None and gpu_count:
        productive_gpu_hours = round(gpu_count * duration / 3600.0, 3)
        completed_jobs = 1
    elif action in ("idle",):
        productive_gpu_hours = 0.0
        completed_jobs = 0

    estimated_cost = None
    if productive_gpu_hours is not None and billing_rate is not None:
        estimated_cost = round(productive_gpu_hours * billing_rate, 2)

    sla_risk = None
    if deadline_info is not None:
        if action == "execute_job" and isinstance(latest_start_at, str):
            slack = deadline_info["remaining_seconds"] - (
                (duration or 0.0) + (release or 0.0) + (startup or 0.0) + (recovery or 0.0) + margin
            )
            ratio = slack / max(deadline_info["remaining_seconds"], 1.0)
            sla_risk = "low" if ratio > 0.2 else "medium"
        elif action in ("switch", "hold") and not missing:
            sla_risk = "medium" if deadline_info["remaining_seconds"] > 0 else "high"
        elif action == "defer":
            sla_risk = "unknown"
        elif action == "idle":
            sla_risk = "none"
    else:
        sla_risk = "unknown"

    # --- evidence refs -------------------------------------------------------
    evidence_refs: List[Dict[str, Any]] = []
    if isinstance(pred, dict) and pred.get("status") == "ok":
        evidence_refs.append({
            "type": "runtime_prediction",
            "source": "measured",
            "ref": f"run_time_predictor.p95:{target_job_id}",
            "samples": pred.get("sampleCount"),
            "bucket_level": pred.get("bucketLevel"),
        })
    elif target_job is not None:
        evidence_refs.append({
            "type": "runtime_prediction",
            "source": "unknown",
            "ref": f"run_time_predictor:{target_job_id}",
            "detail": (pred or {}).get("message") or "无可用预测",
        })
    for key, label in (("release", "release"), ("startup", "startup"), ("recovery", "recovery")):
        item = history.get(key)
        if isinstance(item, dict) and item.get("seconds") is not None:
            evidence_refs.append({
                "type": "handoff_stage",
                "source": "measured",
                "ref": f"handoff_events.{label}.p99",
                "samples": item.get("samples"),
            })
        else:
            evidence_refs.append({
                "type": "handoff_stage",
                "source": "unknown",
                "ref": f"handoff_events.{label}.p99",
                "detail": "没有已完成的交接阶段耗时",
            })
    if deadline_info is not None:
        evidence_refs.append({
            "type": "objective_window",
            "source": "declared",
            "ref": f"objectives.{deadline_info['kind']}",
            "detail": deadline_info["label"],
        })

    input_summary = {
        "snapshot_id": snapshot_id,
        "workload_ids": [w["name"] for w in workloads],
        "available_devices": devices if isinstance(devices, list) else [],
        "current_workload": current_name,
        "current_workload_inferred": current_inferred,
        "pending_jobs": len(pending),
        "service_sla": (current_wl or {}).get("sla") or (
            next((w.get("sla") for w in workloads if w.get("sla")), None)
        ),
        "business_deadline": _iso(deadline_info["at"]) if deadline_info else None,
    }
    prediction = {
        "workload_duration_p95": duration,
        "release_duration_p99": release,
        "startup_duration_p99": startup,
        "recovery_duration_p99": recovery,
        "confidence": confidence,
    }
    decision_block = {
        "action": action,
        "source_workload": current_name,
        "target_workload": target_workload,
        "execute_at": execute_at,
        "latest_start_at": latest_start_at,
        "safety_margin": margin,
        "fallback_policy": fallback_policy,
    }
    expected_effect = {
        "productive_gpu_hours": productive_gpu_hours,
        "qualified_requests": None,
        "completed_jobs": completed_jobs,
        "estimated_cost": estimated_cost,
        "sla_risk": sla_risk,
    }
    if mode == "production":
        exec_status = "pending_authorization"
    elif mode == "shadow":
        exec_status = "shadow_recorded"
    elif mode == "replay":
        exec_status = "simulated_replay"
    else:
        exec_status = "simulated"

    result: Dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "decision_id": "",
        "policy_id": policy_id,
        "policy_version": policy_version,
        "pool_id": pool_id,
        "mode": mode,
        "timestamp": _iso(now_dt),
        "input": input_summary,
        "prediction": prediction,
        "decision": decision_block,
        "explanation": {
            "reasons": reasons,
            "constraints": constraints,
            "rejected_alternatives": rejected,
            "evidence_refs": evidence_refs,
        },
        "expected_effect": expected_effect,
        "execution": {
            "operation_id": snapshot.get("operation_id"),
            "status": exec_status,
            "actual_result": None,
        },
        "validation": {
            "side_effect_free": True,
            "executable": mode == "production" and action in ("execute_job", "switch"),
            "requires_active_executor": True,
            "missing_evidence": missing,
        },
        "objective": objectives.get("optimization"),
    }
    fingerprint = json.dumps(result, sort_keys=True, ensure_ascii=False)
    result["decision_id"] = "dec-" + hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()[:20]
    return result


# ---------------------------------------------------------------------------
# Legacy policy strategies (single implementation, moved out of policy_evaluator)
# ---------------------------------------------------------------------------
# These strategies used to live in ``policy_evaluator.PolicyEvaluator`` as a
# second, independent decision engine.  They now run inside the unified
# evaluator so shadow / replay / policy-evaluation / simulation all share one
# decision implementation and one contract.  The legacy strategy name is passed
# as ``policy["strategy"]``; its stateful inputs (e.g. the debouncer verdict)
# are supplied by the caller in ``history`` so this evaluator stays pure.

LEGACY_STRATEGIES = (
    "fixed_window",
    "load_watermark",
    "history_prediction",
    "deadline_driven",
    "cost_aware",
)

LEGACY_LOW_LOAD_THRESHOLD = 0.30
LEGACY_HIGH_LOAD_THRESHOLD = 0.75
LEGACY_EMERGENCY_UTILIZATION = 0.90
LEGACY_MIN_BENEFIT_RATIO = 2.0
LEGACY_MAX_OBSERVATION_AGE_SECONDS = 180.0


def _legacy_candidates(
    strategy: str,
    state: Dict[str, Any],
    history: Dict[str, Any],
) -> List[Dict[str, Any]]:
    candidates: List[Dict[str, Any]] = []
    if not state:
        return candidates

    current_workload = state.get("current_workload", "unknown")
    switch_cost = state.get("switch_cost_seconds")
    evidence = list(state.get("evidence_refs") or [])

    def add(action: str, description: str, priority: int, feasible: bool = True, **extra) -> None:
        candidate = {
            "action": action,
            "description": description,
            "priority": priority,
            "feasible": feasible,
            "evidenceRefs": evidence,
        }
        candidate.update(extra)
        candidates.append(candidate)

    if strategy == "fixed_window":
        add("follow_schedule", "按固定时间窗口执行（无自适应判断）", 1)

    elif strategy == "load_watermark":
        verdict = history.get("debounce")
        if not isinstance(verdict, dict):
            add(
                "insufficient_evidence",
                "缺少防抖判定（需先由 SwitchDebouncer.observe 计算），无法做负载水位切换判断",
                0,
                feasible=False,
                missing=["debounce"],
            )
        elif verdict.get("action") == "switch_to_video":
            add("switch_to_video", str(verdict.get("message") or ""), 2, debounce=verdict)
        elif verdict.get("action") == "switch_to_text":
            add("emergency_release", str(verdict.get("message") or ""), 3, debounce=verdict)
        else:
            add("remain_current", str(verdict.get("message") or ""), 1, debounce=verdict)

    elif strategy == "history_prediction":
        pending = state.get("pending_video_seconds")
        if pending is None:
            add(
                "insufficient_evidence",
                "缺少排队视频任务的预测时长（run_time_predictor 无历史），无法做历史预测调度",
                0,
                feasible=False,
                missing=["pending_video_seconds"],
            )
        elif current_workload == "video":
            add("remain_current", f"已在视频侧，待处理 {pending:.0f}s", 1)
        elif switch_cost is None:
            add(
                "insufficient_evidence",
                "有排队视频任务，但没有实测切换成本，无法判断是否值得切",
                0,
                feasible=False,
                missing=["switch_cost_seconds"],
            )
        elif pending > switch_cost * LEGACY_MIN_BENEFIT_RATIO:
            add(
                "switch_to_video",
                f"排队视频任务预计 {pending:.0f}s，超过切换成本 {switch_cost:.0f}s 的 "
                f"{LEGACY_MIN_BENEFIT_RATIO:g} 倍",
                2,
                predicted_work_seconds=pending,
                switch_cost_seconds=switch_cost,
            )
        else:
            add(
                "remain_current",
                f"排队视频任务仅 {pending:.0f}s，不足以覆盖切换成本 {switch_cost:.0f}s",
                1,
            )

    elif strategy == "deadline_driven":
        estimate = state.get("deadline_estimate")
        if not estimate:
            add(
                "insufficient_evidence",
                "缺少截止时间估算结果（需先调用 deadline_admission.estimate_completion）",
                0,
                feasible=False,
                missing=["deadline_estimate"],
            )
        elif estimate.get("decision") == "admit":
            add(
                "remain_current",
                f"按完整公式可满足截止时间：{estimate.get('reason')}",
                1,
                deadline_estimate=estimate,
            )
        elif estimate.get("decision") == "defer":
            add(
                "switch_to_video",
                f"当前窗口内无法满足截止时间（{estimate.get('reason')}），让位给离线队列",
                2,
                deadline_estimate=estimate,
            )
        else:
            add(
                "remain_current",
                f"任务应被拒绝而不是调度：{estimate.get('reason')}",
                1,
                deadline_estimate=estimate,
            )

    elif strategy == "cost_aware":
        unit = state.get("unit_cost") or {}
        text_cost = unit.get("textPerGoodToken")
        video_cost = unit.get("videoPerSecond")
        if text_cost is None or video_cost is None:
            add(
                "insufficient_evidence",
                "缺少两类负载的实测单位成本（textPerGoodToken / videoPerSecond），无法做成本决策",
                0,
                feasible=False,
                missing=[
                    k
                    for k, v in (("textPerGoodToken", text_cost), ("videoPerSecond", video_cost))
                    if v is None
                ],
            )
        else:
            cheaper = "video" if video_cost < text_cost else "text"
            ratio = (
                (max(text_cost, video_cost) / min(text_cost, video_cost))
                if min(text_cost, video_cost) > 0
                else 1.0
            )
            if (
                cheaper == "video"
                and current_workload != "video"
                and ratio >= LEGACY_MIN_BENEFIT_RATIO
            ):
                add(
                    "switch_to_video",
                    f"视频单位成本 {video_cost:.4f} 低于文本 {text_cost:.4f}（{ratio:.2f}x）",
                    2,
                    unit_cost=unit,
                )
            else:
                add(
                    "remain_current",
                    f"成本对比不足以让位（视频 {video_cost:.4f} vs 文本 {text_cost:.4f}，{ratio:.2f}x）",
                    1,
                    unit_cost=unit,
                )

    add("no_change", "不改动当前状态（对照基准）", 0)
    return candidates


def _legacy_select_action(
    candidates: List[Dict[str, Any]],
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    if not candidates:
        return None, "NO_CANDIDATES"
    feasible = [c for c in candidates if c.get("feasible") is True]
    if not feasible:
        return None, "NO_FEASIBLE_CANDIDATES"
    best = max(feasible, key=lambda c: c.get("priority", 0))
    return best, f"Selected based on priority {best.get('priority', 0)}"


def _legacy_protection_conditions(
    state: Dict[str, Any],
    selected_action: Optional[Dict[str, Any]],
    now_dt: datetime,
) -> Tuple[List[str], List[str]]:
    met: List[str] = []
    failed: List[str] = []
    if not state or not selected_action:
        failed.append("INSUFFICIENT_STATE_FOR_PROTECTION_CHECK")
        return met, failed

    utilization = state.get("utilization")
    queue_length = state.get("queue_length")

    if utilization is None:
        failed.append("UTILIZATION_UNKNOWN")
    elif utilization < 0.95:
        met.append("UTILIZATION_WITHIN_SAFE_LIMITS")
    else:
        failed.append("UTILIZATION_CRITICALLY_HIGH")

    if queue_length is None:
        failed.append("QUEUE_LENGTH_UNKNOWN")
    elif queue_length < 100:
        met.append("QUEUE_LENGTH_ACCEPTABLE")
    else:
        failed.append("QUEUE_OVERFLOW_RISK")

    sampled_at = state.get("sampled_at")
    if sampled_at:
        try:
            parsed = datetime.fromisoformat(str(sampled_at).replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            age = (now_dt - parsed).total_seconds()
        except ValueError:
            age = None
        if age is None:
            failed.append("OBSERVATION_TIMESTAMP_UNPARSABLE")
        elif age < -60.0:
            failed.append(f"OBSERVATION_FROM_FUTURE:{age:.0f}s")
        elif age > LEGACY_MAX_OBSERVATION_AGE_SECONDS:
            failed.append(f"OBSERVATION_STALE:{age:.0f}s")
        else:
            met.append("OBSERVATION_FRESH")
    else:
        failed.append("OBSERVATION_TIMESTAMP_MISSING")

    action = selected_action.get("action", "")
    if action in ("switch_to_video", "emergency_release"):
        if state.get("switch_cost_seconds") is None:
            failed.append("SWITCH_COST_UNMEASURED")
        else:
            met.append("SWITCH_COST_MEASURED")
        if action == "emergency_release":
            met.append("EMERGENCY_BYPASS_ALLOWED")
    else:
        met.append("NO_SWITCH_REQUESTED")

    met.append("SERVICE_WINDOW_PROTECTED")
    return met, failed


def _legacy_predict_benefit(
    selected_action: Optional[Dict[str, Any]], state: Dict[str, Any]
) -> Optional[Dict[str, Any]]:
    if not selected_action or not state:
        return None
    action = selected_action.get("action", "")
    utilization = state.get("utilization")
    switch_cost = state.get("switch_cost_seconds")
    samples = state.get("switch_cost_samples") or 0
    window_seconds = float(state.get("observation_window_seconds") or 300.0)

    if action == "switch_to_video":
        if utilization is None or switch_cost in (None, 0):
            return {
                "estimatedBenefitScore": None,
                "confidence": 0.0,
                "missing": [
                    k
                    for k, v in (("utilization", utilization), ("switch_cost_seconds", switch_cost))
                    if v in (None, 0)
                ],
            }
        recoverable = max(0.0, LEGACY_LOW_LOAD_THRESHOLD - utilization) * window_seconds
        ratio = recoverable / switch_cost
        return {
            "estimatedAdditionalWork": "video_generation_capacity",
            "recoverableSeconds": round(recoverable, 1),
            "switchCostSeconds": round(switch_cost, 1),
            "benefitRatio": round(ratio, 3),
            "estimatedBenefitScore": round(min(1.0, ratio / (ratio + 1.0)), 3),
            "confidence": round(min(1.0, samples / 5.0) * 0.8, 3),
            "basis": "recoverable idle time vs measured switch cost",
        }

    if action == "emergency_release":
        if utilization is None:
            return {"estimatedBenefitScore": None, "confidence": 0.0, "missing": ["utilization"]}
        over = max(0.0, utilization - LEGACY_EMERGENCY_UTILIZATION)
        span = max(1e-6, 1.0 - LEGACY_EMERGENCY_UTILIZATION)
        return {
            "estimatedServiceRestoration": "text_service",
            "overshootPct": round(over / span * 100.0, 2),
            "estimatedBenefitScore": round(min(1.0, over / span), 3),
            "confidence": 0.9 if state.get("queue_length") is not None else 0.5,
            "basis": "load overshoot above emergency threshold",
        }

    return {
        "estimatedBenefitScore": 0.0,
        "confidence": 1.0,
        "basis": "no change",
    }


def _legacy_predict_risks(selected_action: Optional[Dict[str, Any]]) -> List[str]:
    if not selected_action:
        return ["NO_ACTION_SELECTED"]
    risks: List[str] = []
    action = selected_action.get("action", "")
    if action == "switch_to_video":
        risks.append("POTENTIAL_TEXT_SERVICE_DEGRADATION")
        risks.append("SWITCHING_OVERHEAD")
    elif action == "emergency_release":
        risks.append("INCOMPLETE_VIDEO_JOBS")
        risks.append("RESOURCE_WASTE")
    return risks


def _legacy_counterfactual(
    selected_action: Optional[Dict[str, Any]], state: Dict[str, Any]
) -> Optional[Dict[str, Any]]:
    if not state:
        return None
    return {
        "description": "No change from current state",
        "estimatedUtilization": state.get("utilization", 0.0),
        "estimatedQueueLength": state.get("queue_length", 0),
        "estimatedServiceImpact": "none",
    }


def _legacy_evidence_refs(
    state: Dict[str, Any], policy_config: Optional[Dict[str, Any]]
) -> List[str]:
    refs: List[str] = []
    if policy_config:
        refs.append(f"policy:{policy_config.get('policyId')}:{policy_config.get('policyType')}")
    if not state:
        refs.append("state:missing")
        return refs
    refs.append(f"state:sampled_at={state.get('sampled_at') or 'unspecified'}")
    if state.get("utilization") is not None:
        refs.append("state:utilization=measured")
    if state.get("switch_cost_seconds") is not None:
        refs.append(
            f"switch_cost:measured:samples={state.get('switch_cost_samples', 0)}"
        )
    if state.get("pending_video_seconds") is not None:
        refs.append("queue:pending_video_seconds=predicted")
    if state.get("deadline_estimate"):
        refs.append("deadline:estimate_completion")
    if state.get("unit_cost"):
        refs.append("cost:unit_cost=measured")
    for ref in state.get("evidence_refs") or []:
        refs.append(str(ref))
    return refs


def _legacy_ref_source(text: str) -> str:
    if text.startswith("policy:") or text.startswith("state:sampled_at"):
        return "declared"
    if (
        "measured" in text
        or text.startswith(("queue:", "deadline:", "cost:"))
        or text.startswith("switch_cost:")
    ):
        return "measured"
    return "unknown"


def _evaluate_legacy(
    snapshot: Dict[str, Any],
    workloads: List[Dict[str, Any]],
    objectives: Dict[str, Any],
    history: Dict[str, Any],
    now_dt: datetime,
    *,
    mode: str,
    policy_id: str,
    policy_version: str,
    policy: Dict[str, Any],
    strategy: str,
) -> Dict[str, Any]:
    state = snapshot
    policy_config = policy.get("policy_config") if isinstance(policy.get("policy_config"), dict) else {}
    pool_id = str(state.get("pool_id") or "default")
    snapshot_id = str(state.get("snapshot_id") or f"snap-{pool_id}-{_iso(now_dt)}")

    candidates = _legacy_candidates(strategy, state, history)
    selected, selection_reason = _legacy_select_action(candidates)
    met, failed = _legacy_protection_conditions(state, selected, now_dt)
    benefit = _legacy_predict_benefit(selected, state)
    risks = _legacy_predict_risks(selected)
    counterfactual = _legacy_counterfactual(selected, state)
    legacy_refs = _legacy_evidence_refs(
        state,
        {
            "policyId": policy_id,
            "policyType": strategy,
            **policy_config,
        },
    )

    legacy_action = selected.get("action") if selected else None
    execute_at = None
    current_workload = state.get("current_workload")
    if legacy_action in ("switch_to_video", "emergency_release"):
        action = "switch"
        target_workload = "video" if legacy_action == "switch_to_video" else "text"
        execute_at = _iso(now_dt)
    elif legacy_action in ("remain_current", "follow_schedule", "no_change"):
        action = "hold"
        target_workload = current_workload
    else:
        action = "defer"
        target_workload = None

    missing: List[str] = []
    for candidate in candidates:
        if candidate.get("action") == "insufficient_evidence":
            for item in candidate.get("missing") or []:
                if item not in missing:
                    missing.append(item)
    if selected is None and not missing:
        missing.append("policy_decision")

    if mode == "production":
        exec_status = "pending_authorization"
        executable = action in ("execute_job", "switch")
    elif mode == "shadow":
        exec_status = "shadow_recorded"
        executable = False
    elif mode == "replay":
        exec_status = "simulated_replay"
        executable = False
    else:
        exec_status = "simulated"
        executable = False

    queue_length = state.get("queue_length")
    pending_jobs = state.get("pending_jobs")
    if isinstance(queue_length, (int, float)) and not isinstance(queue_length, bool):
        pending_jobs_value: Optional[int] = int(queue_length)
    elif isinstance(pending_jobs, list):
        pending_jobs_value = len(pending_jobs)
    else:
        pending_jobs_value = None
    available_devices = state.get("available_devices")
    if not isinstance(available_devices, list):
        available_devices = []

    reasons = [str(selected.get("description") or selection_reason or "无可用策略理由")]
    rejected = [
        {"action": c.get("action"), "reason": c.get("description")}
        for c in candidates
        if c is not selected
    ]
    if not rejected:
        rejected.append({"action": "any", "reason": selection_reason or "NO_CANDIDATES"})

    evidence_refs = [
        {"type": "legacy", "source": _legacy_ref_source(text), "ref": text}
        for text in legacy_refs
    ]

    result: Dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "decision_id": "",
        "policy_id": policy_id,
        "policy_version": policy_version,
        "pool_id": pool_id,
        "mode": mode,
        "timestamp": _iso(now_dt),
        "input": {
            "snapshot_id": snapshot_id,
            "workload_ids": [w["name"] for w in workloads],
            "available_devices": available_devices,
            "current_workload": current_workload,
            "current_workload_inferred": False,
            "pending_jobs": pending_jobs_value,
            "service_sla": state.get("service_sla")
            or next((w.get("sla") for w in workloads if w.get("sla")), None),
            "business_deadline": _iso(_parse_dt(state.get("business_deadline")))
            if state.get("business_deadline")
            else None,
        },
        "prediction": {
            "workload_duration_p95": _safe_float(state.get("pending_video_seconds")),
            "release_duration_p99": _safe_float(state.get("release_duration_p99")),
            "startup_duration_p99": _safe_float(state.get("startup_duration_p99")),
            "recovery_duration_p99": _safe_float(state.get("recovery_duration_p99")),
            "confidence": 0.0,
        },
        "decision": {
            "action": action,
            "source_workload": current_workload,
            "target_workload": target_workload,
            "execute_at": execute_at,
            "latest_start_at": None,
            "safety_margin": DEFAULT_SAFETY_MARGIN_SECONDS,
            "fallback_policy": str(policy.get("fallback_policy") or "fixed_window"),
            "legacy_action": legacy_action,
        },
        "explanation": {
            "reasons": reasons,
            "constraints": [
                {
                    "name": "protection_conditions",
                    "met": met,
                    "failed": failed,
                }
            ],
            "rejected_alternatives": rejected,
            "evidence_refs": evidence_refs,
        },
        "expected_effect": {
            "productive_gpu_hours": None,
            "qualified_requests": None,
            "completed_jobs": 0,
            "estimated_cost": None,
            "sla_risk": "unknown",
            "legacy_benefit_score": (benefit or {}).get("estimatedBenefitScore"),
        },
        "execution": {
            "operation_id": None,
            "status": exec_status,
            "actual_result": None,
        },
        "validation": {
            "side_effect_free": True,
            "executable": executable,
            "requires_active_executor": True,
            "missing_evidence": missing,
        },
        "objective": objectives.get("optimization"),
        "legacy": {
            "strategy": strategy,
            "action": legacy_action,
            "description": selected.get("description") if selected else selection_reason,
            "candidates": candidates,
            "selected_action": selected,
            "selection_reason": selection_reason,
            "protection_conditions_met": met,
            "protection_conditions_failed": failed,
            "predicted_benefit": benefit,
            "predicted_risks": risks,
            "counterfactual_baseline": counterfactual,
            "evidence_refs": legacy_refs,
        },
    }
    fingerprint = json.dumps(result, sort_keys=True, ensure_ascii=False)
    result["decision_id"] = "dec-" + hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()[:20]
    return result


def validate_for_execution(decision: Dict[str, Any], active_policy_id: str, active_policy_version: str) -> Tuple[bool, List[str]]:
    """Gate an executor must pass before performing any Kubernetes write.

    Only a production decision produced by the currently active policy is
    executable. Shadow/replay/simulation decisions and unapproved policies are
    always rejected.
    """
    errors: List[str] = []
    if not isinstance(decision, dict):
        return False, ["decision 不是对象"]
    if decision.get("mode") != "production":
        errors.append("只有 production 模式的决策允许执行")
    if decision.get("policy_id") != active_policy_id:
        errors.append("policy_id 与当前启用策略不一致")
    if decision.get("policy_version") != active_policy_version:
        errors.append("policy_version 与当前启用版本不一致")
    action = (decision.get("decision") or {}).get("action")
    if action not in ("execute_job", "switch"):
        errors.append(f"动作 {action} 不需要执行")
    if (decision.get("execution") or {}).get("status") != "pending_authorization":
        errors.append("执行状态不是 pending_authorization")
    if (decision.get("validation") or {}).get("missing_evidence"):
        errors.append("决策仍缺少关键证据")
    return (not errors), errors


# ---------------------------------------------------------------------------
# Audit persistence (API layer; not part of the pure evaluator)
# ---------------------------------------------------------------------------

class DecisionStore:
    def __init__(self, db_path: Optional[Path] = None):
        self.db_path = Path(db_path) if db_path else Path(
            os.environ.get("TRAININFER_DATA_DIR", "data")
        ) / "decision_center.db"
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS decision_records (
                    decision_id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    policy_id TEXT NOT NULL,
                    policy_version TEXT NOT NULL,
                    pool_id TEXT NOT NULL,
                    decision_json TEXT NOT NULL
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_decision_records_created "
                "ON decision_records (created_at DESC)"
            )

    def record(self, decision: Dict[str, Any]) -> None:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO decision_records "
                "(decision_id, created_at, mode, policy_id, policy_version, pool_id, decision_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    decision["decision_id"], decision["timestamp"], decision["mode"],
                    decision["policy_id"], decision["policy_version"], decision["pool_id"],
                    json.dumps(decision, ensure_ascii=False),
                ),
            )

    def get(self, decision_id: str) -> Optional[Dict[str, Any]]:
        with sqlite3.connect(str(self.db_path)) as conn:
            row = conn.execute(
                "SELECT decision_json FROM decision_records WHERE decision_id = ?",
                (decision_id,),
            ).fetchone()
        if not row:
            return None
        try:
            return json.loads(row[0])
        except json.JSONDecodeError:
            return None

    def update_execution(
        self,
        decision_id: str,
        *,
        status: Optional[str] = None,
        operation_id: Optional[str] = None,
        actual_result: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """Attach executor outcome to a stored decision (audit trail)."""
        decision = self.get(decision_id)
        if decision is None:
            return None
        execution = dict(decision.get("execution") or {})
        if status is not None:
            execution["status"] = status
        if operation_id is not None:
            execution["operation_id"] = operation_id
        if actual_result is not None:
            execution["actual_result"] = actual_result
        decision["execution"] = execution
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                "UPDATE decision_records SET decision_json = ? WHERE decision_id = ?",
                (json.dumps(decision, ensure_ascii=False), decision_id),
            )
        return decision

    def recent(self, limit: int = 20, mode: Optional[str] = None) -> List[Dict[str, Any]]:
        limit = max(1, min(int(limit), 200))
        sql = "SELECT decision_json FROM decision_records"
        args: List[Any] = []
        if mode:
            sql += " WHERE mode = ?"
            args.append(mode)
        sql += " ORDER BY created_at DESC LIMIT ?"
        args.append(limit)
        with sqlite3.connect(str(self.db_path)) as conn:
            rows = conn.execute(sql, args).fetchall()
        out = []
        for (raw,) in rows:
            try:
                out.append(json.loads(raw))
            except json.JSONDecodeError:
                continue
        return out
