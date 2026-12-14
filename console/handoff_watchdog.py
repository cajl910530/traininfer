#!/usr/bin/env python3
"""Watchdog for the tidal handoff loop.

The console used to be blind to three failure modes that all look identical
from the UI ("nothing happened"):

* the CronJob was suspended or never scheduled,
* a handoff failed / rolled back and nobody noticed,
* an operation got stuck in a non-terminal phase past its deadline.

This module turns those into explicit alerts in ``monitoring_alerts`` and
returns a machine-readable report.  It never invents data: when the CronJob
status cannot be read it reports ``unknown`` instead of "healthy".
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from _timeutil import utc_now

TERMINAL_PHASES = {"SUCCEEDED", "FAILED", "ROLLED_BACK", "CANCELLED"}
DEFAULT_MISSED_MINUTES = 10


def _parse(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _cronjob_findings(status: Dict[str, Any], now: datetime, missed_minutes: int) -> List[Dict[str, Any]]:
    findings: List[Dict[str, Any]] = []
    state = status.get("status")

    if state in (None, "NOT_CONFIGURED", "SIMULATED"):
        findings.append({
            "name": "tidal_cronjob_status_unknown",
            "severity": "warning",
            "summary": "潮汐 CronJob 状态不可确认",
            "description": f"sidecar 未返回真实 CronJob 状态（status={state}），"
                           "无法判断是否在调度。",
        })
        return findings

    if status.get("suspend"):
        findings.append({
            "name": "tidal_cronjob_suspended",
            "severity": "critical",
            "summary": "潮汐 CronJob 已暂停",
            "description": "CronJob spec.suspend=true，GPU 不会按时切换。",
        })

    last = _parse(status.get("lastScheduleTime"))
    if last is None:
        findings.append({
            "name": "tidal_cronjob_never_scheduled",
            "severity": "error",
            "summary": "潮汐 CronJob 没有调度记录",
            "description": "status.lastScheduleTime 为空，CronJob 可能从未成功创建。",
        })
    elif now - last > timedelta(minutes=missed_minutes):
        minutes = int((now - last).total_seconds() // 60)
        findings.append({
            "name": "tidal_cronjob_missed_schedule",
            "severity": "error",
            "summary": f"潮汐 CronJob 已 {minutes} 分钟未调度",
            "description": f"lastScheduleTime={status.get('lastScheduleTime')}，"
                           f"超过阈值 {missed_minutes} 分钟。",
        })
    return findings


def _operation_findings(operations: List[Any], now: datetime) -> List[Dict[str, Any]]:
    findings: List[Dict[str, Any]] = []
    for operation in operations:
        phase = operation.phase.value if hasattr(operation.phase, "value") else str(operation.phase)
        started = _parse(operation.started_at)
        if phase in ("FAILED", "ROLLED_BACK"):
            findings.append({
                "name": "tidal_handoff_failed",
                "severity": "error",
                "summary": f"交接失败（{phase}）",
                "description": f"operation={operation.operation_id} target={operation.target} "
                               f"error={operation.last_error}",
                "operationId": operation.operation_id,
                "poolId": operation.pool_id,
            })
        elif phase == "BLOCKED":
            findings.append({
                "name": "tidal_handoff_blocked",
                "severity": "warning",
                "summary": "交接被阻塞，等待人工处理",
                "description": f"operation={operation.operation_id} error={operation.last_error}",
                "operationId": operation.operation_id,
                "poolId": operation.pool_id,
            })
        elif phase not in TERMINAL_PHASES:
            deadline = _parse(operation.deadline)
            if deadline and now > deadline:
                findings.append({
                    "name": "tidal_handoff_overdue",
                    "severity": "error",
                    "summary": "交接超过截止时间仍未结束",
                    "description": f"operation={operation.operation_id} phase={phase} "
                                   f"deadline={operation.deadline}",
                    "operationId": operation.operation_id,
                    "poolId": operation.pool_id,
                })
            elif started and now - started > timedelta(hours=1):
                findings.append({
                    "name": "tidal_handoff_stuck",
                    "severity": "warning",
                    "summary": "交接长时间停留在非终态",
                    "description": f"operation={operation.operation_id} phase={phase} "
                                   f"startedAt={operation.started_at}",
                    "operationId": operation.operation_id,
                    "poolId": operation.pool_id,
                })
    return findings


def _state_findings(state: Dict[str, Any]) -> List[Dict[str, Any]]:
    if not state or "error" in state:
        return [{
            "name": "tidal_state_unavailable",
            "severity": "warning",
            "summary": "潮汐集群状态不可读",
            "description": f"state 查询失败：{state.get('error') if state else 'no response'}",
        }]
    if state.get("status_match") is False:
        return [{
            "name": "tidal_state_mismatch",
            "severity": "warning",
            "summary": "当前服务负载与时间表不一致",
            "description": f"current={state.get('current_workload')} "
                           f"expected={state.get('expected_target')}",
        }]
    return []


DEFAULT_SAMPLER_MAX_AGE_MINUTES = 10


def _sampler_findings(
    now: datetime,
    db_path: Optional[Any] = None,
    max_age_minutes: int = DEFAULT_SAMPLER_MAX_AGE_MINUTES,
) -> List[Dict[str, Any]]:
    """The GPU sampler is the input of every report; its silence is critical."""
    import os
    import sqlite3
    from pathlib import Path

    path = (
        Path(db_path)
        if db_path
        else Path(os.environ.get("TRAININFER_DATA_DIR", "data")) / "device_sampler.db"
    )

    if not path.exists():
        return [{
            "name": "gpu_sampler_missing",
            "severity": "critical",
            "summary": "GPU 采样器没有运行",
            "description": f"{path} 不存在；所有卡时/收益/画像数据都为空，"
                           "请在 GPU 节点部署 scripts/collect/gpu_sampler.py。",
        }]

    try:
        with sqlite3.connect(str(path)) as conn:
            row = conn.execute("SELECT MAX(sample_at) FROM device_samples").fetchone()
    except sqlite3.Error as exc:
        return [{
            "name": "gpu_sampler_unreadable",
            "severity": "critical",
            "summary": "GPU 采样库不可读",
            "description": f"{path}: {exc}",
        }]

    latest = _parse(row[0]) if row and row[0] else None
    if latest is None:
        return [{
            "name": "gpu_sampler_no_samples",
            "severity": "critical",
            "summary": "GPU 采样库为空",
            "description": f"{path} 中没有任何采样记录。",
        }]

    age_minutes = int((now - latest).total_seconds() // 60)
    if age_minutes > max_age_minutes:
        return [{
            "name": "gpu_sampler_stale",
            "severity": "critical",
            "summary": f"GPU 采样已停止 {age_minutes} 分钟",
            "description": f"最新采样 {row[0]}，超过阈值 {max_age_minutes} 分钟；"
                           "采样停止后收益报告会把缺失时间算成未归类，而不是空闲。",
        }]
    return []


def evaluate(
    now: Optional[datetime] = None,
    missed_minutes: int = DEFAULT_MISSED_MINUTES,
    raise_alerts: bool = True,
    lookback_hours: int = 24,
    sampler_db: Optional[Any] = None,
    sampler_max_age_minutes: int = DEFAULT_SAMPLER_MAX_AGE_MINUTES,
) -> Dict[str, Any]:
    """Evaluate the handoff loop and (optionally) raise alerts."""
    now = now or utc_now().replace(tzinfo=timezone.utc)
    report: Dict[str, Any] = {
        "evaluatedAt": now.isoformat().replace("+00:00", "Z"),
        "findings": [],
        "status": "ok",
        "sources": {},
    }

    try:
        import tidal_scheduler

        cronjob = tidal_scheduler.get_cronjob_status()
        report["sources"]["cronjob"] = cronjob.get("status", "unknown")
        report["findings"].extend(_cronjob_findings(cronjob, now, missed_minutes))
    except Exception as exc:  # noqa: BLE001 - 读取失败必须显式暴露
        report["sources"]["cronjob"] = "read_failed"
        report["findings"].append({
            "name": "tidal_cronjob_status_unknown",
            "severity": "warning",
            "summary": "潮汐 CronJob 状态查询异常",
            "description": str(exc),
        })

    try:
        import tidal_scheduler

        state = tidal_scheduler.get_tidal_state()
        report["sources"]["state"] = "ok" if "error" not in state else "read_failed"
        report["findings"].extend(_state_findings(state))
    except Exception as exc:  # noqa: BLE001
        report["sources"]["state"] = "read_failed"
        report["findings"].append({
            "name": "tidal_state_unavailable",
            "severity": "warning",
            "summary": "潮汐集群状态查询异常",
            "description": str(exc),
        })

    try:
        from handoff_executor import get_handoff_executor

        operations = [
            operation
            for operation in get_handoff_executor().get_operations()
            if (_parse(operation.started_at) or now) >= now - timedelta(hours=lookback_hours)
        ]
        report["sources"]["operations"] = len(operations)
        report["findings"].extend(_operation_findings(operations, now))
    except Exception as exc:  # noqa: BLE001
        report["sources"]["operations"] = "read_failed"
        report["findings"].append({
            "name": "tidal_handoff_history_unavailable",
            "severity": "warning",
            "summary": "交接历史不可读",
            "description": str(exc),
        })

    sampler_findings = _sampler_findings(now, sampler_db, sampler_max_age_minutes)
    report["sources"]["sampler"] = "ok" if not sampler_findings else "findings"
    report["findings"].extend(sampler_findings)

    report["status"] = "ok" if not report["findings"] else "findings"

    if raise_alerts and report["findings"]:
        try:
            import monitoring_alerts

            monitoring = monitoring_alerts.get_monitoring_alerts()
            for finding in report["findings"]:
                monitoring.create_alert(
                    name=finding["name"],
                    severity=monitoring_alerts.AlertSeverity(finding["severity"]),
                    summary=finding["summary"],
                    description=finding.get("description", ""),
                    pool_id=finding.get("poolId"),
                    operation_id=finding.get("operationId"),
                    labels={"source": "handoff_watchdog"},
                )
            report["alertsRaised"] = len(report["findings"])
        except Exception as exc:  # noqa: BLE001 - 告警失败不能拖垮评估
            report["alertsRaised"] = 0
            report["alertError"] = str(exc)

    return report


def watch(interval_seconds: int = 60, missed_minutes: int = DEFAULT_MISSED_MINUTES):
    """Background loop used by the console process."""
    import threading
    import time

    def loop():
        while True:
            try:
                evaluate(missed_minutes=missed_minutes)
            except Exception:  # noqa: BLE001 - 守护线程不能因单次异常退出
                pass
            time.sleep(interval_seconds)

    thread = threading.Thread(target=loop, name="handoff-watchdog", daemon=True)
    thread.start()
    return thread
