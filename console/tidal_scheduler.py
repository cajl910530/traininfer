"""Tidal scheduler integration for K3s CronJob-based workload switching.

This module integrates the K3s-based tidal scheduling (text/video GPU switching)
into the trainInfer platform API using the K8s sidecar API.
"""

from _timeutil import utc_now  # noqa: E402
import json
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

from tidal_orchestrator import (
    _log,
    _sidecar_request,
)

ZONE = ZoneInfo("Asia/Shanghai")
NAMESPACE = "gpu-lab"

# Simulation mode for local development without K3s access
SIMULATION_MODE = False  # Real K3s cluster connected via sidecar at localhost:8090


def _get_mock_state() -> Dict:
    """Return mock state for simulation mode."""
    now = datetime.now(ZONE)
    is_night_time = now.hour == 23 or (now.hour, now.minute) < (7, 40)

    return {
        "timestamp": now.isoformat(),
        "cronjob": {
            "name": "sdmai-tidal",
            "schedule": "0 23,7,8 * * *",
            "suspend": False,
            "active": 0,
            "lastScheduleTime": "2025-12-13T14:30:00+08:00",
            "lastSuccessfulTime": "2025-12-13T14:30:00+08:00",
        },
        "text": {
            "name": "sdmai-vllm",
            "replicas": 1 if not is_night_time else 0,
            "readyReplicas": 1 if not is_night_time else 0,
            "availableReplicas": 1 if not is_night_time else 0,
        },
        "video": {
            "name": "sdmai-wan22",
            "replicas": 1 if is_night_time else 0,
            "readyReplicas": 1 if is_night_time else 0,
            "availableReplicas": 1 if is_night_time else 0,
        },
        "current_workload": "text" if not is_night_time else "video",
        "expected_target": "sdmai-vllm" if not is_night_time else "sdmai-wan22",
        "is_night_time": is_night_time,
        "status_match": True,
    }


def _k8s_get(path: str) -> Dict:
    """GET from K8s API via sidecar."""
    if SIMULATION_MODE:
        # Return mock data based on path
        if "deployments/sdmai-vllm" in path:
            return {"spec": {"replicas": 1}, "status": {"readyReplicas": 1, "availableReplicas": 1}}
        if "deployments/sdmai-wan22" in path:
            return {"spec": {"replicas": 0}, "status": {"readyReplicas": 0, "availableReplicas": 0}}
        if "cronjobs/sdmai-tidal" in path:
            return {
                "spec": {"schedule": "0 23,7,8 * * *", "suspend": False},
                "status": {"active": [], "lastScheduleTime": None, "lastSuccessfulTime": None}
            }
        return {}

    try:
        result = _sidecar_request("GET", path, params={"namespace": NAMESPACE})
        return result
    except Exception as e:
        return {"error": str(e)}


def _k8s_patch(path: str, body: Dict) -> Dict:
    """PATCH to K8s API via sidecar (uses POST for scale operations)."""
    try:
        result = _sidecar_request("POST", path, body=body)
        return result
    except Exception as e:
        return {"error": str(e)}


def get_cronjob_status(name: str = "sdmai-tidal") -> Dict:
    """Get the status of a tidal CronJob.

    Issue 13 fix: 尝试通过 sidecar 真实查询 CronJob 状态；
    如果 sidecar 不支持或查询失败，返回 NOT_CONFIGURED 而非固定假数据。
    """
    if SIMULATION_MODE:
        # 模拟模式返回固定数据（仅用于开发）
        return {
            "name": name,
            "schedule": "0 23,7,8 * * *",
            "suspend": False,
            "active": 0,
            "lastScheduleTime": None,
            "lastSuccessfulTime": None,
            "status": "SIMULATED",
        }

    # 尝试通过 sidecar 真实查询 CronJob
    try:
        path = f"/api/kube/cronjobs/{name}"
        result = _k8s_get(path)

        if "error" in result:
            # sidecar 不支持或查询失败，返回 NOT_CONFIGURED
            return {
                "name": name,
                "status": "NOT_CONFIGURED",
                "error": f"Sidecar query failed: {result['error']}",
                "message": "CronJob 状态不可用：sidecar 不支持 cronjobs 端点或集群未配置",
            }

        # 解析真实 CronJob 状态
        cronjob = result.get("cronjob", result)
        spec = cronjob.get("spec", {})
        status = cronjob.get("status", {})
        active = status.get("active", [])

        return {
            "name": name,
            "schedule": spec.get("schedule", ""),
            "suspend": spec.get("suspend", False),
            "active": len(active),
            "lastScheduleTime": status.get("lastScheduleTime"),
            "lastSuccessfulTime": status.get("lastSuccessfulTime"),
            "status": "OK",
        }

    except Exception as e:
        return {
            "name": name,
            "status": "NOT_CONFIGURED",
            "error": str(e),
            "message": "CronJob 状态查询异常",
        }


def get_deployment_status(name: str) -> Dict:
    """Get the status of a deployment (text or video)."""
    path = f"/api/kube/deployments/{name}"
    result = _k8s_get(path)

    if "error" in result:
        return {"error": result["error"]}

    # Sidecar returns deployment under "deployment" key
    deployment = result.get("deployment", {})
    spec = deployment.get("spec", {})
    status = deployment.get("status", {})

    return {
        "name": name,
        "replicas": spec.get("replicas", 0),
        "readyReplicas": status.get("readyReplicas", 0),
        "availableReplicas": status.get("availableReplicas", 0),
    }


def get_tidal_state() -> Dict:
    """Get the current tidal scheduling state."""
    print("[DEBUG] get_tidal_state called, SIMULATION_MODE =", SIMULATION_MODE)
    if SIMULATION_MODE:
        result = _get_mock_state()
        print("[DEBUG] Returning mock state")
        return result

    print("[DEBUG] Fetching real state from K8s")
    text_status = get_deployment_status("sdmai-vllm")
    video_status = get_deployment_status("sdmai-wan22")
    cronjob_status = get_cronjob_status()

    now = datetime.now(ZONE)
    is_night_time = now.hour == 23 or (now.hour, now.minute) < (7, 40)
    expected_target = "sdmai-wan22" if is_night_time else "sdmai-vllm"

    text_replicas = text_status.get("readyReplicas", 0)
    video_replicas = video_status.get("readyReplicas", 0)

    if text_replicas > 0:
        current_workload = "text"
    elif video_replicas > 0:
        current_workload = "video"
    else:
        current_workload = "none"

    return {
        "timestamp": now.isoformat(),
        "cronjob": cronjob_status,
        "text": text_status,
        "video": video_status,
        "current_workload": current_workload,
        "expected_target": expected_target,
        "is_night_time": is_night_time,
        "status_match": (
            (current_workload == "text" and expected_target == "sdmai-vllm") or
            (current_workload == "video" and expected_target == "sdmai-wan22")
        ),
    }


def get_handoff_log(limit: int = 20) -> List[Dict]:
    """Read the handoff audit trail from the executor database.

    历史实现会临时创建一个 hostPID + hostNetwork + privileged 的 Ubuntu Pod
    去 tail 宿主机 /var/log/traininfer/sdmai-tidal/handoffs.jsonl：
    既需要集群最高权限，失败时又静默返回空列表——用户无法区分"没有发生交接"
    和"读取失败"。该实现已删除，审计事件统一来自 HandoffExecutor 的
    append-only 事件表（与控制台 /api/v2/handoffs 同源）。
    """
    from handoff_executor import get_handoff_executor

    executor = get_handoff_executor()
    events: List[Dict] = []
    for operation in executor.get_operations():
        for event in executor.get_events(operation.operation_id, limit=50):
            record = event.to_dict()
            record["operationId"] = operation.operation_id
            record["target"] = operation.target
            record["reason"] = operation.reason
            events.append(record)
    events.sort(key=lambda item: item.get("at") or "", reverse=True)
    return events[:limit]


def trigger_manual_handoff(target: str = "video", pool_id: str = "default") -> Dict:
    """Manually trigger a handoff to the specified workload.

    Issue 12 fix: 统一交接入口——旧手动交接现在通过 HandoffExecutor 创建
    可追踪的操作记录，而非直接调用 K8s scale API。

    控制台只提交意图（创建操作记录），实际执行由独立的执行器负责。
    不直接修改 Deployment 副本数，确保状态与持久化一致。

    Args:
        target: "video" or "text"
        pool_id: 资源池 ID（用于创建 HandoffOperation）

    Returns:
        Result dictionary with operationId for tracking
    """
    import time
    from datetime import datetime, timedelta
    start_time = time.time()

    _log(f"[HANDOFF] Starting manual handoff to '{target}' (pool={pool_id})")

    if target not in ["video", "text"]:
        _log(f"[HANDOFF] ERROR: Invalid target '{target}'")
        return {"error": "target must be 'video' or 'text'", "code": "INVALID_TARGET"}

    # Issue 12: 通过统一 HandoffExecutor 创建操作（只提交意图，不执行）
    try:
        from handoff_executor import get_handoff_executor
        executor = get_handoff_executor()

        now = utc_now()
        tonight = now.strftime("%Y-%m-%d")
        deadline = (now + timedelta(hours=2)).isoformat() + "Z"
        source = "text" if target == "video" else "video"
        target_deployment = "sdmai-wan22" if target == "video" else "sdmai-vllm"
        source_deployment = "sdmai-vllm" if source == "text" else "sdmai-wan22"

        # 创建交接操作（PREFLIGHT 状态）——只记录意图，不执行
        operation = executor.create_operation(
            pool_id=pool_id,
            night=tonight,
            mode="active",
            source_uid=source_deployment,
            target_uid=target_deployment,
            policy_hash=f"manual-{int(time.time())}",
            deadline=deadline,
            target=target,
            reason="manual_handoff",
        )

        _log(f"[HANDOFF] Created operation {operation.operation_id} via executor")
        _log(f"[HANDOFF] Operation submitted, awaiting executor processing")

        # 返回受理状态，不执行实际 K8s 操作
        # 实际执行由独立的执行器或调度器负责
        elapsed = time.time() - start_time
        _log(f"[HANDOFF] Intent submitted in {elapsed:.2f}s")

        return {
            "operationId": operation.operation_id,
            "phase": "ACCEPTED",
            "poolId": pool_id,
            "target": target,
            "message": f"Handoff intent submitted: {source} -> {target}",
            "statusUrl": f"/api/v2/handoffs/{operation.operation_id}",
            "elapsed_seconds": round(elapsed, 2),
        }

    except ImportError as e:
        _log(f"[HANDOFF] ERROR: HandoffExecutor import failed: {e}")
        return {
            "error": f"HandoffExecutor unavailable: {e}",
            "message": "统一执行链路不可用，拒绝执行交接操作",
            "code": "EXECUTOR_UNAVAILABLE",
        }
    except ValueError as e:
        _log(f"[HANDOFF] ERROR: Operation conflict: {e}")
        return {
            "error": str(e),
            "message": "交接操作冲突，拒绝执行",
            "code": "ACTIVE_OPERATION",
        }
    except Exception as e:
        _log(f"[HANDOFF] ERROR: Executor failed: {e}")
        return {
            "error": str(e),
            "message": "交接执行器异常，拒绝执行",
            "code": "EXECUTOR_ERROR",
        }


# Issue #12 fix: 删除 _trigger_manual_handoff_legacy 函数
# 禁止直接连续修改两个 Deployment 的副本数，必须通过统一执行链路
# 该函数已移除，trigger_manual_handoff 不再有任何降级路径


def verify_night_cycle(night_date: str) -> Dict:
    """Verify that a night cycle completed successfully, from the database.

    历史实现会创建一个 privileged + hostPID 的 Pod，用 nsenter 进入宿主机
    跑 sdmai-tidal-verify.py 读 jsonl。该路径已删除：现在直接读
    HandoffExecutor 的操作与事件表，判定标准是"有真实业务验证证据"，
    而不是"日志里有某行字"。

    Args:
        night_date: Date in YYYY-MM-DD format

    Returns:
        Verification result
    """
    from handoff_executor import HandoffPhase, get_handoff_executor

    try:
        executor = get_handoff_executor()
        operations = executor.get_operations(night=night_date)
    except Exception as e:  # noqa: BLE001 - 读取失败必须显式暴露
        return {"passed": False, "night": night_date, "status": "read_failed", "error": str(e)}

    if not operations:
        return {
            "passed": False,
            "night": night_date,
            "status": "no_handoff_recorded",
            "operations": [],
            "message": "该调度日没有任何交接记录，无法判定夜间周期是否完成",
        }

    summary = []
    verified_targets = set()
    for operation in operations:
        events = executor.get_events(operation.operation_id, limit=100)
        business_validated = any(
            (event.evidence or {}).get("businessValidated") for event in events
        )
        succeeded = operation.phase == HandoffPhase.SUCCEEDED
        if succeeded and business_validated:
            verified_targets.add(operation.target or "")
        summary.append({
            "operationId": operation.operation_id,
            "target": operation.target,
            "phase": operation.phase.value,
            "outcome": operation.outcome.value if operation.outcome else None,
            "startedAt": operation.started_at,
            "finishedAt": operation.finished_at,
            "businessValidated": business_validated,
            "lastError": operation.last_error,
            "events": len(events),
        })

    checks = {
        "videoServed": "video" in verified_targets,
        "textRestored": "text" in verified_targets,
        "noFailedOperation": all(item["phase"] != "FAILED" for item in summary),
    }
    return {
        "passed": all(checks.values()),
        "night": night_date,
        "status": "ok",
        "checks": checks,
        "operations": summary,
        "source": "handoff_executor",
    }


def get_pod_resources() -> Dict:
    """Get resource usage for pods in the tidal scheduling namespace.

    Uses kubectl top pods to get CPU/memory usage.
    """
    import subprocess
    import re

    result = {
        "timestamp": datetime.now(ZONE).isoformat(),
        "namespace": NAMESPACE,
        "pods": [],
        "error": None,
    }

    try:
        # Get pod resource usage via kubectl top (text format only)
        cmd = [
            "kubectl",
            "--kubeconfig", str(Path(__file__).parent.parent / "kubeconfig-k3s.yaml"),
            "top", "pods",
            "-n", NAMESPACE,
        ]

        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=10,
        )

        if proc.returncode != 0:
            result["error"] = f"kubectl top failed: {proc.stderr}"
            return result

        # Parse text output
        lines = proc.stdout.strip().split("\n")
        if len(lines) < 2:
            result["error"] = "No pods found or empty output"
            return result

        # Skip header line and parse data lines
        for line in lines[1:]:
            parts = line.split()
            if len(parts) >= 3:
                result["pods"].append({
                    "name": parts[0],
                    "cpu": parts[1],
                    "memory": parts[2],
                })

    except subprocess.TimeoutExpired:
        result["error"] = "kubectl top timed out"
    except FileNotFoundError:
        result["error"] = "kubectl not found in PATH"
    except Exception as e:
        result["error"] = f"Failed to get pod resources: {str(e)}"

    return result