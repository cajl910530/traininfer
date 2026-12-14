"""Tidal scheduler integration for K3s CronJob-based workload switching.

This module integrates the K3s-based tidal scheduling (text/video GPU switching)
into the trainInfer platform API using the K8s sidecar API.
"""

import json
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

from tidal_orchestrator import (
    _log,
    _sidecar_request,
    list_pods,
    get_pod,
    pod_phase,
    create_pod_from_manifest,
    pod_logs,
    delete_pod,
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


def _get_mock_handoffs(limit: int = 20) -> List[Dict]:
    """Return mock handoff events for simulation mode."""
    base_time = datetime.now(ZONE)
    events = []
    for i in range(min(limit, 5)):
        events.append({
            "at": base_time.isoformat(),
            "phase": "verified" if i % 2 == 0 else "handoff_started",
            "workload": "sdmai-vllm" if i % 2 == 0 else "sdmai-wan22",
            "note": f"Mock event {i+1}",
        })
    return events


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
    """Read the handoff audit log from the node via a Pod."""
    if SIMULATION_MODE:
        return _get_mock_handoffs(limit)

    pod_name = f"read-audit-{int(datetime.now().timestamp())}"

    manifest = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": pod_name, "labels": {"app": "audit-reader"}},
        "spec": {
            "restartPolicy": "Never",
            "hostPID": True,
            "hostNetwork": True,
            "nodeSelector": {"kubernetes.io/hostname": "sdmai"},
            "containers": [{
                "name": "reader",
                "image": "docker.io/library/ubuntu:24.04",
                "securityContext": {"privileged": True},
                "command": ["/bin/bash", "-c"],
                "args": [
                    f"tail -n {limit} /var/log/traininfer/sdmai-tidal/handoffs.jsonl 2>/dev/null || echo '[]'"
                ],
            }],
        },
    }

    try:
        create_pod_from_manifest(manifest)

        import time
        time.sleep(3)

        logs = pod_logs(pod_name, container="reader", tail=100)

        try:
            delete_pod(pod_name)
        except Exception:
            pass

        # Parse JSONL
        lines = [line.strip() for line in logs.split("\n") if line.strip()]
        events = []
        for line in lines:
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue

        return events[-limit:] if len(events) > limit else events

    except Exception as e:
        _log(f"Failed to read audit log: {e}")
        return []


def trigger_manual_handoff(target: str = "video", pool_id: str = "default") -> Dict:
    """Manually trigger a handoff to the specified workload.

    Issue 12 fix: 统一交接入口——旧手动交接现在通过 HandoffExecutor 创建
    可追踪的操作记录，而非直接调用 K8s scale API。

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
        return {"error": "target must be 'video' or 'text'"}

    # Issue 12: 尝试通过统一 HandoffExecutor 创建操作
    try:
        from handoff_executor import HandoffExecutor
        executor = HandoffExecutor()

        now = datetime.utcnow()
        tonight = now.strftime("%Y-%m-%d")
        deadline = (now + timedelta(hours=2)).isoformat() + "Z"
        source = "text" if target == "video" else "video"
        target_deployment = "sdmai-wan22" if target == "video" else "sdmai-vllm"
        source_deployment = "sdmai-vllm" if source == "text" else "sdmai-wan22"

        # 创建交接操作（PREFLIGHT 状态）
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

        # 执行实际 K8s 操作（scaling）
        scale_path_source = f"/api/kube/deployments/{source_deployment}/scale"
        _log(f"[HANDOFF] Step 1/2: Stopping source '{source}' ({source_deployment})")
        stop_result = _k8s_patch(scale_path_source, {"replicas": 0})

        if "error" in stop_result:
            from handoff_executor import HandoffPhase, HandoffOutcome
            executor.transition_phase(
                operation.operation_id,
                HandoffPhase.FAILED,
                evidence={"error": stop_result["error"]},
                outcome=HandoffOutcome.FAILED,
                error=f"Failed to stop source: {stop_result['error']}",
            )
            return {"error": f"Failed to stop {source}: {stop_result['error']}", "operationId": operation.operation_id}

        scale_path_target = f"/api/kube/deployments/{target_deployment}/scale"
        _log(f"[HANDOFF] Step 2/2: Starting target '{target}' ({target_deployment})")
        start_result = _k8s_patch(scale_path_target, {"replicas": 1})

        if "error" in start_result:
            from handoff_executor import HandoffPhase, HandoffOutcome
            executor.transition_phase(
                operation.operation_id,
                HandoffPhase.FAILED,
                evidence={"error": start_result["error"]},
                outcome=HandoffOutcome.FAILED,
                error=f"Failed to start target: {start_result['error']}",
            )
            return {"error": f"Failed to start {target}: {start_result['error']}", "operationId": operation.operation_id}

        # 标记操作成功（通过 phase transition）
        from handoff_executor import HandoffPhase, HandoffOutcome
        executor.transition_phase(
            operation.operation_id,
            HandoffPhase.SUCCEEDED,
            evidence={"target_deployment": target_deployment, "source_deployment": source_deployment},
            outcome=HandoffOutcome.COMPLETED,
        )

        elapsed = time.time() - start_time
        _log(f"[HANDOFF] Complete: {source} -> {target} in {elapsed:.2f}s")

        return {
            "success": True,
            "operationId": operation.operation_id,
            "message": f"Handoff initiated: {source} -> {target}",
            "target_deployment": target_deployment,
            "elapsed_seconds": round(elapsed, 2),
            "phase": "SUCCEEDED",
        }

    except ImportError:
        # HandoffExecutor 不可用，回退到旧方式（但标记为遗留模式）
        _log(f"[HANDOFF] WARNING: HandoffExecutor not available, using legacy mode")
        return _trigger_manual_handoff_legacy(target)

    except Exception as e:
        _log(f"[HANDOFF] ERROR: Executor failed: {e}")
        # 回退到旧方式
        return _trigger_manual_handoff_legacy(target)


def _trigger_manual_handoff_legacy(target: str) -> Dict:
    """Legacy handoff implementation (kept for backward compatibility)."""
    import time
    start_time = time.time()

    source = "text" if target == "video" else "video"
    target_deployment = "sdmai-wan22" if target == "video" else "sdmai-vllm"
    source_deployment = "sdmai-vllm" if source == "text" else "sdmai-wan22"

    _log(f"[HANDOFF-LEGACY] Step 1/2: Stopping source '{source}' ({source_deployment})")

    scale_path = f"/api/kube/deployments/{source_deployment}/scale"
    stop_result = _k8s_patch(scale_path, {"replicas": 0})

    if "error" in stop_result:
        elapsed = time.time() - start_time
        return {"error": f"Failed to stop {source}: {stop_result['error']}", "legacy": True}

    _log(f"[HANDOFF-LEGACY] Step 2/2: Starting target '{target}' ({target_deployment})")

    target_path = f"/api/kube/deployments/{target_deployment}/scale"
    start_result = _k8s_patch(target_path, {"replicas": 1})

    if "error" in start_result:
        elapsed = time.time() - start_time
        return {"error": f"Failed to start {target}: {start_result['error']}", "legacy": True}

    elapsed = time.time() - start_time
    _log(f"[HANDOFF-LEGACY] Complete: {source} -> {target} in {elapsed:.2f}s")

    return {
        "success": True,
        "message": f"Handoff initiated (legacy): {source} -> {target}",
        "target_deployment": target_deployment,
        "elapsed_seconds": round(elapsed, 2),
        "legacy": True,
        "warning": "此交接通过遗留路径执行，未创建可追踪的操作记录",
    }


def verify_night_cycle(night_date: str) -> Dict:
    """Verify that a night cycle completed successfully.

    Args:
        night_date: Date in YYYY-MM-DD format

    Returns:
        Verification result
    """
    pod_name = f"verify-tidal-{int(datetime.now().timestamp())}"

    manifest = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": pod_name, "labels": {"app": "tidal-verifier"}},
        "spec": {
            "restartPolicy": "Never",
            "hostPID": True,
            "hostNetwork": True,
            "nodeSelector": {"kubernetes.io/hostname": "sdmai"},
            "containers": [{
                "name": "verifier",
                "image": "docker.io/library/python:3.12-slim",
                "securityContext": {"privileged": True},
                "command": ["/bin/bash", "-c"],
                "args": [
                    f"nsenter --target 1 --mount --uts --ipc --net --pid -- "
                    f"python3 /controller/sdmai-tidal-verify.py {night_date} --audit /var/log/traininfer/sdmai-tidal/handoffs.jsonl"
                ],
            }],
        },
    }

    try:
        create_pod_from_manifest(manifest)

        import time
        # Wait for completion (max 30s)
        for _ in range(10):
            time.sleep(3)
            pod = get_pod(pod_name)
            if pod and pod_phase(pod) in ["Succeeded", "Failed"]:
                break

        logs = pod_logs(pod_name, container="verifier", tail=100)

        try:
            delete_pod(pod_name)
        except Exception:
            pass

        # Parse result
        try:
            result = json.loads(logs)
            return result
        except json.JSONDecodeError:
            return {"passed": False, "error": "Failed to parse verification output", "raw": logs}

    except Exception as e:
        return {"passed": False, "error": str(e)}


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