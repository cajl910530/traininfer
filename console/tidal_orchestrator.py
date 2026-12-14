"""潮汐编排器：通过 kube-api-server sidecar 管理 NVIDIA 节点的训推切换。

流程（潮汐 scale-down → 训练 → scale-up）：
  1. deploy_inference  — 创建 vLLM 推理 Pod（HAMi 虚拟 GPU）
  2. stop_inference    — 删除推理 Pod（释放 GPU）
  3. start_training    — 创建 GRPO 训练 Job
  4. wait_training     — 轮询 Job 状态直到完成/失败
  5. resume_inference  — 重新部署推理 Pod（可带训练后权重）

所有 K8s 操作经 sidecar HTTP API（KUBE_API_URL），不直接依赖 kubectl。
"""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

INFERENCE_LABEL = "app=vllm-inference"
TRAINING_LABEL = "app=grpo-training"
INFERENCE_POD_NAME = "vllm-qwen3-06b"
TRAINING_JOB_NAME = "grpo-train-qwen3-06b"

# GPU UUID — nvidia container runtime 需要 NVIDIA_VISIBLE_DEVICES 才会
# 注入 GPU 设备节点和驱动库（否则 runtime 虽然被指定但不知道暴露哪块卡）
# 可通过环境变量 GPU_UUID 覆盖为读者自己节点上的 GPU UUID
GPU_UUID = os.environ.get("GPU_UUID", "")
# 节点名（确保 Pod 调度到 NVIDIA 节点）
# 可通过环境变量 NVIDIA_NODE_NAME 覆盖为读者自己的节点名
NVIDIA_NODE_NAME = os.environ.get("NVIDIA_NODE_NAME", "sdmai")

# 训练完成标记文件（Pod 内 touch，hostPath 共享）
TRAINING_COMPLETE_MARKER = "TRAINING_COMPLETE"

# sidecar 基地址（由 server.py 在启动时设置）
SIDECAR_URL = "http://127.0.0.1:8090"


def _now_iso():
    return datetime.now(timezone.utc).isoformat()


def _log(msg):
    print(f"[tidal-orchestrator {_now_iso()}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# Pod / Job 管理（经 sidecar）
# ---------------------------------------------------------------------------


def _sidecar_request(method, path, params=None, body=None):
    """底层 sidecar HTTP 调用。返回解析后的 JSON。"""
    query = ""
    if params:
        query = "?" + urlencode({k: v for k, v in params.items() if v is not None})
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = Request(SIDECAR_URL + path + query, data=data, headers=headers, method=method)
    with urlopen(req, timeout=15) as resp:
        payload = resp.read()
        ct = resp.headers.get("Content-Type", "")
    if ct.startswith("text/"):
        return payload.decode("utf-8", errors="replace")
    return json.loads(payload)


def _sidecar_post(path, body):
    return _sidecar_request("POST", path, body=body)


def _sidecar_get(path, params=None):
    return _sidecar_request("GET", path, params=params)


def _sidecar_delete(path, params=None):
    return _sidecar_request("DELETE", path, params=params)


def list_pods(label):
    """列出匹配 label 的 Pod。返回 list[dict]。"""
    data = _sidecar_get("/api/kube/pods", {"label": label})
    return data.get("pods") or []


def get_pod(name):
    """获取单个 Pod 状态。不存在返回 None。"""
    try:
        data = _sidecar_get(f"/api/kube/pods/{name}")
        return data.get("pod")
    except Exception:
        return None


def create_pod_from_manifest(manifest):
    """创建 Pod（manifest 为 dict）。返回创建后的 Pod。"""
    return _sidecar_post("/api/kube/pods", manifest).get("pod")


def delete_pod(name):
    """删除 Pod。"""
    return _sidecar_delete(f"/api/kube/pods/{name}")


def delete_pods_by_label(label):
    """按 label 删除 Pod。"""
    return _sidecar_delete("/api/kube/pods", {"label": label})


def create_job_from_manifest(manifest):
    """创建 Job（manifest 为 dict）。返回创建后的 Job。"""
    return _sidecar_post("/api/kube/jobs", manifest).get("job")


def get_job(name):
    """获取 Job 状态。不存在返回 None。"""
    try:
        data = _sidecar_get(f"/api/kube/jobs/{name}")
        return data.get("job")
    except Exception:
        return None


def delete_job(name):
    """删除 Job。"""
    return _sidecar_delete(f"/api/kube/jobs/{name}")


def pod_logs(name, container="vllm", tail=100):
    """获取 Pod 日志（文本）。"""
    try:
        return _sidecar_request(
            "GET", f"/api/kube/pods/{name}/logs", {"container": container, "tail": tail}
        )
    except Exception as e:
        return f"<logs unavailable: {e}>"


def job_logs(name, container="trainer", tail=100):
    """获取 Job 日志（文本）。"""
    try:
        return _sidecar_request(
            "GET", f"/api/kube/jobs/{name}/logs", {"container": container, "tail": tail}
        )
    except Exception as e:
        return f"<logs unavailable: {e}>"


def probe_node_env(pod_name="env-probe"):
    """在节点上起一个临时探测 Pod，摸清 /opt/vllm 环境真实结构。

    返回 dict：{"venv_pydirs": [...], "python_versions": [...], "vllm_ok": bool, ...}
    探测内容：
      - /opt/vllm 下 python3.X 目录
      - vllm 可执行文件与 python3.12 的存在性
      - 直接运行 /opt/vllm/bin/vllm --version 的结果
    """
    manifest = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": pod_name, "labels": {"app": "env-probe"}},
        "spec": {
            "restartPolicy": "Never",
            "containers": [
                {
                    "name": "probe",
                    "image": "docker.io/library/ubuntu:24.04",
                    "command": ["/bin/bash", "-c"],
                    "args": [
                        "echo '=== /dev nvidia ==='; ls -la /dev/nvidia* 2>/dev/null | head -10; "
                        "echo '=== nvidia-smi ==='; nvidia-smi 2>&1 | head -15; "
                        "echo '=== torch cuda ==='; "
                        "PYTHONPATH=/opt/vllm/lib/python3.12/site-packages "
                        '/usr/bin/python3.12 -c \'import torch; print("cuda:", torch.cuda.is_available(), "devices:", torch.cuda.device_count()); print(torch.cuda.get_device_name(0) if torch.cuda.is_available() else "no gpu")\' 2>&1 | tail -6; '
                        "echo '=== gcc ==='; which gcc; gcc --version 2>&1 | head -1; "
                        "echo '=== libcuda ==='; ls -la /usr/lib/x86_64-linux-gnu/libcuda.so.1 /lib/x86_64-linux-gnu/libcuda.so.1 2>/dev/null; "
                        "echo '=== DONE ==='"
                    ],
                    "resources": {"limits": {"nvidia.com/gpu": "0"}},
                    "volumeMounts": [
                        {
                            "name": "vllm-env",
                            "mountPath": "/opt/vllm",
                            "readOnly": True,
                        },
                        {
                            "name": "usr-lib",
                            "mountPath": "/usr/lib/x86_64-linux-gnu",
                            "readOnly": True,
                        },
                        {
                            "name": "nvidia-lib",
                            "mountPath": "/usr/local/nvidia",
                            "readOnly": True,
                        },
                        {
                            "name": "host-python",
                            "mountPath": "/host-python",
                            "readOnly": True,
                        },
                        {
                            "name": "host-stdlib",
                            "mountPath": "/host-stdlib",
                            "readOnly": True,
                        },
                        {
                            "name": "host-usr-lib",
                            "mountPath": "/host-usr/lib",
                            "readOnly": True,
                        },
                    ],
                }
            ],
            "volumes": [
                {
                    "name": "vllm-env",
                    "hostPath": {"path": "/opt/vllm", "type": "Directory"},
                },
                {
                    "name": "usr-lib",
                    "hostPath": {
                        "path": "/usr/lib/x86_64-linux-gnu",
                        "type": "Directory",
                    },
                },
                {
                    "name": "nvidia-lib",
                    "hostPath": {
                        "path": "/usr/local/nvidia",
                        "type": "DirectoryOrCreate",
                    },
                },
                {
                    "name": "host-python",
                    "hostPath": {"path": "/usr/bin", "type": "Directory"},
                },
                {
                    "name": "host-stdlib",
                    "hostPath": {"path": "/usr/lib/python3.12", "type": "Directory"},
                },
                {
                    "name": "host-usr-lib",
                    "hostPath": {"path": "/usr/lib", "type": "Directory"},
                },
            ],
        },
    }
    try:
        create_pod_from_manifest(manifest)
    except Exception as e:
        return {"error": f"create probe pod failed: {e}"}
    # 等待探测完成（最多 60s）
    import time

    for _ in range(60):
        time.sleep(2)
        pod = get_pod(pod_name)
        if pod and pod_phase(pod) in ("Succeeded", "Failed"):
            break
    logs = pod_logs(pod_name, container="probe", tail=200)
    try:
        delete_pod(pod_name)
    except Exception:
        pass
    return {"logs": logs}


# ---------------------------------------------------------------------------
# Pod / Job 状态解析
# ---------------------------------------------------------------------------


def pod_phase(pod):
    """返回 Pod 阶段：Pending/Running/Succeeded/Failed/Unknown。"""
    if not pod:
        return "Unknown"
    status = pod.get("status", {})
    return status.get("phase", "Unknown")


def pod_ready(pod):
    """Pod 是否 Ready（Running 且所有容器就绪）。"""
    if pod_phase(pod) != "Running":
        return False
    conditions = pod.get("status", {}).get("conditions", [])
    for c in conditions:
        if c.get("type") == "Ready":
            return c.get("status") == "True"
    return False


def job_status(job):
    """返回 Job 状态：Pending/Running/Complete/Failed。"""
    if not job:
        return "Unknown"
    status = job.get("status", {})
    if status.get("succeeded", 0) > 0:
        return "Complete"
    if status.get("failed", 0) > 0:
        return "Failed"
    active = status.get("active", 0)
    if active > 0:
        return "Running"
    return "Pending"


# ---------------------------------------------------------------------------
# 推理 Pod manifest 生成
# ---------------------------------------------------------------------------


def inference_pod_manifest(
    model_path="/models/Qwen3-0.6B",
    served_model="qwen3-0.6b",
    gpu_memory_utilization=0.15,
    max_model_len=4096,
    port=8000,
    host_models_path="/opt/vllm/vllm_model/Qwen",
    host_vllm_path="/opt/vllm",
    use_trained_model=False,
    trained_model_path="/opt/training-output/merged",
):
    """生成 vLLM 推理 Pod manifest（dict）—— nsenter 方案。

    使用 privileged Pod + nsenter 进入宿主机命名空间，直接运行
    /opt/vllm/bin/python3.12，彻底绕过容器环境缺失问题。

    参数：
    - use_trained_model: 是否使用训练后的模型（默认 False，使用原始模型）
    - trained_model_path: 训练后模型的路径（LoRA 合并后的完整模型）

    注意：
    - 需要 privileged: true（安全性考虑，但节点是单用途 GPU 节点）
    - 需要 hostPID: true 和 hostNetwork: true
    - 模型路径使用宿主机绝对路径
    """
    # 根据 use_trained_model 选择模型路径
    if use_trained_model:
        host_model_abs = trained_model_path
        _log(f"Using trained model: {trained_model_path}")
    else:
        host_model_abs = f"{host_vllm_path}/vllm_model/Qwen/Qwen3-0.6B"
        _log(f"Using base model: {host_model_abs}")

    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": INFERENCE_POD_NAME,
            "labels": {
                "app": "vllm-inference",
                "model": served_model,
                "role": "inference",
                "tidal": "true",
            },
        },
        "spec": {
            "restartPolicy": "Never",
            "hostPID": True,
            "hostNetwork": True,
            "runtimeClassName": "nvidia",
            "nodeSelector": {"kubernetes.io/hostname": NVIDIA_NODE_NAME},
            "containers": [
                {
                    "name": "vllm",
                    "image": "docker.io/library/ubuntu:24.04",
                    "securityContext": {"privileged": True},
                    "command": ["/bin/bash", "-c"],
                    "args": [
                        f"echo '[TIDAL] $(date) Starting inference Pod via nsenter...' && "
                        f"echo '[TIDAL] Checking environment...' && "
                        f"nsenter --target 1 --mount --uts --ipc --net --pid -- "
                        f"/opt/vllm/bin/python3.12 -c \"import vllm, torch; print('vllm:', vllm.__version__, 'torch:', torch.__version__, 'cuda:', torch.cuda.is_available())\" && "
                        f"echo '[TIDAL] Checking GPU...' && "
                        f"nsenter --target 1 --mount --uts --ipc --net --pid -- "
                        f"nvidia-smi --query-gpu=name,memory.total,memory.free --format=csv && "
                        f"echo '[TIDAL] Launching vLLM on port {port}...' && "
                        f"exec nsenter --target 1 --mount --uts --ipc --net --pid -- "
                        f"/opt/vllm/bin/python3.12 -m vllm.entrypoints.openai.api_server "
                        f"--model {host_model_abs} "
                        f"--served-model-name {served_model} "
                        f"--host 0.0.0.0 --port {port} "
                        f"--gpu-memory-utilization {gpu_memory_utilization} "
                        f"--max-model-len {max_model_len} "
                        f"--dtype auto --trust-remote-code --enforce-eager"
                    ],
                    "env": [
                        {"name": "NVIDIA_VISIBLE_DEVICES", "value": GPU_UUID},
                        {
                            "name": "NVIDIA_DRIVER_CAPABILITIES",
                            "value": "compute,utility",
                        },
                    ],
                }
            ],
        },
    }


def training_job_manifest(
    model_path="/models/Qwen3-0.6B",
    output_path="/output",
    scripts_path="/workspace",
    max_steps=10,
    lora_rank=16,
    use_4bit=True,
    host_models_path="/opt/vllm/vllm_model/Qwen",
    host_scripts_path="/opt/training-scripts",
    host_output_path="/opt/training-output",
    host_vllm_path="/opt/vllm",
):
    """生成 GRPO 训练 Job manifest（dict）—— nsenter 方案。

    使用 privileged Job + nsenter 进入宿主机命名空间，直接运行
    /opt/vllm/bin/python3.12 执行训练脚本。

    优势：
    - 与推理 Pod 相同的 nsenter 方案，环境一致
    - 不需要复杂的 hostPath 挂载
    - GPU 直接可见（宿主机命名空间）
    - 不需要 nvidia.com/gpu 资源请求

    注意：
    - 训练脚本路径使用宿主机绝对路径
    - 模型路径使用宿主机绝对路径
    """
    # 宿主机上的绝对路径
    host_model_abs = f"{host_vllm_path}/vllm_model/Qwen/Qwen3-0.6B"
    host_script_abs = f"{host_scripts_path}/grpo_train.py"
    host_output_abs = host_output_path

    # 构建训练命令（通过 nsenter 在宿主机命名空间执行）
    # 使用国内镜像源加速 pip 安装和 HuggingFace 数据集下载
    pip_index = "-i https://pypi.tuna.tsinghua.edu.cn/simple --trusted-host pypi.tuna.tsinghua.edu.cn"
    # 构建训练脚本命令行参数
    train_args = [
        f"--model_path {host_model_abs}",
        f"--output_dir {host_output_abs}",
        "--dataset gsm8k",
        "--num_train_epochs 1",
        f"--max_steps {max_steps}",
        f"--lora_rank {lora_rank}",
    ]
    if use_4bit:
        train_args.append("--use_4bit")
    train_cmd = " ".join(train_args)

    args = [
        f"echo '[TIDAL] $(date) Starting GRPO training via nsenter...'",
        # 补齐训练依赖（节点 vllm 环境可能缺 trl/peft/datasets/accelerate/bitsandbytes）
        f"nsenter --target 1 --mount --uts --ipc --net --pid -- "
        f"/opt/vllm/bin/python3.12 -m pip install --no-cache-dir -q {pip_index} trl peft datasets accelerate bitsandbytes>=0.46.1 || true",
        # 执行训练脚本（设置 HuggingFace 镜像源和离线模式）
        f"exec nsenter --target 1 --mount --uts --ipc --net --pid -- "
        f"env HF_ENDPOINT=https://hf-mirror.com HF_HUB_DISABLE_XET=1 TRANSFORMERS_OFFLINE=0 "
        f"/opt/vllm/bin/python3.12 {host_script_abs} {train_cmd}",
    ]
    command = " && ".join(args)

    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": TRAINING_JOB_NAME,
            "labels": {
                "app": "grpo-training",
                "model": "qwen3-0.6b",
                "role": "training",
                "tidal": "true",
            },
        },
        "spec": {
            "ttlSecondsAfterFinished": 3600,
            "backoffLimit": 2,
            "template": {
                "metadata": {
                    "labels": {
                        "app": "grpo-training",
                        "role": "training",
                        "tidal": "true",
                    }
                },
                "spec": {
                    "restartPolicy": "Never",
                    "hostPID": True,
                    "hostNetwork": True,
                    "runtimeClassName": "nvidia",
                    "nodeSelector": {"kubernetes.io/hostname": NVIDIA_NODE_NAME},
                    "containers": [
                        {
                            "name": "trainer",
                            "image": "docker.io/library/ubuntu:24.04",
                            "securityContext": {"privileged": True},
                            "command": ["/bin/bash", "-c"],
                            "args": [command],
                            "env": [
                                {"name": "NVIDIA_VISIBLE_DEVICES", "value": GPU_UUID},
                                {
                                    "name": "NVIDIA_DRIVER_CAPABILITIES",
                                    "value": "compute,utility",
                                },
                            ],
                        }
                    ],
                },
            },
        },
    }


# ---------------------------------------------------------------------------
# 编排状态机
# ---------------------------------------------------------------------------


class TidalState:
    """潮汐编排状态（线程安全）。"""

    IDLE = "idle"
    DEPLOYING_INFERENCE = "deploying_inference"
    INFERENCE_READY = "inference_ready"
    STOPPING_INFERENCE = "stopping_inference"
    TRAINING = "training"
    TRAINING_DONE = "training_done"
    RESUMING_INFERENCE = "resuming_inference"
    ERROR = "error"

    def __init__(self):
        self._lock = threading.RLock()
        self.state = self.IDLE
        self.message = ""
        self.updated_at = _now_iso()
        self.history = []  # [(timestamp, from_state, to_state, message)]

    def transition(self, new_state, message=""):
        with self._lock:
            old = self.state
            self.state = new_state
            self.message = message
            self.updated_at = _now_iso()
            self.history.append(
                {
                    "time": self.updated_at,
                    "from": old,
                    "to": new_state,
                    "message": message,
                }
            )
            _log(f"{old} -> {new_state}: {message}")

    def snapshot(self):
        with self._lock:
            return {
                "state": self.state,
                "message": self.message,
                "updated_at": self.updated_at,
                "history": self.history[-20:],  # 最近 20 条
            }


# 全局状态（单例）
TIDAL_STATE = TidalState()


# ---------------------------------------------------------------------------
# 编排操作
# ---------------------------------------------------------------------------


def deploy_inference(**kwargs):
    """部署推理 Pod。返回 (ok, message)。"""
    TIDAL_STATE.transition(TidalState.DEPLOYING_INFERENCE, "创建推理 Pod")
    try:
        # 检查 Pod 是否已存在
        existing_pod = get_pod(INFERENCE_POD_NAME)
        if existing_pod:
            phase = pod_phase(existing_pod)
            if phase == "Running":
                TIDAL_STATE.transition(TidalState.INFERENCE_READY, "推理 Pod 已在运行")
                return True, "推理 Pod 已在运行"
            elif phase in ("Pending", "ContainerCreating"):
                TIDAL_STATE.transition(TidalState.INFERENCE_READY, "推理 Pod 正在启动")
                return True, "推理 Pod 正在启动"
            else:
                # Pod 存在但不是 Running 状态，删除后重新创建
                _log(f"Pod {INFERENCE_POD_NAME} 状态为 {phase}，删除后重新创建")
                delete_pod(INFERENCE_POD_NAME)
                time.sleep(2)

        manifest = inference_pod_manifest(**kwargs)
        create_pod_from_manifest(manifest)
        TIDAL_STATE.transition(TidalState.INFERENCE_READY, "推理 Pod 已创建")
        return True, "推理 Pod 已创建"
    except Exception as e:
        TIDAL_STATE.transition(TidalState.ERROR, f"部署失败: {e}")
        return False, str(e)


def stop_inference():
    """停止推理 Pod（释放 GPU）。返回 (ok, message)。"""
    TIDAL_STATE.transition(TidalState.STOPPING_INFERENCE, "删除推理 Pod")
    try:
        delete_pods_by_label(INFERENCE_LABEL)
        TIDAL_STATE.transition(TidalState.IDLE, "推理 Pod 已删除，GPU 已释放")
        return True, "推理 Pod 已删除"
    except Exception as e:
        TIDAL_STATE.transition(TidalState.ERROR, f"停止失败: {e}")
        return False, str(e)


def start_training(**kwargs):
    """启动训练 Job。返回 (ok, message)。"""
    TIDAL_STATE.transition(TidalState.TRAINING, "创建训练 Job")
    try:
        # 先删除已存在的 Job（如果存在）
        try:
            delete_job(TRAINING_JOB_NAME)
            _log(f"Deleted existing job: {TRAINING_JOB_NAME}")
        except:
            pass  # Job 不存在，忽略错误

        # 等待一下确保删除完成
        time.sleep(2)

        manifest = training_job_manifest(**kwargs)
        create_job_from_manifest(manifest)
        return True, "训练 Job 已创建"
    except Exception as e:
        TIDAL_STATE.transition(TidalState.ERROR, f"训练启动失败: {e}")
        return False, str(e)


def get_training_status():
    """查询训练 Job 状态。返回 (status, detail)。"""
    job = get_job(TRAINING_JOB_NAME)
    if not job:
        return "Unknown", "Job 不存在"
    status = job_status(job)
    detail = {
        "succeeded": job.get("status", {}).get("succeeded", 0),
        "failed": job.get("status", {}).get("failed", 0),
        "active": job.get("status", {}).get("active", 0),
    }
    return status, detail


def wait_for_training(timeout_s=1800, poll_interval_s=10):
    """轮询训练 Job 直到完成/失败/超时。返回 (finished, status)。"""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        status, detail = get_training_status()
        if status in ("Complete", "Failed"):
            if status == "Complete":
                TIDAL_STATE.transition(TidalState.TRAINING_DONE, "训练完成")
            else:
                TIDAL_STATE.transition(TidalState.ERROR, "训练失败")
            return True, status
        time.sleep(poll_interval_s)
    TIDAL_STATE.transition(TidalState.ERROR, "训练超时")
    return False, "Timeout"


def resume_inference(use_trained_model=False, **kwargs):
    """恢复推理（重新部署 Pod）。返回 (ok, message)。

    参数：
    - use_trained_model: 是否使用训练后的模型（默认 False）
    """
    TIDAL_STATE.transition(TidalState.RESUMING_INFERENCE, "重新部署推理 Pod")
    try:
        manifest = inference_pod_manifest(use_trained_model=use_trained_model, **kwargs)
        create_pod_from_manifest(manifest)
        model_type = "训练后模型" if use_trained_model else "原始模型"
        TIDAL_STATE.transition(
            TidalState.INFERENCE_READY, f"推理已恢复（{model_type}）"
        )
        return True, f"推理 Pod 已重新部署（{model_type}）"
    except Exception as e:
        TIDAL_STATE.transition(TidalState.ERROR, f"恢复失败: {e}")
        return False, str(e)


def run_full_cycle(max_steps=10, timeout_s=1800, **kwargs):
    """执行完整潮汐周期：部署推理 → 停止 → 训练 → 恢复推理。

    这是手动触发的一键验证入口。返回 (ok, message)。
    """
    _log("开始完整潮汐周期")

    # 1. 部署推理
    ok, msg = deploy_inference(**kwargs)
    if not ok:
        return False, f"部署推理失败: {msg}"

    # 等待推理 Pod Ready（最多 120s）
    _log("等待推理 Pod Ready...")
    for _ in range(24):
        pod = get_pod(INFERENCE_POD_NAME)
        if pod_ready(pod):
            _log("推理 Pod Ready")
            break
        time.sleep(5)
    else:
        _log("推理 Pod 未能在 120s 内 Ready（继续，可能是镜像拉取慢）")

    # 2. 停止推理（释放 GPU）
    ok, msg = stop_inference()
    if not ok:
        return False, f"停止推理失败: {msg}"

    # 3. 启动训练
    ok, msg = start_training(max_steps=max_steps, **kwargs)
    if not ok:
        return False, f"启动训练失败: {msg}"

    # 4. 等待训练完成
    _log("等待训练完成...")
    finished, status = wait_for_training(timeout_s=timeout_s)
    if not finished or status != "Complete":
        return False, f"训练未完成: {status}"

    # 5. 恢复推理（默认使用训练后模型）
    ok, msg = resume_inference(use_trained_model=True, **kwargs)
    if not ok:
        return False, f"恢复推理失败: {msg}"

    _log("完整潮汐周期完成")
    return True, "潮汐周期完成：推理 → 训练 → 推理（使用训练后模型）"


# ---------------------------------------------------------------------------
# 训练指标和评估 API
# ---------------------------------------------------------------------------


def get_training_metrics():
    """读取训练指标（log_history 和 metrics.json）。

    通过 K8s API 从训练输出目录读取文件。

    返回：
    - log_history: 训练过程中的 loss/reward/entropy 历史
    - metrics: 训练汇总指标
    """
    result = {
        "metrics": {},
        "log_history": [],
    }

    # 通过 sidecar API 读取训练输出文件
    # 使用 nsenter 在宿主机上执行 cat 命令
    def read_host_file(filepath):
        """通过 K8s Pod 读取宿主机文件"""
        pod_name = f"read-file-{int(time.time() * 1000)}"
        try:
            # 创建临时 Pod 读取文件
            read_pod = {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": pod_name},
                "spec": {
                    "hostPID": True,
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "reader",
                            "image": "docker.io/library/ubuntu:24.04",
                            "securityContext": {"privileged": True},
                            "command": ["/bin/bash", "-c"],
                            "args": [
                                f"nsenter --target 1 --mount --pid -- cat {filepath}"
                            ],
                        }
                    ],
                },
            }
            create_pod_from_manifest(read_pod)
            _log(f"Created pod {pod_name} to read {filepath}")

            # 等待 Pod 完成（最多 30 秒）
            for i in range(30):
                time.sleep(1)
                pod = get_pod(pod_name)
                if pod:
                    phase = pod.get("status", {}).get("phase")
                    if phase in ("Succeeded", "Failed"):
                        _log(f"Pod {pod_name} finished with phase {phase}")
                        break
                    if i % 5 == 0:
                        _log(f"Waiting for pod {pod_name}, current phase: {phase}")

            # 获取日志（container 名称是 "reader"，增加 tail 参数以获取完整内容）
            logs = pod_logs(
                pod_name, container="reader", tail=10000
            )  # 增加到 10000 行以获取完整文件
            _log(
                f"Got logs from {pod_name}: {len(logs) if logs else 0} bytes, content: {repr(logs[:100]) if logs else 'None'}"
            )

            # 清理 Pod
            try:
                delete_pod(pod_name)
            except Exception as e:
                _log(f"Failed to delete pod {pod_name}: {e}")

            return logs
        except Exception as e:
            _log(f"Failed to read {filepath}: {e}")
            import traceback

            traceback.print_exc()
            return None

    # 读取 metrics.json
    try:
        metrics_content = read_host_file("/opt/training-output/metrics.json")
        if metrics_content:
            result["metrics"] = json.loads(metrics_content)
    except Exception as e:
        _log(f"Failed to parse metrics.json: {e}")

    # 读取 log_history.json
    try:
        log_content = read_host_file("/opt/training-output/log_history.json")
        if log_content:
            # 尝试清理内容（移除可能的日志前缀或后缀）
            # 查找 JSON 数组的开始和结束
            start_idx = log_content.find("[")
            end_idx = log_content.rfind("]")
            if start_idx != -1 and end_idx != -1 and end_idx > start_idx:
                json_str = log_content[start_idx : end_idx + 1]
                try:
                    result["log_history"] = json.loads(json_str)
                except json.JSONDecodeError as e:
                    _log(f"JSON decode error in log_history.json: {e}")
                    _log(f"Content preview: {json_str[:200]}")
            else:
                _log(f"No valid JSON array found in log_history.json")
    except Exception as e:
        _log(f"Failed to parse log_history.json: {e}")

    return result


def get_evaluation_results():
    """读取评估结果（evaluation_report.json）。

    通过 K8s API 从训练输出目录读取文件。

    返回：
    - base_accuracy: 基础模型准确率
    - trained_accuracy: 训练后模型准确率
    - improvement: 提升百分比
    """
    # 通过 sidecar API 读取评估结果文件
    try:
        # 创建临时 Pod 读取文件
        read_pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": f"read-eval-{int(time.time())}"},
            "spec": {
                "hostPID": True,
                "restartPolicy": "Never",
                "containers": [
                    {
                        "name": "reader",
                        "image": "docker.io/library/ubuntu:24.04",
                        "securityContext": {"privileged": True},
                        "command": ["/bin/bash", "-c"],
                        "args": [
                            "nsenter --target 1 --mount --pid -- cat /opt/training-output/evaluation_report.json"
                        ],
                    }
                ],
            },
        }
        create_pod_from_manifest(read_pod)

        # 等待 Pod 完成
        for _ in range(10):
            time.sleep(1)
            pod = get_pod(read_pod["metadata"]["name"])
            if pod and pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
                break

        # 获取日志（增加 tail 参数以获取完整内容）
        logs = pod_logs(read_pod["metadata"]["name"], container="reader", tail=10000)

        # 清理 Pod
        try:
            delete_pod(read_pod["metadata"]["name"])
        except:
            pass

        if logs and logs.strip():
            # 清理日志中的非 JSON 内容（如日志前缀）
            # 查找第一个 { 和最后一个 } 之间的内容
            start_idx = logs.find("{")
            end_idx = logs.rfind("}")
            if start_idx != -1 and end_idx != -1 and end_idx > start_idx:
                json_str = logs[start_idx : end_idx + 1]
                try:
                    return json.loads(json_str)
                except json.JSONDecodeError as e:
                    _log(
                        f"Failed to parse JSON from logs: {e}, content preview: {json_str[:500]}"
                    )
            else:
                _log(f"No valid JSON found in logs: {logs[:500]}")

    except Exception as e:
        _log(f"Failed to read evaluation_report.json: {e}")

    return None


def run_evaluation(max_samples=50):
    """运行模型评估（训练前后对比）。

    参数：
    - max_samples: 评估样本数（默认 50，0=全部）

    返回：(ok, message)
    """
    _log(f"Starting evaluation with {max_samples} samples...")

    # 构建评估命令
    base_model = "/opt/vllm/vllm_model/Qwen/Qwen3-0.6B"
    trained_model = "/opt/training-output/merged"
    output_dir = "/opt/training-output"
    script_path = "/opt/training-scripts/evaluate_gsm8k.py"

    eval_cmd = (
        f"nsenter --target 1 --mount --uts --ipc --net --pid -- "
        f"env HF_ENDPOINT=https://hf-mirror.com HF_HUB_DISABLE_XET=1 "
        f"/opt/vllm/bin/python3.12 {script_path} "
        f"--base_model {base_model} "
        f"--trained_model {trained_model} "
        f"--output_dir {output_dir} "
        f"--max_samples {max_samples}"
    )

    # 创建评估 Pod
    eval_pod = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": "evaluate-gsm8k",
            "labels": {
                "app": "model-evaluation",
                "role": "evaluation",
                "tidal": "true",
            },
        },
        "spec": {
            "restartPolicy": "Never",
            "hostPID": True,
            "hostNetwork": True,
            "runtimeClassName": "nvidia",
            "nodeSelector": {"kubernetes.io/hostname": NVIDIA_NODE_NAME},
            "containers": [
                {
                    "name": "evaluator",
                    "image": "docker.io/library/ubuntu:24.04",
                    "securityContext": {"privileged": True},
                    "command": ["/bin/bash", "-c"],
                    "args": [eval_cmd],
                    "env": [
                        {"name": "NVIDIA_VISIBLE_DEVICES", "value": GPU_UUID},
                        {
                            "name": "NVIDIA_DRIVER_CAPABILITIES",
                            "value": "compute,utility",
                        },
                    ],
                }
            ],
        },
    }

    try:
        create_pod_from_manifest(eval_pod)
        _log("Evaluation Pod created")
        return True, "评估任务已启动"
    except Exception as e:
        _log(f"Failed to create evaluation Pod: {e}")
        return False, str(e)


# ---------------------------------------------------------------------------
# 状态查询 API（供 server.py 调用）
# ---------------------------------------------------------------------------


def tidal_status():
    """返回当前潮汐编排状态（含 Pod/Job 实时状态）。"""
    snap = TIDAL_STATE.snapshot()

    # 实时 Pod 状态
    pods = list_pods(INFERENCE_LABEL)
    inference_pod = pods[0] if pods else None

    # 实时 Job 状态
    job = get_job(TRAINING_JOB_NAME)
    job_status_str = job_status(job) if job else None

    # 自动状态更新：如果当前状态是 training，但 Job 已完成，更新状态机
    current_state = snap.get("state")
    if current_state == TidalState.TRAINING and job_status_str == "Complete":
        TIDAL_STATE.transition(TidalState.TRAINING_DONE, "训练完成")
        snap = TIDAL_STATE.snapshot()  # 重新获取快照
    elif current_state == TidalState.TRAINING and job_status_str == "Failed":
        TIDAL_STATE.transition(TidalState.ERROR, "训练失败")
        snap = TIDAL_STATE.snapshot()  # 重新获取快照

    snap["inference_pod"] = (
        {
            "name": INFERENCE_POD_NAME,
            "phase": pod_phase(inference_pod),
            "ready": pod_ready(inference_pod),
        }
        if inference_pod
        else None
    )

    snap["training_job"] = (
        {
            "name": TRAINING_JOB_NAME,
            "status": job_status_str,
        }
        if job
        else None
    )

    return snap
