# nsenter 方案：潮汐推理 Pod 实现文档

## 概述

**日期**: 2026-12-10  
**状态**: ✅ 已验证成功  
**节点**: <NODE_NAME> (<NODE_IP>)  
**GPU**: NVIDIA RTX PRO 6000 Blackwell Max-Q Workstation Edition (97887 MiB)

## 问题背景

在 K3s 集群中运行 vLLM 推理 Pod 时，遇到了严重的容器环境问题：

1. **venv 符号链接问题**: `/opt/vllm` 是 symlink 型 venv，依赖 `/usr/bin/python3`，但容器内没有这个路径
2. **库文件缺失**: 容器缺少 `libc_nonshared.a`、`libcuda.so.1` 等关键库
3. **编译器环境问题**: Triton JIT 编译需要 gcc、cc1、ninja 等工具链
4. **网络限制**: 节点无法访问 docker.io，无法拉取官方 vllm/vllm-openai 镜像

## 解决方案：nsenter

### 核心思路

使用 **privileged Pod + nsenter** 进入宿主机命名空间，直接运行宿主机的 `/opt/vllm/bin/python3.12`，彻底绕过容器环境缺失问题。

### 优势

| 特性 | 说明 |
|------|------|
| **环境一致性** | 使用宿主机的完整 Python 环境，包括所有依赖库 |
| **无需镜像拉取** | 不需要 vllm/vllm-openai 镜像（节点无法访问 docker.io） |
| **GPU 直接可见** | nsenter 进入宿主机命名空间，GPU 设备直接可用 |
| **无资源请求** | 不需要 `nvidia.com/gpu` 资源请求（HAMi 调度器兼容） |
| **K8s 管理** | 仍然通过 K8s API 管理生命周期，保持编排能力 |

### 实现细节

#### Pod Manifest 关键配置

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: vllm-qwen3-06b
  labels:
    app: vllm-inference
    role: inference
    tidal: "true"
spec:
  restartPolicy: Never
  hostPID: true          # 关键：允许访问宿主机 PID 命名空间
  hostNetwork: true      # 关键：使用宿主机网络栈
  runtimeClassName: nvidia
  nodeSelector:
    kubernetes.io/hostname: <NODE_NAME>
  containers:
  - name: vllm
    image: docker.io/library/ubuntu:24.04
    securityContext:
      privileged: true   # 关键：需要特权模式才能 nsenter
    command: ["/bin/bash", "-c"]
    args:
      - |
        exec nsenter --target 1 --mount --uts --ipc --net --pid -- \
          /opt/vllm/bin/python3.12 -m vllm.entrypoints.openai.api_server \
          --model /opt/vllm/vllm_model/Qwen/Qwen3-0.6B \
          --served-model-name qwen3-0.6b \
          --host 0.0.0.0 --port 8000 \
          --gpu-memory-utilization 0.15 \
          --max-model-len 4096 \
          --dtype auto --trust-remote-code --enforce-eager
```

#### nsenter 参数说明

- `--target 1`: 进入 PID 1（init 进程）的命名空间
- `--mount`: 挂载命名空间
- `--uts`: UTS 命名空间（hostname, domainname）
- `--ipc`: IPC 命名空间
- `--net`: 网络命名空间
- `--pid`: PID 命名空间

### 环境准备

在首次运行前，需要在宿主机上完成以下准备：

#### 1. 安装 ninja 构建工具

```bash
# 通过 nsenter Pod 安装
nsenter --target 1 --mount --pid -- apt-get update -qq
nsenter --target 1 --mount --pid -- apt-get install -y -qq ninja-build
```

#### 2. 修复 libcuda.so.1 符号链接

```bash
# 检查并修复符号链接
ACTUAL=$(find /usr/lib/x86_64-linux-gnu -name "libcuda.so.*" -type f | head -1)
ln -sf "$ACTUAL" /usr/lib/x86_64-linux-gnu/libcuda.so.1
```

#### 3. 验证环境

```bash
nsenter --target 1 --mount --pid -- /opt/vllm/bin/python3.12 -c "
import vllm, torch
print('vllm:', vllm.__version__)
print('torch:', torch.__version__)
print('cuda:', torch.cuda.is_available())
"
```

## 验证结果

### Pod 状态

```bash
$ kubectl get pods -l app=vllm-inference
NAME             READY   STATUS    RESTARTS   AGE     IP                NODE
vllm-qwen3-06b   1/1     Running   0          3m36s   <NODE_IP>   <NODE_NAME>
```

### API 测试

```bash
# 模型列表
$ curl -s http://<NODE_IP>:8000/v1/models | jq '.data[0].id'
"qwen3-0.6b"

# 推理测试
$ curl -s http://<NODE_IP>:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"qwen3-0.6b","messages":[{"role":"user","content":"Say hi"}],"max_tokens":30}'

# 响应
{
  "id": "chatcmpl-ae3fd12ddb501a15",
  "object": "chat.completion",
  "model": "qwen3-0.6b",
  "choices": [{
    "message": {
      "role": "assistant",
      "content": "Okay, the user just said \"Say hi.\"..."
    }
  }],
  "usage": {
    "prompt_tokens": 10,
    "completion_tokens": 30,
    "total_tokens": 40
  }
}
```

### 性能指标

从 vLLM 日志可以看到：

```
Engine 000: Avg prompt throughput: 2.8 tokens/s, 
Avg generation throughput: 20.0 tokens/s, 
Running: 0 reqs, Waiting: 0 reqs, Finished: 2 reqs, 
GPU KV cache usage: 0.0%, Prefix cache hit rate: 0.0%
```

## 与潮汐编排的集成

### tidal_orchestrator.py 更新

已更新 `inference_pod_manifest()` 和 `training_job_manifest()` 函数，使用 nsenter 方案：

- **推理 Pod**: `console/tidal_orchestrator.py:270-343`
- **训练 Job**: `console/tidal_orchestrator.py:346-437`

### 潮汐流程

1. **部署推理**: `deploy_inference()` → 创建 nsenter Pod
2. **停止推理**: `stop_inference()` → 删除 Pod（释放 GPU）
3. **启动训练**: `start_training()` → 创建 nsenter Job
4. **等待训练**: `wait_training()` → 轮询 Job 状态
5. **恢复推理**: `resume_inference()` → 重新创建 Pod

## 注意事项

### 安全性

- **特权模式**: 需要 `privileged: true`，这在生产环境中需要考虑安全策略
- **适用场景**: 适合单用途 GPU 节点或受信任的内部环境
- **替代方案**: 对于多租户环境，考虑使用官方 vllm/vllm-openai 镜像（需要解决镜像拉取问题）

### 资源管理

- **GPU 内存**: 使用 `--gpu-memory-utilization 0.15` 限制显存使用（15%）
- **端口冲突**: 推理服务使用 port 8000，避免与现有 11434 服务冲突
- **并发请求**: 通过 `--max-num-seqs` 控制并发请求数

### 依赖管理

- **Python 环境**: 使用宿主机 `/opt/vllm` 虚拟环境
- **训练依赖**: 训练 Job 会自动安装 `trl peft datasets accelerate`
- **构建工具**: 需要预先安装 `ninja-build` 用于 FlashInfer JIT 编译

## 故障排除

### 常见问题

1. **EngineCore 初始化失败**
   - 检查 `ninja` 是否安装：`nsenter --target 1 --mount --pid -- ninja --version`
   - 检查 libcuda.so.1 符号链接：`ls -la /usr/lib/x86_64-linux-gnu/libcuda.so.1`

2. **GPU 不可见**
   - 检查 `NVIDIA_VISIBLE_DEVICES` 环境变量
   - 验证 GPU UUID：`nsenter --target 1 --mount --pid -- nvidia-smi -L`

3. **端口冲突**
   - 检查端口占用：`nsenter --target 1 --mount --pid -- ss -tlnp | grep :8000`
   - 修改 Pod manifest 中的 `--port` 参数

### 日志查看

```bash
# 查看 Pod 日志
kubectl logs vllm-qwen3-06b -f

# 查看最近 100 行
kubectl logs vllm-qwen3-06b --tail=100

# 查看特定容器日志
kubectl logs vllm-qwen3-06b -c vllm
```

## 总结

nsenter 方案成功解决了容器环境缺失问题，使 vLLM 推理 Pod 能够在 K3s 集群中正常运行。该方案：

- ✅ 无需拉取官方镜像（解决网络限制）
- ✅ 使用宿主机完整环境（避免符号链接和库文件问题）
- ✅ 保持 K8s 编排能力（潮汐调度正常工作）
- ✅ 已验证推理服务正常运行（API 响应正常，性能指标良好）

下一步是实现完整的端到端潮汐流程验证：推理 → 训练 → 恢复推理。