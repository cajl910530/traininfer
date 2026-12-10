# 潮汐推理平台验证方案

## 一、nsenter 方案可靠性验证

### 1.1 环境一致性验证

```bash
# 验证宿主机环境可访问性
# kubeconfig 路径为读者自己的集群配置；默认使用 $HOME/.kube/config
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}

# 创建验证 Pod
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: env-verify
  namespace: default
spec:
  restartPolicy: Never
  hostPID: true
  hostNetwork: true
  runtimeClassName: nvidia
  nodeSelector:
    kubernetes.io/hostname: <NODE_NAME>
  containers:
  - name: verify
    image: docker.io/library/ubuntu:24.04
    securityContext:
      privileged: true
    command: ["/bin/bash", "-c"]
    args:
      - |
        echo "=== 1. Python 环境验证 ==="
        nsenter --target 1 --mount --pid -- /opt/vllm/bin/python3.12 --version
        
        echo -e "\n=== 2. vLLM 版本验证 ==="
        nsenter --target 1 --mount --pid -- /opt/vllm/bin/python3.12 -c "import vllm; print('vllm:', vllm.__version__)"
        
        echo -e "\n=== 3. PyTorch CUDA 验证 ==="
        nsenter --target 1 --mount --pid -- /opt/vllm/bin/python3.12 -c "
import torch
print('torch:', torch.__version__)
print('cuda available:', torch.cuda.is_available())
print('device count:', torch.cuda.device_count())
print('device name:', torch.cuda.get_device_name(0) if torch.cuda.is_available() else 'N/A')
"
        
        echo -e "\n=== 4. GPU 状态验证 ==="
        nsenter --target 1 --mount --pid -- nvidia-smi --query-gpu=name,memory.total,memory.free,utilization.gpu --format=csv
        
        echo -e "\n=== 5. 关键库文件验证 ==="
        nsenter --target 1 --mount --pid -- ls -lh /usr/lib/x86_64-linux-gnu/libcuda.so* 2>/dev/null | head -5
        nsenter --target 1 --mount --pid -- ls -lh /usr/lib/x86_64-linux-gnu/libc_nonshared.a 2>/dev/null || echo "libc_nonshared.a not found (may be ok)"
        
        echo -e "\n=== 6. 构建工具验证 ==="
        nsenter --target 1 --mount --pid -- which ninja
        nsenter --target 1 --mount --pid -- ninja --version
        
        echo -e "\n=== 验证完成 ==="
EOF

# 查看结果
sleep 20
kubectl logs env-verify
kubectl delete pod env-verify
```

**预期输出**：
- Python 3.12.3
- vllm: 0.35.0rc1.dev589+g650396c3f
- torch: 2.14.0+cu130, cuda: True, devices: 1
- GPU: NVIDIA RTX PRO 6000 Blackwell, 97887 MiB
- ninja: 1.11.1

### 1.2 网络连通性验证

```bash
# 验证推理 API 可达性
echo "=== 1. 健康检查 ==="
curl -s -o /dev/null -w "%{http_code}" http://<NODE_IP>:8000/health
echo ""

echo -e "\n=== 2. 模型列表 ==="
curl -s http://<NODE_IP>:8000/v1/models | python3 -m json.tool | grep -E '"id"|"max_model_len"'

echo -e "\n=== 3. 推理测试（多次） ==="
for i in 1 2 3; do
  echo "Test $i:"
  curl -s -X POST http://<NODE_IP>:8000/v1/chat/completions \
    -H "Content-Type: application/json" \
    -d '{"model":"qwen3-0.6b","messages":[{"role":"user","content":"What is 2+2?"}],"max_tokens":20}' \
    | python3 -c "import sys,json; d=json.load(sys.stdin); print('  Response:', d['choices'][0]['message']['content'][:50] if d.get('choices') else 'ERROR')"
  sleep 2
done

echo -e "\n=== 4. 并发测试 ==="
# 发送 5 个并发请求
for i in {1..5}; do
  curl -s -X POST http://<NODE_IP>:8000/v1/chat/completions \
    -H "Content-Type: application/json" \
    -d '{"model":"qwen3-0.6b","messages":[{"role":"user","content":"Count: '$i'"}],"max_tokens":10}' &
done
wait
echo "Concurrent requests completed"
```

### 1.3 资源隔离验证

```bash
# 验证显存使用限制
# kubeconfig 路径为读者自己的集群配置；默认使用 $HOME/.kube/config
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}

# 检查 GPU 显存使用
kubectl apply -f - <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: gpu-check
  namespace: default
spec:
  restartPolicy: Never
  hostPID: true
  runtimeClassName: nvidia
  nodeSelector:
    kubernetes.io/hostname: <NODE_NAME>
  containers:
  - name: check
    image: docker.io/library/ubuntu:24.04
    securityContext:
      privileged: true
    command: ["/bin/bash", "-c"]
    args:
      - |
        echo "=== GPU 显存使用详情 ==="
        nsenter --target 1 --mount --pid -- nvidia-smi --query-compute-apps=pid,name,used_memory --format=csv
        
        echo -e "\n=== 进程详情 ==="
        nsenter --target 1 --mount --pid -- ps aux | grep -E "vllm|EngineCore" | grep -v grep
        
        echo -e "\n=== 端口监听 ==="
        nsenter --target 1 --mount --pid -- ss -tlnp | grep -E "8000|11434"
EOF

sleep 15
kubectl logs gpu-check
kubectl delete pod gpu-check
```

**预期结果**：
- Qwen3-0.6B 使用 ~15% 显存（~14GB）
- 现有 Qwen4-35B-A3B-FP8 服务不受影响（port 11434）
- 新服务监听 port 8000

## 二、端到端潮汐流程验证

### 2.1 完整流程测试脚本

```bash
#!/bin/bash
# tidal-e2e-test.sh
# 端到端潮汐流程验证

set -e

# kubeconfig 路径为读者自己的集群配置；默认使用 $HOME/.kube/config
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}
NODE="<NODE_NAME>"
INFERENCE_POD="vllm-qwen3-06b"
TRAINING_JOB="grpo-train-qwen3-06b"

echo "========================================="
echo "  潮汐流程端到端测试"
echo "========================================="
echo ""

# Step 1: 检查当前推理状态
echo "📍 Step 1: 检查推理服务状态"
kubectl get pod $INFERENCE_POD -o wide 2>&1 || echo "推理 Pod 不存在"
echo ""

# Step 2: 测试推理 API
echo "📍 Step 2: 测试推理 API"
if curl -s -f http://<NODE_IP>:8000/health > /dev/null; then
    echo "✓ 推理服务正常"
    curl -s -X POST http://<NODE_IP>:8000/v1/chat/completions \
      -H "Content-Type: application/json" \
      -d '{"model":"qwen3-0.6b","messages":[{"role":"user","content":"Pre-training test"}],"max_tokens":20}' \
      | python3 -c "import sys,json; d=json.load(sys.stdin); print('  ✓ 推理响应:', d['choices'][0]['message']['content'][:50])" 2>/dev/null || echo "  ✗ 推理失败"
else
    echo "✗ 推理服务未响应"
    exit 1
fi
echo ""

# Step 3: 停止推理服务
echo "📍 Step 3: 停止推理服务（释放 GPU）"
kubectl delete pod $INFERENCE_POD --ignore-not-found
echo "等待 Pod 终止..."
sleep 10
kubectl get pod $INFERENCE_POD 2>&1 | grep -q "NotFound" && echo "✓ 推理 Pod 已删除" || echo "✗ 删除失败"
echo ""

# Step 4: 验证 GPU 已释放
echo "📍 Step 4: 验证 GPU 释放"
sleep 5
kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: gpu-release-check
  namespace: default
spec:
  restartPolicy: Never
  hostPID: true
  runtimeClassName: nvidia
  nodeSelector:
    kubernetes.io/hostname: $NODE
  containers:
  - name: check
    image: docker.io/library/ubuntu:24.04
    securityContext:
      privileged: true
    command: ["/bin/bash", "-c"]
    args:
      - |
        echo "GPU 显存使用:"
        nsenter --target 1 --mount --pid -- nvidia-smi --query-gpu=memory.used,memory.free --format=csv
        echo ""
        echo "vLLM 进程:"
        nsenter --target 1 --mount --pid -- ps aux | grep -E "vllm.*8000" | grep -v grep || echo "无 Qwen3-0.6B 进程（正确）"
EOF

sleep 15
kubectl logs gpu-release-check
kubectl delete pod gpu-release-check
echo ""

# Step 5: 启动训练任务
echo "📍 Step 5: 启动 GRPO 训练任务"
# 这里使用 tidal_orchestrator.py 中的 training_job_manifest()
# 为了测试，我们创建一个简化的训练 Job
kubectl apply -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $TRAINING_JOB
  namespace: default
  labels:
    app: grpo-training
    role: training
    tidal: "true"
spec:
  ttlSecondsAfterFinished: 3600
  backoffLimit: 2
  template:
    metadata:
      labels:
        app: grpo-training
        role: training
    spec:
      restartPolicy: Never
      hostPID: true
      hostNetwork: true
      runtimeClassName: nvidia
      nodeSelector:
        kubernetes.io/hostname: $NODE
      containers:
      - name: trainer
        image: docker.io/library/ubuntu:24.04
        securityContext:
          privileged: true
        command: ["/bin/bash", "-c"]
        args:
          - |
            echo "[TRAINING] Starting GRPO training..."
            echo "[TRAINING] Installing dependencies..."
            nsenter --target 1 --mount --pid -- /opt/vllm/bin/python3.12 -m pip install -q trl peft datasets accelerate || true
            echo "[TRAINING] Running training script..."
            # 简化测试：只运行几个 step
            nsenter --target 1 --mount --pid -- /opt/vllm/bin/python3.12 /opt/training-scripts/grpo_train.py \
              --model_path /opt/vllm/vllm_model/Qwen/Qwen3-0.6B \
              --output_dir /opt/training-output \
              --dataset gsm8k \
              --max_steps 5 \
              --lora_rank 16
            echo "[TRAINING] Training completed"
EOF

echo "等待训练任务启动..."
sleep 20
kubectl get job $TRAINING_JOB 2>&1
echo ""

# Step 6: 监控训练进度
echo "📍 Step 6: 监控训练进度（等待完成）"
echo "这可能需要几分钟..."
TIMEOUT=600
ELAPSED=0
while [ $ELAPSED -lt $TIMEOUT ]; do
    STATUS=$(kubectl get job $TRAINING_JOB -o jsonpath='{.status.conditions[?(@.type=="Complete")].status}' 2>/dev/null || echo "")
    if [ "$STATUS" == "True" ]; then
        echo "✓ 训练完成"
        break
    fi
    
    ACTIVE=$(kubectl get job $TRAINING_JOB -o jsonpath='{.status.active}' 2>/dev/null || echo "0")
    SUCCEEDED=$(kubectl get job $TRAINING_JOB -o jsonpath='{.status.succeeded}' 2>/dev/null || echo "0")
    FAILED=$(kubectl get job $TRAINING_JOB -o jsonpath='{.status.failed}' 2>/dev/null || echo "0")
    
    echo "  [$ELAPSED s] Active: $ACTIVE, Succeeded: $SUCCEEDED, Failed: $FAILED"
    
    if [ "$FAILED" -gt 0 ]; then
        echo "✗ 训练失败"
        kubectl logs job/$TRAINING_JOB --tail=50
        exit 1
    fi
    
    sleep 30
    ELAPSED=$((ELAPSED + 30))
done

if [ $ELAPSED -ge $TIMEOUT ]; then
    echo "✗ 训练超时"
    exit 1
fi
echo ""

# Step 7: 恢复推理服务
echo "📍 Step 7: 恢复推理服务"
kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $INFERENCE_POD
  namespace: default
  labels:
    app: vllm-inference
    model: qwen3-0.6b
    role: inference
    tidal: "true"
spec:
  restartPolicy: Never
  hostPID: true
  hostNetwork: true
  runtimeClassName: nvidia
  nodeSelector:
    kubernetes.io/hostname: $NODE
  containers:
  - name: vllm
    image: docker.io/library/ubuntu:24.04
    securityContext:
      privileged: true
    command: ["/bin/bash", "-c"]
    args:
      - |
        echo "[TIDAL] Restarting inference after training..."
        exec nsenter --target 1 --mount --uts --ipc --net --pid -- /opt/vllm/bin/python3.12 -m vllm.entrypoints.openai.api_server \
          --model /opt/vllm/vllm_model/Qwen/Qwen3-0.6B \
          --served-model-name qwen3-0.6b \
          --host 0.0.0.0 --port 8000 \
          --gpu-memory-utilization 0.15 \
          --max-model-len 4096 \
          --dtype auto --trust-remote-code --enforce-eager
EOF

echo "等待推理服务启动..."
sleep 40

# Step 8: 验证恢复后的推理服务
echo "📍 Step 8: 验证恢复后的推理服务"
kubectl get pod $INFERENCE_POD -o wide 2>&1
echo ""

if curl -s -f http://<NODE_IP>:8000/health > /dev/null; then
    echo "✓ 推理服务已恢复"
    curl -s -X POST http://<NODE_IP>:8000/v1/chat/completions \
      -H "Content-Type: application/json" \
      -d '{"model":"qwen3-0.6b","messages":[{"role":"user","content":"Post-training test"}],"max_tokens":20}' \
      | python3 -c "import sys,json; d=json.load(sys.stdin); print('  ✓ 推理响应:', d['choices'][0]['message']['content'][:50])" 2>/dev/null || echo "  ✗ 推理失败"
else
    echo "✗ 推理服务未恢复"
    kubectl logs $INFERENCE_POD --tail=30
    exit 1
fi
echo ""

echo "========================================="
echo "  ✓ 潮汐流程端到端测试完成"
echo "========================================="
```

### 2.2 使用 tidal_orchestrator.py 测试

```python
#!/usr/bin/env python3
"""
test_tidal_orchestrator.py
测试潮汐编排器的完整流程
"""

import os
import sys
import time
from pathlib import Path

REPO_ROOT = Path(os.environ.get("TRAININFER_ROOT", Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(REPO_ROOT / "console"))

from tidal_orchestrator import (
    inference_pod_manifest,
    training_job_manifest,
    create_pod_from_manifest,
    delete_pod,
    get_pod,
    create_job_from_manifest,
    get_job,
    delete_job,
    pod_logs,
    job_logs,
)

def test_full_tidal_cycle():
    """测试完整潮汐周期"""
    
    print("=" * 60)
    print("潮汐编排器端到端测试")
    print("=" * 60)
    
    # Step 1: 部署推理
    print("\n📍 Step 1: 部署推理服务")
    manifest = inference_pod_manifest()
    try:
        pod = create_pod_from_manifest(manifest)
        print(f"✓ 推理 Pod 创建成功: {pod['metadata']['name']}")
    except Exception as e:
        print(f"✗ 创建失败: {e}")
        return False
    
    # 等待 Pod 就绪
    print("等待 Pod 就绪...")
    for i in range(60):
        pod = get_pod("vllm-qwen3-06b")
        if pod and pod.get('status', {}).get('phase') == 'Running':
            print(f"✓ Pod 已运行 ({i*2}s)")
            break
        time.sleep(2)
    else:
        print("✗ Pod 启动超时")
        return False
    
    # Step 2: 停止推理
    print("\n📍 Step 2: 停止推理服务")
    try:
        delete_pod("vllm-qwen3-06b")
        print("✓ 推理 Pod 已删除")
    except Exception as e:
        print(f"✗ 删除失败: {e}")
        return False
    
    time.sleep(10)
    
    # Step 3: 启动训练
    print("\n📍 Step 3: 启动训练任务")
    train_manifest = training_job_manifest()
    try:
        job = create_job_from_manifest(train_manifest)
        print(f"✓ 训练 Job 创建成功: {job['metadata']['name']}")
    except Exception as e:
        print(f"✗ 创建失败: {e}")
        return False
    
    # Step 4: 等待训练完成
    print("\n📍 Step 4: 等待训练完成")
    print("这可能需要几分钟...")
    for i in range(120):
        job = get_job("grpo-train-qwen3-06b")
        if not job:
            print("✗ Job 不存在")
            return False
        
        status = job.get('status', {})
        if status.get('succeeded', 0) > 0:
            print(f"✓ 训练完成 ({i*5}s)")
            break
        if status.get('failed', 0) > 0:
            print("✗ 训练失败")
            print(job_logs("grpo-train-qwen3-06b", tail=50))
            return False
        
        active = status.get('active', 0)
        print(f"  [{i*5}s] Active: {active}")
        time.sleep(5)
    else:
        print("✗ 训练超时")
        return False
    
    # Step 5: 恢复推理
    print("\n📍 Step 5: 恢复推理服务")
    manifest = inference_pod_manifest()
    try:
        pod = create_pod_from_manifest(manifest)
        print(f"✓ 推理 Pod 重新创建: {pod['metadata']['name']}")
    except Exception as e:
        print(f"✗ 创建失败: {e}")
        return False
    
    # 等待 Pod 就绪
    print("等待 Pod 就绪...")
    for i in range(60):
        pod = get_pod("vllm-qwen3-06b")
        if pod and pod.get('status', {}).get('phase') == 'Running':
            print(f"✓ Pod 已运行 ({i*2}s)")
            break
        time.sleep(2)
    else:
        print("✗ Pod 启动超时")
        return False
    
    print("\n" + "=" * 60)
    print("✓ 潮汐编排器端到端测试完成")
    print("=" * 60)
    return True

if __name__ == "__main__":
    success = test_full_tidal_cycle()
    sys.exit(0 if success else 1)
```

## 三、性能基准测试

### 3.1 推理性能测试

```bash
#!/bin/bash
# benchmark_inference.sh

echo "=== 推理性能基准测试 ==="
echo ""

# 测试不同长度的 prompt
declare -a PROMPTS=(
    "Hi"
    "What is machine learning?"
    "Explain the theory of relativity in detail"
    "Write a long essay about artificial intelligence and its impact on society"
)

for i in "${!PROMPTS[@]}"; do
    PROMPT="${PROMPTS[$i]}"
    echo "Test $((i+1)): ${PROMPT:0:50}..."
    
    START=$(date +%s%N)
    RESPONSE=$(curl -s -X POST http://<NODE_IP>:8000/v1/chat/completions \
      -H "Content-Type: application/json" \
      -d "{\"model\":\"qwen3-0.6b\",\"messages\":[{\"role\":\"user\",\"content\":\"$PROMPT\"}],\"max_tokens\":100}")
    END=$(date +%s%N)
    
    ELAPSED=$((($END - $START) / 1000000))
    
    TOKENS=$(echo "$RESPONSE" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('usage',{}).get('completion_tokens',0))" 2>/dev/null || echo "0")
    
    if [ "$TOKENS" -gt 0 ]; then
        TPS=$(python3 -c "print(f'{$TOKENS / ($ELAPSED / 1000):.2f}')")
        echo "  ✓ ${TOKENS} tokens in ${ELAPSED}ms (${TPS} tokens/s)"
    else
        echo "  ✗ 推理失败"
    fi
    echo ""
done
```

### 3.2 并发性能测试

```bash
#!/bin/bash
# benchmark_concurrent.sh

CONCURRENCY=5
TOTAL_REQUESTS=20

echo "=== 并发性能测试 ==="
echo "并发数: $CONCURRENCY"
echo "总请求数: $TOTAL_REQUESTS"
echo ""

START_TIME=$(date +%s)

for ((i=0; i<TOTAL_REQUESTS; i+=CONCURRENCY)); do
    for ((j=0; j<CONCURRENCY; j++)); do
        curl -s -X POST http://<NODE_IP>:8000/v1/chat/completions \
          -H "Content-Type: application/json" \
          -d '{"model":"qwen3-0.6b","messages":[{"role":"user","content":"Test '$((i+j))'"}],"max_tokens":50}' \
          -o /dev/null -w "%{http_code} " &
    done
    wait
done

END_TIME=$(date +%s)
TOTAL_TIME=$((END_TIME - START_TIME))

echo ""
echo "总耗时: ${TOTAL_TIME}s"
echo "平均吞吐量: $(python3 -c "print(f'{$TOTAL_REQUESTS / $TOTAL_TIME:.2f}')") req/s"
```

## 四、监控与告警

### 4.1 资源监控脚本

```bash
#!/bin/bash
# monitor_resources.sh

# kubeconfig 路径为读者自己的集群配置；默认使用 $HOME/.kube/config
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}

echo "=== 资源监控 ==="
echo "时间: $(date)"
echo ""

echo "Pod 状态:"
kubectl get pods -l tidal=true -o wide
echo ""

echo "GPU 使用:"
kubectl apply -f - <<EOF | kubectl logs -f -
apiVersion: v1
kind: Pod
metadata:
  name: gpu-monitor
  namespace: default
spec:
  restartPolicy: Never
  hostPID: true
  runtimeClassName: nvidia
  nodeSelector:
    kubernetes.io/hostname: <NODE_NAME>
  containers:
  - name: monitor
    image: docker.io/library/ubuntu:24.04
    securityContext:
      privileged: true
    command: ["/bin/bash", "-c"]
    args:
      - |
        while true; do
          echo "$(date): $(nsenter --target 1 --mount --pid -- nvidia-smi --query-gpu=memory.used,utilization.gpu --format=csv,noheader,nounits)"
          sleep 10
        done
EOF
```

## 五、故障恢复测试

### 5.1 Pod 崩溃恢复

```bash
# 模拟 Pod 崩溃
kubectl delete pod vllm-qwen3-06b --force --grace-period=0

# 检查是否自动重启（如果使用 Deployment）
# 或手动重新创建（如果使用 Pod）
```

### 5.2 节点故障转移

```bash
# 如果有多个节点，测试节点故障时的转移
# 如果只有单个 GPU 节点，此测试不适用（需多节点集群）
```

## 六、验证清单

- [ ] 环境一致性验证通过
- [ ] 网络连通性验证通过
- [ ] 资源隔离验证通过
- [ ] 端到端潮汐流程测试通过
- [ ] 推理性能基准测试完成
- [ ] 并发性能测试完成
- [ ] 监控脚本部署完成
- [ ] 故障恢复测试完成

## 七、总结

完成所有验证后，潮汐推理平台应该：

1. ✅ 稳定运行推理服务
2. ✅ 能够无缝切换到训练模式
3. ✅ 训练完成后自动恢复推理
4. ✅ 性能满足预期要求
5. ✅ 具备完整的监控和告警能力