# 平台 API 验证指南

## 概述

本文档说明如何通过**平台 API**（而非独立脚本）验证潮汐推理平台的功能。

## 平台 API 端点

### 潮汐状态查询

```bash
# 查询当前潮汐状态
curl http://127.0.0.1:8080/api/tidal/status
```

**响应示例**：
```json
{
  "state": "idle",
  "message": "",
  "updated_at": "2026-12-10T06:27:12.199755+00:00",
  "history": [],
  "inference_pod": {
    "name": "vllm-qwen3-06b",
    "phase": "Running",
    "ready": true
  },
  "training_job": null
}
```

### 一键完整潮汐周期

```bash
# 触发完整潮汐周期：部署推理 → 停止 → 训练 → 恢复推理
curl -X POST http://127.0.0.1:8080/api/tidal/orchestrate \
  -H "Content-Type: application/json" \
  -d '{"max_steps": 10, "timeout_s": 1800}'
```

**响应**：
```json
{
  "accepted": true,
  "message": "潮汐周期已启动（后台执行）"
}
```

### 分步操作

#### 1. 部署推理

```bash
curl -X POST http://127.0.0.1:8080/api/tidal/inference/deploy \
  -H "Content-Type: application/json" \
  -d '{
    "served_model": "qwen3-0.6b",
    "gpu_memory_utilization": 0.15,
    "max_model_len": 4096,
    "port": 8000
  }'
```

#### 2. 停止推理

```bash
curl -X POST http://127.0.0.1:8080/api/tidal/inference/stop
```

#### 3. 启动训练

```bash
curl -X POST http://127.0.0.1:8080/api/tidal/training/start \
  -H "Content-Type: application/json" \
  -d '{
    "max_steps": 10,
    "lora_rank": 16,
    "use_4bit": true
  }'
```

#### 4. 查询训练状态

```bash
curl http://127.0.0.1:8080/api/tidal/training/status
```

### 推理日志

```bash
# 获取推理 Pod 日志
curl http://127.0.0.1:8080/api/tidal/inference/logs
```

### 环境探测

```bash
# 探测节点环境
curl http://127.0.0.1:8080/api/tidal/probe
```

## 验证流程

### 1. 基础功能验证

```bash
# 1.1 检查平台状态
curl http://127.0.0.1:8080/api/tidal/status

# 1.2 检查推理服务健康
curl http://<NODE_IP>:8000/health

# 1.3 检查模型列表
curl http://<NODE_IP>:8000/v1/models

# 1.4 测试推理
curl -X POST http://<NODE_IP>:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "qwen3-0.6b",
    "messages": [{"role": "user", "content": "test"}],
    "max_tokens": 10
  }'
```

### 2. 完整潮汐流程验证

```bash
# 2.1 触发完整潮汐周期
curl -X POST http://127.0.0.1:8080/api/tidal/orchestrate \
  -H "Content-Type: application/json" \
  -d '{"max_steps": 5, "timeout_s": 600}'

# 2.2 监控状态（每 30 秒查询一次）
watch -n 30 'curl -s http://127.0.0.1:8080/api/tidal/status | python3 -m json.tool'

# 2.3 查看 K8s 资源状态
# kubeconfig 路径为读者自己的集群配置；默认使用 $HOME/.kube/config
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}
kubectl get pods -l tidal=true
kubectl get jobs -l tidal=true
```

### 3. 分步验证

```bash
# 3.1 部署推理
curl -X POST http://127.0.0.1:8080/api/tidal/inference/deploy

# 3.2 等待推理就绪
sleep 30
curl http://<NODE_IP>:8000/health

# 3.3 停止推理
curl -X POST http://127.0.0.1:8080/api/tidal/inference/stop

# 3.4 等待 Pod 终止
sleep 10

# 3.5 启动训练
curl -X POST http://127.0.0.1:8080/api/tidal/training/start

# 3.6 监控训练状态
curl http://127.0.0.1:8080/api/tidal/training/status

# 3.7 训练完成后，恢复推理
curl -X POST http://127.0.0.1:8080/api/tidal/inference/deploy
```

## 验证清单

- [ ] 平台服务器运行正常（端口 8080）
- [ ] Sidecar API 运行正常（端口 8090）
- [ ] 潮汐状态 API 响应正常
- [ ] 推理服务健康检查通过
- [ ] 推理 API 功能正常
- [ ] 完整潮汐周期可触发
- [ ] 训练任务可启动
- [ ] 推理可恢复

## 故障排除

### 平台服务器未启动

```bash
# 启动平台服务器
cd "$(git rev-parse --show-toplevel)"
python console/server.py --port 8080 --kube-api-url http://127.0.0.1:8090
```

### Sidecar API 未启动

```bash
# 检查 sidecar 状态
curl http://127.0.0.1:8090/api/kube/pods

# 如果未启动，需要部署 kube-api-server sidecar
```

### 推理服务未响应

```bash
# 检查 Pod 状态
# kubeconfig 路径为读者自己的集群配置；默认使用 $HOME/.kube/config
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}
kubectl get pods -l app=vllm-inference

# 查看日志
kubectl logs vllm-qwen3-06b --tail=50

# 重新部署
curl -X POST http://127.0.0.1:8080/api/tidal/inference/deploy
```

### 训练任务失败

```bash
# 查看训练 Job 状态
kubectl get jobs -l app=grpo-training

# 查看训练日志
kubectl logs job/grpo-train-qwen3-06b --tail=100

# 查看事件
kubectl describe job grpo-train-qwen3-06b
```

## 监控和日志

### 实时日志

```bash
# 平台服务器日志
tail -f "$(git rev-parse --show-toplevel)/tmp/console/console.log"

# 推理 Pod 日志
kubectl logs -f vllm-qwen3-06b

# 训练 Job 日志
kubectl logs -f job/grpo-train-qwen3-06b
```

### 状态监控

```bash
# 持续监控潮汐状态
watch -n 10 'curl -s http://127.0.0.1:8080/api/tidal/status | jq .'

# 监控 K8s 资源
watch -n 10 'kubectl get pods,jobs -l tidal=true'
```

## 总结

通过平台 API 验证的优势：

1. **统一管理**：所有操作通过平台 API，便于集成和自动化
2. **状态可追踪**：平台维护完整的潮汐状态历史
3. **错误处理**：平台提供统一的错误处理和重试机制
4. **监控友好**：平台 API 易于集成到监控系统

验证流程应该从平台 API 发起，而不是使用独立脚本。