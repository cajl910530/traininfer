# 通过平台 Web 界面验证潮汐编排

## 🎯 访问方式

### 1. 启动平台服务器

```bash
cd "$(git rev-parse --show-toplevel)"
python console/server.py --port 8080 --kube-api-url http://127.0.0.1:8090
```

### 2. 打开浏览器

访问潮汐编排页面：
```
http://127.0.0.1:8080/tidal
```

## 📊 当前状态

### 潮汐状态
- **状态**: `idle` (空闲)
- **推理 Pod**: `vllm-qwen3-06b` - Running ✓
- **训练 Job**: 无
- **更新时间**: 2026-12-10T06:35:43Z

### 推理服务
- **端点**: http://<NODE_IP>:8000
- **健康检查**: HTTP 200 ✓
- **模型**: qwen3-0.6b
- **显存占用**: 15% (约 14GB / 97GB)

### K8s 资源
- **Pod**: vllm-qwen3-06b (1/1 Running)
- **节点**: <NODE_NAME> (<NODE_IP>)
- **运行时间**: 23 分钟
- **重启次数**: 0

## 🖱️ Web 界面功能

### 左侧面板

#### 1. 当前状态
- 实时显示潮汐状态
- 推理 Pod 状态
- 训练 Job 状态
- 自动刷新（每 10 秒）

#### 2. 一键完整潮汐周期
- **功能**: 自动执行完整流程
- **步骤**: 部署推理 → 停止推理 → 启动训练 → 恢复推理
- **参数**:
  - 训练步数 (max_steps): 默认 10
  - 超时时间 (秒): 默认 1800
- **按钮**: "启动潮汐周期"

#### 3. 分步操作
- 🚀 **部署推理**: 启动 vLLM 推理服务
- 🛑 **停止推理**: 释放 GPU 资源
- 🎓 **启动训练**: 运行 GRPO 训练任务
- 📊 **训练状态**: 查看训练进度

#### 4. 推理服务测试
- 输入测试提示词
- 设置最大 tokens
- 点击"测试推理"验证服务
- 查看响应结果和 Token 使用

### 右侧面板

#### 1. 推理日志
- 实时显示 vLLM 推理日志
- 自动滚动到最新
- 手动刷新按钮

#### 2. 潮汐历史
- 显示最近 10 条状态变更记录
- 包含时间戳和消息

#### 3. 操作指南
- 完整的使用说明
- 分步操作指导

## ✅ 验证步骤

### 方法 1: 一键潮汐周期（推荐）

1. **打开页面**: http://127.0.0.1:8080/tidal
2. **设置参数**:
   - 训练步数: 5 (快速测试)
   - 超时时间: 600 秒
3. **点击按钮**: "启动潮汐周期"
4. **观察状态**: 右侧面板会实时显示进度
5. **查看日志**: 监控推理和训练日志

### 方法 2: 分步操作

1. **部署推理**:
   - 点击 "🚀 部署推理"
   - 等待 Pod 启动（约 30-60 秒）
   - 查看日志确认服务就绪

2. **测试推理**:
   - 在"推理服务测试"区域输入提示词
   - 点击 "测试推理"
   - 查看响应结果

3. **停止推理**:
   - 点击 "🛑 停止推理"
   - 确认对话框
   - 等待 Pod 终止

4. **启动训练**:
   - 点击 "🎓 启动训练"
   - 查看训练状态
   - 监控训练日志

5. **恢复推理**:
   - 训练完成后，点击 "🚀 部署推理"
   - 等待服务就绪

### 方法 3: API 调用

如果需要通过 API 验证：

```bash
# 1. 查询潮汐状态
curl http://127.0.0.1:8080/api/tidal/status

# 2. 触发完整潮汐周期
curl -X POST http://127.0.0.1:8080/api/tidal/orchestrate \
  -H "Content-Type: application/json" \
  -d '{"max_steps": 5, "timeout_s": 600}'

# 3. 查询训练状态
curl http://127.0.0.1:8080/api/tidal/training/status

# 4. 查看推理日志
curl http://127.0.0.1:8080/api/tidal/inference/logs
```

## 🔍 监控和调试

### 查看实时日志

```bash
# 平台服务器日志
tail -f "$(git rev-parse --show-toplevel)/server.log"

# 推理 Pod 日志
# kubeconfig 路径为读者自己的集群配置；默认使用 $HOME/.kube/config
export KUBECONFIG=${KUBECONFIG:-$HOME/.kube/config}
kubectl logs -f vllm-qwen3-06b

# 训练 Job 日志（如果存在）
kubectl logs -f job/grpo-train-qwen3-06b
```

### 检查资源状态

```bash
# 查看 Pod 状态
kubectl get pods -l tidal=true -o wide

# 查看 Job 状态
kubectl get jobs -l tidal=true

# 查看 GPU 使用
kubectl exec -it vllm-qwen3-06b -- nvidia-smi
```

### 测试推理 API

```bash
# 健康检查
curl http://<NODE_IP>:8000/health

# 模型列表
curl http://<NODE_IP>:8000/v1/models

# 推理测试
curl -X POST http://<NODE_IP>:8000/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{
    "model": "qwen3-0.6b",
    "messages": [{"role": "user", "content": "Hello"}],
    "max_tokens": 50
  }'
```

## 📝 注意事项

1. **服务器启动**: 确保两个服务都在运行：
   - 平台服务器 (端口 8080)
   - Sidecar API (端口 8090)

2. **nsenter 方案**: 当前使用 nsenter + privileged Pod 方案，需要：
   - `hostPID: true`
   - `hostNetwork: true`
   - `privileged: true`

3. **GPU 资源**: 推理服务使用 15% 显存，训练任务需要额外显存

4. **网络访问**: 推理服务在 <NODE_IP>:8000，确保网络可达

5. **浏览器兼容**: 推荐使用 Chrome、Firefox 或 Edge 最新版本

## 🎉 成功标志

验证成功的标志：

1. ✅ Web 页面可以正常访问 (HTTP 200)
2. ✅ 潮汐状态显示推理 Pod 为 Running
3. ✅ 推理健康检查返回 HTTP 200
4. ✅ 推理测试返回正常响应
5. ✅ 一键潮汐周期可以正常启动
6. ✅ 训练任务可以正常执行
7. ✅ 推理可以在训练后恢复

## 📚 相关文档

- [控制台前端](./CONSOLE-UI.md) — 控制台全部页面的权威说明
- [nsenter 方案文档](./nsenter-approach.md)
- [平台 API 验证指南](./platform-api-verification.md)
- [完整验证方案](./verification-plan.md)