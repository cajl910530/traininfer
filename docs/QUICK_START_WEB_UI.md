# 快速开始：通过 Web 界面验证潮汐编排

## 🚀 三步启动

### 1. 启动平台服务器

```bash
cd "$(git rev-parse --show-toplevel)"
python console/server.py --port 8080 --kube-api-url http://127.0.0.1:8090
```

### 2. 打开浏览器

访问：**http://127.0.0.1:8080/tidal**

### 3. 点击按钮

- **快速测试**: 点击"启动潮汐周期"按钮
- **分步操作**: 使用左侧的四个操作按钮

## 📊 当前状态

```
✅ 平台服务器: 运行中 (端口 8080)
✅ Sidecar API: 运行中 (端口 8090)
✅ 推理 Pod: vllm-qwen3-06b (Running)
✅ 推理服务: http://<NODE_IP>:8000 (健康)
✅ Web 界面: http://127.0.0.1:8080/tidal (可访问)
```

## 🎯 验证清单

- [ ] 打开 http://127.0.0.1:8080/tidal
- [ ] 查看"当前状态"区域显示推理 Pod 为 Running
- [ ] 点击"测试推理"按钮，确认返回正常响应
- [ ] （可选）点击"启动潮汐周期"，观察完整流程

## 🔧 故障排除

### 页面无法访问？

```bash
# 检查服务器是否运行
curl http://127.0.0.1:8080/healthz

# 重启服务器
cd "$(git rev-parse --show-toplevel)"
python console/server.py --port 8080 --kube-api-url http://127.0.0.1:8090
```

### 推理服务不响应？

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

### 训练任务失败？

```bash
# 查看训练状态
curl http://127.0.0.1:8080/api/tidal/training/status

# 查看 Job 日志
kubectl logs job/grpo-train-qwen3-06b --tail=100
```

## 📖 完整文档

控制台全部页面的权威说明（本地作业 / 模型部署 / 集群作业 / 推理压测 /
潮汐编排）请参考：[CONSOLE-UI.md](./CONSOLE-UI.md)。

本文只覆盖 `/tidal` 页面的三步快速验证。详细使用说明请参考：[WEB_UI_VERIFICATION.md](./WEB_UI_VERIFICATION.md)