# 🚨 紧急手动切换指南

如果自动潮汐调度失败，使用以下方法手动切换模型。

## 方法 1：使用脚本（推荐）

### 查看当前状态
```bash
cd E:/trainInfer
./manual-handoff.sh status
```

### 切换到文本模型
```bash
./manual-handoff.sh text
```
**效果**：
- 暂停 CronJob（防止自动切换干扰）
- 停止视频服务 (sdmai-wan22 → 0 副本)
- 启动文本服务 (sdmai-vllm → 1 副本)
- 等待服务就绪

### 切换到视频模型
```bash
./manual-handoff.sh video
```
**效果**：
- 暂停 CronJob
- 停止文本服务 (sdmai-vllm → 0 副本)
- 启动视频服务 (sdmai-wan22 → 1 副本)
- 等待服务就绪

### 恢复自动调度
```bash
./manual-handoff.sh resume
```
**效果**：恢复 CronJob，让系统自动按时间表切换

---

## 方法 2：直接使用 kubectl

### 查看状态
```bash
kubectl --kubeconfig E:/trainInfer/kubeconfig-k3s.yaml \
  get deployments,pods -n gpu-lab -l 'app in (sdmai-vllm,sdmai-wan22)'
```

### 切换到文本模型
```bash
KUBECONFIG="E:/trainInfer/kubeconfig-k3s.yaml"

# 1. 暂停 CronJob
kubectl --kubeconfig "$KUBECONFIG" patch cronjob sdmai-tidal -n gpu-lab \
  -p '{"spec":{"suspend":true}}'

# 2. 停止视频服务
kubectl --kubeconfig "$KUBECONFIG" scale deployment sdmai-wan22 -n gpu-lab --replicas=0

# 3. 启动文本服务
kubectl --kubeconfig "$KUBECONFIG" scale deployment sdmai-vllm -n gpu-lab --replicas=1

# 4. 等待就绪
kubectl --kubeconfig "$KUBECONFIG" rollout status deployment/sdmai-vllm -n gpu-lab
```

### 切换到视频模型
```bash
KUBECONFIG="E:/trainInfer/kubeconfig-k3s.yaml"

# 1. 暂停 CronJob
kubectl --kubeconfig "$KUBECONFIG" patch cronjob sdmai-tidal -n gpu-lab \
  -p '{"spec":{"suspend":true}}'

# 2. 停止文本服务
kubectl --kubeconfig "$KUBECONFIG" scale deployment sdmai-vllm -n gpu-lab --replicas=0

# 3. 启动视频服务
kubectl --kubeconfig "$KUBECONFIG" scale deployment sdmai-wan22 -n gpu-lab --replicas=1

# 4. 等待就绪
kubectl --kubeconfig "$KUBECONFIG" rollout status deployment/sdmai-wan22 -n gpu-lab
```

### 恢复自动调度
```bash
kubectl --kubeconfig "$KUBECONFIG" patch cronjob sdmai-tidal -n gpu-lab \
  -p '{"spec":{"suspend":false}}'
```

---

## 方法 3：通过 Web UI

1. 打开 http://localhost:8081/tidal-scheduler
2. 在"部署状态"卡片中点击：
   - **📝 切到文本** - 切换到文本模型
   - **🎥 切到视频** - 切换到视频模型
3. 确认操作

**注意**：Web UI 不会自动暂停 CronJob，如果 CronJob 正在运行，可能会在下次执行时覆盖你的手动切换。

---

## 故障排查

### 问题：Pod 无法启动
```bash
# 查看 Pod 事件
kubectl --kubeconfig E:/trainInfer/kubeconfig-k3s.yaml \
  describe pod -l app=sdmai-vllm -n gpu-lab

# 查看 Pod 日志
kubectl --kubeconfig E:/trainInfer/kubeconfig-k3s.yaml \
  logs -l app=sdmai-vllm -n gpu-lab --tail=50
```

### 问题：GPU 资源不足
```bash
# 查看节点 GPU 资源
kubectl --kubeconfig E:/trainInfer/kubeconfig-k3s.yaml \
  describe node sdmai | grep -A 5 "Allocated resources"

# 查看 HAMi 调度器状态
kubectl --kubeconfig E:/trainInfer/kubeconfig-k3s.yaml \
  get pods -n kube-system -l app=hami-scheduler
```

### 问题：CronJob 持续运行干扰手动操作
```bash
# 查看 CronJob 状态
kubectl --kubeconfig E:/trainInfer/kubeconfig-k3s.yaml \
  get cronjob sdmai-tidal -n gpu-lab -o yaml | grep -A 3 "suspend\|schedule"

# 强制暂停
kubectl --kubeconfig E:/trainInfer/kubeconfig-k3s.yaml \
  patch cronjob sdmai-tidal -n gpu-lab \
  -p '{"spec":{"suspend":true}}' --force
```

---

## 快速命令参考

| 操作 | 命令 |
|------|------|
| 查看状态 | `./manual-handoff.sh status` |
| 切到文本 | `./manual-handoff.sh text` |
| 切到视频 | `./manual-handoff.sh video` |
| 恢复自动 | `./manual-handoff.sh resume` |
| 查看日志 | `kubectl logs job/sdmai-tidal-XXXXX -n gpu-lab` |
| 查看事件 | `kubectl get events -n gpu-lab --sort-by=.lastTimestamp` |

---

## 注意事项

1. **暂停 CronJob**：手动切换前务必暂停 CronJob，否则下次执行时会覆盖你的设置
2. **等待就绪**：切换后等待 `rollout status` 完成，确保服务真正可用
3. **检查 GPU**：确保目标模型有足够的 GPU 资源（每个模型需要 1 GPU, 100 GPU cores, 90GB memory）
4. **恢复自动**：手动操作完成后，记得恢复 CronJob 以继续自动调度

---

## 联系支持

如果遇到问题：
1. 查看 Pod 日志和事件
2. 检查节点资源（`kubectl describe node sdmai`）
3. 查看 CronJob 执行历史（`kubectl get jobs -n gpu-lab`）
4. 检查平台日志（`http://localhost:8081` 控制台输出）