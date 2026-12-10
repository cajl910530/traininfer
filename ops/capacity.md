# 容量规划（Capacity Planning）

> 定义训推一体化平台的设备池容量模型、扩缩容策略和容量告警。
> 覆盖三个场景：跨卡验证、同卡 GRPO、潮汐让渡。
>
> 相关文档：[runbook.md](runbook.md) 运维手册 · [slo.md](slo.md) SLO 定义
> · [alerts.md](alerts.md) 告警规则

---

## 目录

1. [设备池容量模型](#1-设备池容量模型)
2. [扩缩容策略](#2-扩缩容策略)
3. [容量告警](#3-容量告警)
4. [容量评估流程](#4-容量评估流程)

---

## 1. 设备池容量模型

### 1.1 GPU 利用率目标

| 场景 | 利用率目标 | 说明 |
|---|---|---|
| **训练** | 85% | 留出 15% 余量给 NCCL 通信、检查点写入、调度开销 |
| **推理** | 70% | 留出 30% 余量给潮汐让渡（高峰扩容） |
| **潮汐峰值** | 100% | 高峰期间推理可占满，训练让渡 |
| **低谷** | 训练 85% + 推理保底 | 低谷训练优先，推理保留保底容量 |

**利用率计算**：

```
GPU 利用率 = 实际 GPU 计算时间 / 总可用时间 × 100%

# 通过 nvidia-smi 查询（节点级别）
nvidia-smi --query-gpu=utilization.gpu --format=csv,noheader,nounits

# 通过 Prometheus（节点 exporter）
node_gpu_utilization_ratio
```

### 1.2 单卡吞吐基线

> 以下为参考值，实际值需在目标硬件上通过 `/benchmark` 页面实测。
> 测试条件：单卡、batch=1、并发=1、TTFT SLO 不设置。

| 模型大小 | 设备 | TTFT P50 | TTFT P99 | 吞吐 (req/s) | 显存占用 |
|---|---|---|---|---|---|
| 7B | NVIDIA A100 80GB | ~80ms | ~150ms | ~25 | ~16GB |
| 7B | Ascend 910B | ~100ms | ~200ms | ~20 | ~16GB |
| 13B | NVIDIA A100 80GB | ~120ms | ~250ms | ~18 | ~28GB |
| 13B | Ascend 910B | ~150ms | ~300ms | ~15 | ~28GB |
| 70B | NVIDIA A100 80GB ×4 (TP4) | ~200ms | ~400ms | ~8 | ~140GB (4×80GB) |
| 70B | Ascend 910B ×4 | ~250ms | ~500ms | ~6 | ~140GB (4×64GB) |

**注意**：

- 以上为单请求（batch=1）基线，实际部署应通过压测确定目标并发下的吞吐
- TTFT 包含网络开销（从控制台到推理服务），生产环境应以服务端指标为准
- 显存占用包含权重 + KV 池预留（默认 20% 显存给 KV 池）
- 跨卡对比时，必须使用相同的模型产物（SHA-256 一致）、请求集和并发配置

**容量计算公式**：

```
所需 GPU 数 = 目标吞吐 (req/s) / 单卡吞吐 (req/s) × 安全系数 (1.2)

例：目标吞吐 50 req/s，7B 模型 A100 单卡 25 req/s
    所需 GPU 数 = 50 / 25 × 1.2 = 2.4 → 取 3 卡

潮汐峰值容量 = 峰值吞吐 / 单卡吞吐 × 安全系数
低谷保底容量 = 保底吞吐 / 单卡吞吐（通常为峰值的 20-30%）
```

### 1.3 潮汐窗口

| 时间窗口 | 优先级 | 推理容量 | 训练容量 | 说明 |
|---|---|---|---|---|
| **00:00 - 06:00** | 训练优先 | 保底（20-30%） | 最大（70-80%） | 低谷：推理摘流，训练占用释放的 GPU |
| **06:00 - 09:00** | 过渡 | 逐步提升 | 逐步减少 | 早过渡：推理扩容，训练检查点让渡 |
| **09:00 - 18:00** | 推理优先 | 最大（70-100%） | 最小（0-30%） | 高峰：推理优先，训练冻结或暂停 |
| **18:00 - 21:00** | 过渡 | 逐步减少 | 逐步提升 | 晚过渡：推理缩容，训练恢复 |
| **21:00 - 24:00** | 均衡 | 中等（40-50%） | 中等（50-60%） | 晚间：根据实际负载动态调整 |

**潮汐决策参数**：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `equivRPS` | 实时 QPS | 等效请求速率（来自网关 `/metrics/load-window`） |
| `readyReplicas` | Deployment status | 推理就绪副本数 |
| `恢复预算` | 15s | 高峰交接的端到端时间预算 |
| `检查点回退步` | 按模型 | 抢占后训练损失的步数 |
| `冷却窗口` | 300s | 两次潮汐决策的最小间隔 |
| `监控缺失冻结` | 5m | 监控数据缺失超过 5 分钟冻结决策 |

**潮汐决策公式**：

```
容量比 = equivRPS / (readyReplicas × 单副本吞吐)

if 容量比 > 1.0:
    决策 = scale-up（扩容推理）
    目标副本 = ceil(equivRPS / 单副本吞吐 × 1.2)

elif 容量比 < 0.3:
    决策 = scale-down（缩容推理，释放给训练）
    目标副本 = max(保底副本, floor(equivRPS / 单副本吞吐 × 1.2))

else:
    决策 = hold（保持当前容量）
```

---

## 2. 扩缩容策略

### 2.1 推理扩缩容

**模式**：基于 QPS + TTFT P99 的混合策略。

```
扩容条件（满足任一）：
  - QPS > 当前容量 × 0.8（80% 容量预警）
  - TTFT P99 > SLO 目标 × 0.9（90% SLO 预警）

扩容动作：
  - 增加 1 副本（或按 50% 增量，取较大者）
  - 最大副本数：min(可用 GPU 数 / 单副本 GPU 数, maxReplicas)

缩容条件（同时满足）：
  - QPS < 当前容量 × 0.4（40% 容量）
  - TTFT P99 < SLO 目标 × 0.5（50% SLO）
  - 网关排空确认（drained-decision 注解已写入）

缩容动作：
  - 减少 1 副本（或按 50% 减量，取较小者）
  - 最小副本数：保底副本数（通常为 1）
  - 必须等待排空确认后才可缩容
```

**HPA 配置**（如使用 Kubernetes HPA）：

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: inference-hpa
  namespace: traininfer
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: <model-service>
  minReplicas: 1
  maxReplicas: 8
  metrics:
    - type: Pods
      pods:
        metric:
          name: http_requests_per_second
        target:
          type: AverageValue
          averageValue: "10"
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 60
      policies:
        - type: Pods
          value: 1
          periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 300
      policies:
        - type: Pods
          value: 1
          periodSeconds: 300
```

**注意**：
- 推理服务的副本数由 HPA 或潮汐决策器管理，**不要同时使用两者**
- 如果启用潮汐决策器，HPA 应禁用或 maxReplicas 设为潮汐目标值
- HPA 的 `stabilizationWindowSeconds` 应 ≥ 潮汐冷却窗口（300s）

### 2.2 训练扩缩容

**模式**：基于 Volcano gang 调度 + 配额管理。

```
训练容量分配：
  - 总 GPU 数 - 推理保底 GPU 数 = 训练可用 GPU 数
  - 训练可用 GPU 数按配额分配给各设备池

Volcano gang 调度：
  - 每个训练作业声明 minMember（最少节点数）
  - Volcano 确保所有成员同时调度（all-or-nothing）
  - 成员不足时作业保持 Pending

配额管理：
  - 每个设备池设定最大同时运行作业数
  - 同一设备池最老作业排队 > 5 分钟时，暂停提交新作业
  - 释放条件：已提交作业逐步退出

QoS 等级：
  - Platinum（P0）：不可抢占，优先调度
  - Gold（P1）：不可抢占，次优先
  - Silver（P2）：可抢占（checkpoint 策略），最后调度
```

**Volcano 配置参考**：

```yaml
# Volcano Queue
apiVersion: scheduling.volcano.sh/v1beta1
kind: Queue
metadata:
  name: traininfer-training
spec:
  weight: 1
  capability:
    gpu: 8        # 该队列最大 GPU 配额
    cpu: "32"
    memory: "128Gi"
  reclaimable: false  # 不回收（避免抢占其他队列）
```

```yaml
# Volcano PodGroup（gang 调度）
apiVersion: scheduling.volcano.sh/v1beta1
kind: PodGroup
metadata:
  name: <job-name>
spec:
  minMember: 2    # 最少 2 个节点
  queue: traininfer-training
  preemptable: false  # Silver 可设为 true（checkpoint 策略）
```

### 2.3 潮汐扩缩容

**模式**：基于 `equivRPS` 与 `readyReplicas` 的比值，自动协调推理/训练容量。

```
高峰扩容流程（推理优先）：
  1. 网关检测到 QPS 上升，equivRPS / 容量 > 1.0
  2. 决策器计算目标副本数
  3. 冻结目标设备池的训练准入（ConfigMap traininfer-tidal-admission）
  4. 向选中的 Silver 作业下发检查点请求（注解 traininfer.io/checkpoint-request）
  5. 训练容器在安全步边界提交检查点，退出码 75
  6. 控制器删除 Volcano 子作业，标记 Paused，保留 checkpointStep
  7. 执行器 --wait-for-release 确认 Paused 且 Pod 清零
  8. 执行器扩容推理 Deployment（spec.replicas 更新）
  9. 执行器 --wait-for-inference-ready=15s 等待副本就绪
  10. 推理开始服务，TTFT P99 恢复到 SLO 内

低谷缩容流程（训练优先）：
  1. 网关检测到 QPS 下降，equivRPS / 容量 < 0.3
  2. 决策器计算目标副本数（保底）
  3. 确认方验证网关排空（所有请求完成）
  4. 确认方写入 drained-decision 和 drained-generation 注解
  5. 执行器 --allow-drained-scale-down 确认排空
  6. 执行器逐批缩容推理 Deployment
  7. 执行器 --wait-for-inference-release=30s 等待 Pod 退出
  8. 设备池门禁打开（ConfigMap 中移除冻结键）
  9. 训练作业恢复（自动或手动 resume-request）
```

**潮汐决策器调用**：

```bash
# 预览决策（不修改集群）
echo '{"context": {...}, "state": {...}}' | \
  go run ./cmd/tidal-decision

# 执行决策（修改集群）
go run ./cmd/tidal-decision \
  --kube-context <context> \
  --namespace traininfer-training \
  --freeze-pool nvidia-pool \
  --request-training-checkpoint <job-name> \
  --wait-for-release \
  --wait-for-inference-ready=15s \
  --metrics-url http://<gateway>:8090/metrics/load-window

# 低谷缩容
go run ./cmd/tidal-decision \
  --kube-context <context> \
  --namespace traininfer-training \
  --allow-drained-scale-down \
  --confirmed-drain-decision <decision-id> \
  --metrics-url http://<gateway>:8090/metrics/load-window \
  --recover-inference-release=30s
```

---

## 3. 容量告警

### 3.1 GPU 资源告警

| 告警 | 表达式 | 阈值 | 级别 | 说明 |
|---|---|---|---|---|
| **GPU 显存过高** | `node_gpu_memory_usage_bytes / node_gpu_memory_total_bytes` | > 90% | warning | 显存接近上限，OOM 风险 |
| **GPU 利用率过低** | `node_gpu_utilization_ratio` | < 10% 持续 10m | info | 资源浪费，考虑缩容 |
| **GPU 温度过高** | `node_gpu_temperature_celsius` | > 85°C | warning | 散热不足，降频风险 |
| **GPU ECC 错误** | `increase(node_gpu_ecc_errors_total[1h])` | > 0 | critical | 硬件故障，标记节点不健康 |

### 3.2 推理容量告警

| 告警 | 表达式 | 阈值 | 级别 | 说明 |
|---|---|---|---|---|
| **推理队列深度** | `inference_queue_depth` | > 100 | warning | 请求排队，TTFT 将升高 |
| **推理 5xx 错误率** | `sum(rate(inference_http_requests_total{status=~"5.."}[1m])) / sum(rate(inference_http_requests_total[1m]))` | > 5% | critical | 推理服务异常 |
| **TTFT P99 超标** | `histogram_quantile(0.99, inference_ttft_seconds_bucket)` | > 500ms | warning | 推理延迟退化 |
| **推理副本不足** | `inference_ready_replicas / inference_target_replicas` | < 1.0 | critical | 副本未全部就绪 |
| **推理容量比** | `equivRPS / (readyReplicas × perReplicaThroughput)` | > 1.0 | warning | 容量不足，需扩容 |

### 3.3 训练容量告警

| 告警 | 表达式 | 阈值 | 级别 | 说明 |
|---|---|---|---|---|
| **训练检查点间隔** | `time() - traininfer_checkpoint_last_committed_timestamp_seconds` | > 2 × 预期间隔 | warning | 检查点产出异常 |
| **训练作业 Pending** | `traininfer_jobs_pending` 持续 | > 5m | warning | 资源不足，gang 调度未满足 |
| **训练队列过长** | 同设备池最老作业排队时间 | > 5m | warning | 暂停提交新作业 |
| **训练 Bubble 率** | `sum(rate(traininfer_phase_overhead_seconds_total[15m])) / sum(rate(traininfer_step_duration_seconds_total[15m]))` | > 15% | warning | 切换开销过高 |

### 3.4 存储告警

| 告警 | 表达式 | 阈值 | 级别 | 说明 |
|---|---|---|---|---|
| **PVC 使用率** | `kubelet_volume_stats_used_bytes / kubelet_volume_stats_capacity_bytes` | > 80% | warning | 磁盘空间不足 |
| **检查点存储** | 检查点目录总大小 | > PVC 容量 × 0.7 | warning | 检查点占用过多空间 |
| **审计日志** | `audit.log` 文件大小 | > 8 MB | warning | 日志过大，需清理/扩容 |
| **训练日志 PVC** | 训练日志 PVC 使用率 | > 85% | critical | 日志写入可能失败 |

### 3.5 网络告警

| 告警 | 表达式 | 阈值 | 级别 | 说明 |
|---|---|---|---|---|
| **NCCL 通信超时** | `time() - traininfer_comm_started_seconds` | > 30s | critical | GPU 间通信异常 |
| **NCCL 重传** | `increase(nccl_retransmissions_total[5m])` | > 0 | warning | 网络不稳定 |
| **网关延迟** | `gateway_request_duration_seconds` P99 | > 1s | warning | 网关性能退化 |

---

## 4. 容量评估流程

### 4.1 定期评估

| 频率 | 内容 | 参与人 | 产出 |
|---|---|---|---|
| 每周 | GPU 利用率、推理队列深度、训练排队时间 | on-call | 周报 |
| 每月 | 容量趋势、峰值/低谷对比、潮汐窗口有效性 | 平台团队 | 容量月报 |
| 每季 | 容量规划修订、新增设备需求 | 平台团队 + 管理层 | 容量计划 |

### 4.2 容量评估检查清单

```
[ ] GPU 利用率趋势（周/月）
[ ] 推理峰值 QPS 与容量对比
[ ] 训练排队时间分布
[ ] 潮汐窗口有效性（高峰/低谷容量比）
[ ] 显存使用率趋势（OOM 预警）
[ ] 存储使用率趋势（PVC 扩容需求）
[ ] 网络带宽使用率（NCCL 通信）
[ ] 节点健康状态（ECC 错误、温度）
[ ] 单卡吞吐基线（跨设备对比）
[ ] 错误预算消耗（与 SLO 关联）
```

### 4.3 容量扩容触发条件

| 条件 | 动作 | 优先级 |
|---|---|---|
| 推理峰值 QPS 持续 > 80% 容量 | 增加推理 GPU | 高 |
| 训练排队时间 > 30 分钟（持续 1 周） | 增加训练 GPU | 中 |
| PVC 使用率 > 80%（趋势增长） | 扩容 PVC | 中 |
| GPU 显存 > 90%（频繁） | 升级更大显存 GPU 或优化 KV 池 | 高 |
| 节点 ECC 错误增加 | 更换节点 | 紧急 |

### 4.4 容量缩减触发条件

| 条件 | 动作 | 优先级 |
|---|---|---|
| GPU 利用率 < 20%（持续 2 周） | 缩减 GPU 或迁移负载 | 低 |
| 推理峰值 QPS < 50% 容量（持续 1 月） | 缩减推理副本 | 低 |
| 训练队列长期为空 | 缩减训练配额 | 低 |

### 4.5 容量规划工具

```bash
# 查看节点 GPU 资源
kubectl get nodes -o custom-columns=\
NAME:.metadata.name,\
GPU:.status.allocatable.'nvidia\.com/gpu',\
ASCEND:.status.allocatable.'huawei\.com/Ascend910',\
POOL:.metadata.labels.'traininfer\.io/accelerator'

# 查看 Pod GPU 分配
kubectl get pods -A -o json | jq \
  '[.items[] | select(.spec.containers[]?.resources.limits?["nvidia.com/gpu"] != null)]
   | map({name: .metadata.name, ns: .metadata.namespace,
          gpu: .spec.containers[0].resources.limits["nvidia.com/gpu"],
          node: .spec.nodeName})'

# 查看 PVC 使用率
kubectl get pvc -A -o wide
kubectl exec <pod> -- df -h /traininfer-logs

# 查看训练作业资源需求
kubectl -n traininfer-training get tij -o json | jq \
  '[.items[] | {name: .metadata.name,
                phase: .status.phase,
                nodes: .spec.distributedTraining.nodeCount,
                gpuPerNode: .spec.distributedTraining.gpuPerNode}]'
```
