# 运维手册（Runbook）

> 面向训推一体化平台（console / operator / gateway / 潮汐决策器）的日常操作、
> 告警响应、故障排查与回滚。按 Netflix/Uber runbook 风格组织：
> 每个操作给出 **前置条件 → 步骤 → 验证 → 回退**，每条告警给出
> **响应时限 → 排查路径 → 决策树**。
>
> 相关文档：[alerts.md](alerts.md) 告警规则 · [troubleshooting.md](troubleshooting.md)
> 故障排查 · [recovery_drill.md](recovery_drill.md) 恢复演练 · [slo.md](slo.md)
> SLO 定义 · [capacity.md](capacity.md) 容量规划 · [backup.md](backup.md) 备份恢复

---

## 目录

1. [日常操作](#1-日常操作)
2. [告警响应](#2-告警响应)
3. [故障排查流程](#3-故障排查流程)
4. [回滚策略](#4-回滚策略)
5. [附录](#5-附录)

---

## 1. 日常操作

### 1.1 部署 / 升级 / 回滚

#### 首次部署

**前置条件**

- Helm 3.8+ 已安装，`helm version` 确认
- 目标命名空间可创建（或已存在）
- 镜像 `traininfer/console`、`traininfer/operator`、`traininfer/gateway`
  可被集群拉取（`docker pull` 或 registry 可达）
- 节点已安装 GPU 驱动 + 设备插件（`nvidia.com/gpu` 或 `huawei.com/Ascend910`）
- Volcano 已部署（训练场景）

**步骤**

```bash
# 1. 创建命名空间
kubectl create namespace traininfer

# 2. 安装（CRD 随 chart 自动安装，helm uninstall 时不删除 CRD）
helm install traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.image=traininfer/console:0.1.0 \
  --set operator.image=traininfer/operator:0.1.0 \
  --set gateway.image=traininfer/gateway:0.1.0 \
  --set gateway.enabled=true \
  --set gateway.upstream=http://inference-svc.traininfer:8000

# 3. 验证部署状态
kubectl -n traininfer get pods -l app.kubernetes.io/part-of=traininfer -w
# 等待所有 Pod 进入 Running + Ready

# 4. 验证 CRD 已安装
kubectl get crd | grep traininfer
# 期望：inferenceservices.traininfer.io, tidalpolicies.traininfer.io, traininferjobs.traininfer.io

# 5. 验证健康端点
kubectl -n traininfer exec deploy/traininfer-console -- \
  wget -qO- http://127.0.0.1:8765/healthz
# 期望：{"status": "ok"}

kubectl -n traininfer exec deploy/traininfer-console -- \
  wget -qO- http://127.0.0.1:8765/readyz
# 期望：{"status": "ready", "checks": {...}}（所有值为 "ok" 或 "skip"）
```

**验证**

| 检查项 | 命令 | 期望 |
|---|---|---|
| Pod 全部 Ready | `kubectl -n traininfer get pods` | `READY 1/1` |
| CRD 存在 | `kubectl get crd \| grep traininfer` | 3 条 CRD |
| 健康检查 | `curl /healthz` | 200 `{"status":"ok"}` |
| 就绪检查 | `curl /readyz` | 200 `{"status":"ready"}` |
| 指标端点 | `curl /metrics` | 包含 `platform_http_requests_total` |
| 构建信息 | `curl /metrics \| grep platform_build_info` | `platform_build_info{version="0.1.0"} 1` |

#### 升级

```bash
# 1. 记录当前 revision（用于回滚）
helm history traininfer -n traininfer
# 记录 REV 列的最新数字，如 REV=3

# 2. 执行升级
helm upgrade traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.image=traininfer/console:0.2.0 \
  --set operator.image=traininfer/operator:0.2.0 \
  --wait --timeout 120s

# 3. 验证新版本
kubectl -n traininfer get pods -l app.kubernetes.io/part-of=traininfer
curl -s http://<console-svc>/metrics | grep platform_build_info
# 期望：version="0.2.0"
```

**验证**

- `helm history` 出现新 REV
- `platform_build_info` 版本字段已更新
- `/readyz` 返回 200
- 进行中的本地作业不受影响（本地作业状态持久化在 `DATA` 目录）

#### 回滚

参见 [4.1 软件回滚](#41-软件回滚)。

---

### 1.2 扩缩容

#### Console 扩缩容

Console 为无状态 HTTP 服务（本地作业状态持久化在 PVC / 本地磁盘），
默认单副本。多副本场景下需确保 `DATA` 目录有持久化存储。

```bash
# 扩缩容 console（默认 1 副本）
helm upgrade traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.replicas=3 \
  --wait

# 或直接用 kubectl（临时调整，下次 helm upgrade 会覆盖）
kubectl -n traininfer scale deploy traininfer-console --replicas=3
```

**注意**：Console 使用 `ThreadingHTTPServer`，多副本时每个副本独立
维护本地作业状态。如果作业需要跨副本可见，需启用 PVC 持久化
（`console.persistence.enabled=true`）。

#### Operator 扩缩容

Operator 使用 `Recreate` 策略（潮汐决策器为单点决策），
**不建议多副本**。如需重启：

```bash
kubectl -n traininfer rollout restart deploy traininfer-operator
kubectl -n traininfer rollout status deploy traininfer-operator --timeout=120s
```

#### 推理服务扩缩容

推理服务的副本数由以下两种方式管理（**不要同时使用**，避免竞争）：

1. **手动 / 控制台**：`/models` 页面 → 选中部署 → 扩缩容按钮
2. **潮汐决策器**：高峰自动扩容、低谷自动缩容

```bash
# 手动扩缩容（通过 kubectl）
kubectl -n traininfer scale deploy <model-service-name> --replicas=4

# 查看当前副本数
kubectl -n traininfer get deploy <model-service-name>
```

**验证**：`kubectl -n traininfer get pods -l app=<model-service-name>` 确认
新 Pod 进入 Ready 状态。

---

### 1.3 配置变更

#### 认证模式切换

三种模式：`none`（默认）/ `token`（单一 admin）/ `rbac`（admin + viewer）。

```bash
# 切换到 token 模式
helm upgrade traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.env.authMode=token \
  --set console.env.adminToken=<SECRET> \
  --wait

# 切换到 rbac 模式
helm upgrade traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.env.authMode=rbac \
  --set console.env.adminToken=<ADMIN_SECRET> \
  --set console.env.viewerToken=<VIEWER_SECRET> \
  --wait

# 切回 none
helm upgrade traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.env.authMode=none \
  --wait
```

**注意事项**：

- 切换认证模式会重启 console Pod（`args` 变化触发滚动更新）
- 启用认证后，所有 POST 请求写入 `audit.log`（JSON Lines 格式），
  超过 10 MiB 自动轮转为 `audit.log.1`
- `none` → `token`：切换后无 token 的请求返回 401
- `token` → `rbac`：需要同时提供 admin 和 viewer token
- 回退到 `none` 时审计日志文件保留，但不再写入新记录

**验证**

```bash
# 无 token 访问（token 模式下期望 401）
curl -s -o /dev/null -w "%{http_code}" http://<console>/api/jobs
# 有 token 访问（期望 200）
curl -s -o /dev/null -w "%{http_code}" \
  -H "Authorization: Bearer <token>" http://<console>/api/jobs
```

#### 日志级别调整

```bash
# 调整为 debug（排障用，生产环境不建议长期开启）
helm upgrade traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.env.logLevel=debug \
  --set operator.env.logLevel=debug \
  --wait

# 恢复为 info
helm upgrade traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.env.logLevel=info \
  --set operator.env.logLevel=info \
  --wait
```

日志级别选项：`debug` / `info`（默认）/ `warn` / `error`。
结构化 JSON 日志写入 stderr，格式：

```json
{"ts": "2026-11-30T08:00:00.123Z", "level": "info", "msg": "console started", "port": 8765, "version": "1.0.0", "auth_mode": "none", "cluster": false, "inference": false}
```

**验证**

```bash
kubectl -n traininfer logs deploy/traininfer-console --tail=5
# debug 模式下应看到 level=debug 的行（如 http request）
```

---

## 2. 告警响应

> 告警规则详见 [alerts.md](alerts.md)。每条告警对应以下响应模板：
> **级别 → 响应时限 → 排查路径 → 决策树 → 升级条件**。
>
> 响应时限定义（参考 Google SRE 告警分级）：
> - **P0**：影响用户核心功能，需 **5 分钟内** 开始响应
> - **P1**：影响功能但不完全阻断，需 **15 分钟内** 开始响应
> - **P2**：性能退化 / 容量预警，需 **1 工作日内** 响应

### 2.1 P0：推理服务不可用

**触发条件**：`/readyz` 返回 503（`checks.inference=error`）或
`InferenceUnavailable` 告警触发。

**影响**：推理压测、模型部署页面不可用，用户无法提交推理请求。

**响应时限**：5 分钟内开始排查。

**排查路径**（按顺序执行）：

```bash
# Step 1：确认 readyz 状态
curl -s http://<console>/readyz
# 关注 checks.inference 字段

# Step 2：检查推理 Deployment Pod 状态
kubectl -n traininfer get pods -l app=<model-service>
# 关注：RESTARTS > 0、READY 非 1/1、STATUS 非 Running

# Step 3：查看 Pod 事件
kubectl -n traininfer describe pod <pod-name>
# 关注 Events 段：ImagePullBackOff、CrashLoopBackOff、OOMKilled

# Step 4：查看推理 Pod 日志
kubectl -n traininfer logs <pod-name> --tail=100
# 关注：OOM、CUDA error、权重加载失败

# Step 5：检查推理服务 /health 端点
kubectl -n traininfer exec deploy/<model-service> -- \
  wget -qO- http://127.0.0.1:8000/health
```

**决策树**：

```
/readyz → checks.inference = "error"
│
├─ Pod 不存在 / 0 副本
│  └─ 推理 Deployment 被删除或缩容到 0
│     └─ 恢复：kubectl scale deploy <model-service> --replicas=1
│
├─ Pod 存在但 READY 非 1/1
│  ├─ STATUS = ImagePullBackOff
│  │  └─ 镜像不可拉取
│  │     └─ 检查镜像 tag、registry 凭据（imagePullSecrets）
│  │
│  ├─ STATUS = CrashLoopBackOff
│  │  └─ 容器反复崩溃
│  │     └─ kubectl logs --previous 查看上次崩溃日志
│  │        常见原因：OOM（GPU 显存不足）、权重文件损坏
│  │
│  └─ STATUS = Running 但 /health 失败
│     └─ 引擎启动未完成（大模型加载慢）
│        └─ 等待（70B 模型加载可能需要 3-5 分钟）
│           超时 > 10 分钟 → 检查 PVC 挂载和模型文件完整性
│
└─ Pod 全部 Ready 但 readyz 仍报错
   └─ 网络问题（Service / 端口转发）
      └─ kubectl get svc <model-service>
         kubectl exec deploy/<model-service> -- curl -s http://127.0.0.1:8000/health
```

**升级条件**：30 分钟内未恢复 → 升级至平台负责人，
考虑回滚到上一版本（参见 [4.1 软件回滚](#41-软件回滚)）。

---

### 2.2 P1：训练作业卡住

**触发条件**：`TrainingStuck` 告警（Running 状态超 1 小时无新检查点）。

**影响**：训练资源持续占用，潮汐让渡窗口被阻塞。

**响应时限**：15 分钟内开始排查。

**排查路径**：

```bash
# Step 1：确认作业状态
kubectl -n traininfer-training get tij <job-name> -o yaml
# 关注 status.phase、status.checkpointStep、status.reason

# Step 2：检查 Worker Pod 状态
kubectl -n traininfer-training get pods -l traininfer.io/job=<job-name>
# 关注：是否全部 Running、是否有 Restart

# Step 3：查看 Worker 日志
kubectl -n traininfer-training logs <worker-pod> -c trainer --tail=200
# 或从 PVC 读取：
# kubectl -n traininfer-training exec <worker-pod> -- \
#   tail -c 65536 /traininfer-logs/<worker-pod>.log

# Step 4：检查检查点目录
kubectl -n traininfer-training exec <worker-pod> -- \
  ls -la /traininfer-logs/checkpoints/
# 或检查 PVC 上的检查点目录，确认 latest.json 是否更新

# Step 5：检查 GPU 利用率
kubectl -n traininfer-training exec <worker-pod> -- nvidia-smi
# 关注：GPU-Util 是否持续为 0%（计算卡住）或 100%（正常）
```

**决策树**：

```
TrainingStuck 告警
│
├─ 所有 Worker Pod Running
│  ├─ GPU-Util = 0%
│  │  └─ 计算卡住（NCCL hang / 死锁）
│  │     └─ 查看 NCCL 日志（NCCL_DEBUG=INFO）
│  │        连续 2 个阶段越限 → 标记节点 GPU_UNHEALTHY
│  │        作业进入 Recovering，从最近检查点恢复
│  │
│  ├─ GPU-Util = 100% 但无检查点产出
│  │  └─ 检查点间隔设置过大（checkpointEvery > 1 小时）
│  │     └─ 等待下一个检查点边界
│  │        或检查存储 PVC 是否可写（df -h /traininfer-logs）
│  │
│  └─ 部分 Worker Restart
│     └─ 某节点故障
│        └─ 检查该节点 nvidia-smi -q -d ECC,ROW_REMAPPER,TEMPERATURE
│           连续 2 个阶段越限 → 标记不健康，作业 Recovering
│
└─ 部分 Worker Pod 非 Running
   ├─ Pending
   │  └─ 资源不足（Volcano gang 调度未满足）
   │     └─ kubectl describe pod 查看 Events（Insufficient gpu）
   │
   └─ Failed / Error
      └─ 训练进程崩溃
         └─ 查看退出码：
            75 = 检查点请求正常退出（潮汐协作，非故障）
            其他 = 真实故障，查看日志定位
```

**恢复操作**：

```bash
# 如果作业可恢复（有 committed 检查点）：
# 1. 取消当前作业
kubectl -n traininfer-training delete tij <job-name> --cascade=foreground

# 2. 修改作业配置（如需调整资源 / 检查点间隔）
# 从控制台"复制配置"获取原 spec，修改后重新提交

# 3. 带检查点恢复
# 在训练启动参数中添加 --resume-step <checkpointStep>
```

**升级条件**：1 小时内未定位原因 → 升级至训练平台负责人。

---

### 2.3 P1：潮汐交接超时

**触发条件**：`TidalHandoffSlow` 告警（端到端交接时间 > 15s）。

**影响**：高峰推理扩容延迟，TTFT P99 可能突破 SLO。

**响应时限**：15 分钟内开始排查。

**排查路径**：

```bash
# Step 1：查看潮汐决策记录
kubectl -n traininfer-training get cm traininfer-tidal-admission -o yaml
# 关注 data 中各设备池的状态（frozen / 正常）

# Step 2：检查网关排空状态
# 低谷缩容时，确认方需在 Deployment 上写入：
#   traininfer.io/drained-decision: <决策 ID>
#   traininfer.io/drained-generation: <摘流时的 generation>
kubectl -n traininfer get deploy <model-service> -o yaml
# 检查 annotations 中两条确认注解

# Step 3：检查 GPU 回收
# 设备回收观察完成前不得重新分配
# 查看 operator 日志中的设备回收事件
kubectl -n traininfer logs deploy/traininfer-operator --tail=100
# 关注：device release、reclaim、lease 相关日志

# Step 4：检查推理扩容提交
kubectl -n traininfer get deploy <model-service> -o yaml
# 关注：spec.replicas 是否已更新
# status.updatedReplicas / readyReplicas 是否匹配

# Step 5：检查执行器恢复状态
# 高峰：--recover-training-handoff=45s
# 低谷：--recover-inference-release=30s
# 如果执行器在中途重启，确认恢复参数是否正确
```

**决策树**：

```
潮汐交接超时（> 15s）
│
├─ 网关排空未完成
│  ├─ 确认注解缺失（drained-decision / drained-generation）
│  │  └─ 确认方未执行排空确认
│  │     └─ 联系确认方执行排空验证并写入注解
│  │
│  └─ 确认注解存在但代次不匹配
│     └─ 缩容或更新后需要重新确认
│        └─ 对新一代 Deployment 重新执行排空确认
│
├─ GPU 回收未确认
│  ├─ 设备回收观察未完成（> 30s）
│  │  └─ 检查 operator 日志中的 reclaim 事件
│  │     确认旧进程已退出
│  │
│  └─ 租约未过期
│     └─ 等待 lease 过期后进入回收流程
│        不可直接易主（Reclaiming 状态可观察）
│
└─ 推理扩容未就绪
   ├─ Pod 启动慢（镜像拉取 / 权重加载）
   │  └─ 大模型权重加载可能需要 3-5 分钟
   │     检查 PVC 挂载和模型文件完整性
   │
   └─ 资源不足（节点 GPU 已被占用）
      └─ 检查目标节点 nvidia-smi 确认 GPU 空闲
         检查节点标签 traininfer.io/accelerator 是否正确
```

**升级条件**：交接延迟 > 30s（2 倍恢复预算）→ 升级至平台负责人，
考虑手动扩容推理副本作为临时缓解。

---

### 2.4 P2：压测 SLO 未达标

**触发条件**：`/benchmark` 页面 SLO 徽章显示"未达标"，
或 `platform_http_request_duration_seconds{path="/api/benchmark"}`
P99 超过阈值。

**影响**：推理服务质量退化，用户体验下降。

**响应时限**：1 工作日内分析并处理。

**排查路径**：

```bash
# Step 1：查看压测结果
# 控制台 /benchmark 页面 → 查看最近一次压测的 13 个指标卡
# 关注：TTFT P50/P99、延迟 P50/P99、TPOT P99、吞吐、SLO 达标率

# Step 2：分析延迟分布
# 使用 /metrics 中的 histogram
curl -s http://<console>/metrics | grep platform_http_request_duration_seconds
# 关注 path="/api/benchmark" 的 bucket 分布

# Step 3：检查推理服务负载
kubectl -n traininfer get pods -l app=<model-service>
# 关注 Pod 数量和 GPU 利用率

# Step 4：检查潮汐状态
kubectl -n traininfer-training get cm traininfer-tidal-admission -o yaml
# 确认设备池是否被冻结（冻结期间推理容量可能不足）

# Step 5：对比历史压测记录
# /benchmark 页面 → 勾选两条历史记录 → 对比分析
# 关注条件是否一致（模型、设备池、并发、请求数）
```

**决策树**：

```
SLO 未达标
│
├─ TTFT P99 超标
│  ├─ 并发过高（超出当前容量）
│  │  └─ 降低并发 或 扩容推理副本
│  │     使用 /benchmark 调整并发重跑
│  │
│  ├─ 潮汐冻结导致容量不足
│  │  └─ 等待低谷解冻 或 手动扩容
│  │
│  └─ 模型加载慢（冷启动）
│     └─ 增加预热请求 或 使用更小的 batch
│
├─ 吞吐低于目标
│  ├─ GPU 利用率不足
│  │  └─ 检查并发和 batch size 配置
│  │     参考 capacity.md 中的单卡吞吐基线
│  │
│  └─ 设备性能差异
│     └─ 跨卡对比：勾选两条不同设备池的压测记录
│        确认是否设备瓶颈，考虑换更快的卡
│
└─ 错误率升高
   ├─ 5xx 比例 > 5%
   │  └─ 检查推理 Pod 日志
   │     常见：OOM、超时、模型文件损坏
   │
   └─ 请求被拒绝（429）
      └─ 网关限流
         检查 inference-gateway 配置
```

**处理方案**：

1. 调参：降低并发、调整 batch size、增大 KV 池
2. 扩容：增加推理副本数
3. 换卡：跨设备对比后选择性能更优的设备池
4. 调整 SLO：如果业务可接受，适当放宽 TTFT 上限

---

### 2.5 P2：审计日志磁盘 > 80%

**触发条件**：`AuditLogLarge` 告警（audit.log > 8 MB）。

**影响**：磁盘空间不足可能导致控制台或训练日志写入失败。

**响应时限**：1 工作日内处理。

**排查路径**：

```bash
# Step 1：检查 audit.log 大小
ls -lh <DATA_DIR>/audit.log
# DATA_DIR 默认为 tmp/console，或 PVC 挂载路径

# Step 2：检查磁盘使用率
df -h <DATA_DIR>

# Step 3：检查审计日志内容（确认是否有异常高频写入）
tail -20 <DATA_DIR>/audit.log
# 关注：是否有自动化脚本高频调用 POST 接口
```

**处理方案**：

```bash
# 方案 A：手动轮转（audit.log 超过 10 MiB 时自动轮转为 audit.log.1）
# 如果自动轮转未触发，手动执行：
mv <DATA_DIR>/audit.log <DATA_DIR>/audit.log.1

# 方案 B：清理旧审计日志
# 保留最近 30 天的审计日志（按业务需求调整）
find <DATA_DIR> -name "audit.log.*" -mtime +30 -delete

# 方案 C：扩容磁盘
# 如果是 PVC，调整 storageClass 和 PVC size
# 如果是本地磁盘，考虑迁移到更大磁盘或网络存储

# 方案 D：接入集中日志（推荐长期方案）
# 将 audit.log 通过 Filebeat / Fluentd 发送到 Loki / Elasticsearch
# 本地仅保留最近 7 天
```

**预防**：

- 生产环境启用审计日志后，应配置集中日志采集
- 监控 `audit.log` 文件增长速率，提前预警
- 定期清理超过保留期的审计日志文件

---

## 3. 故障排查流程

### 3.1 分层排查模型

平台架构分为四层，排查时从外到内逐层缩小范围：

```
┌─────────────────────────────────────────────┐
│  第 1 层：控制台（console）                    │
│  HTTP 服务、API、页面、认证                    │
├─────────────────────────────────────────────┤
│  第 2 层：API / 指标                          │
│  /healthz、/readyz、/metrics、审计日志         │
├─────────────────────────────────────────────┤
│  第 3 层：控制器（operator）                    │
│  Reconciler、潮汐决策、租约、gang 调度          │
├─────────────────────────────────────────────┤
│  第 4 层：节点 / 设备                          │
│  GPU/CPU、驱动、设备插件、NCCL/网络             │
└─────────────────────────────────────────────┘
```

### 3.2 第 1 层：控制台排查

```bash
# 1. 检查 Pod 状态
kubectl -n traininfer get pods -l app.kubernetes.io/component=console

# 2. 查看 console 日志（结构化 JSON）
kubectl -n traininfer logs deploy/traininfer-console --tail=200
# 关注：level=error 或 level=warn 的行

# 3. 检查健康端点
kubectl -n traininfer exec deploy/traininfer-console -- \
  wget -qO- http://127.0.0.1:8765/healthz

# 4. 检查就绪端点
kubectl -n traininfer exec deploy/traininfer-console -- \
  wget -qO- http://127.0.0.1:8765/readyz

# 5. 检查指标端点
kubectl -n traininfer exec deploy/traininfer-console -- \
  wget -qO- http://127.0.0.1:8765/metrics

# 6. 检查审计日志（启用认证时）
kubectl -n traininfer exec deploy/traininfer-console -- \
  ls -la /app/tmp/console/audit.log

# 7. 检查环境变量
kubectl -n traininfer exec deploy/traininfer-console -- env | grep TRAININFER
```

**常见问题**：

| 现象 | 可能原因 | 排查命令 |
|---|---|---|
| 页面 503 | 未配置 `--kube-context` | `kubectl exec ... -- env \| grep TRAININFER` |
| API 401 | 认证 token 错误 | `curl -H "Authorization: Bearer <token>" ...` |
| 作业"已中断" | 进程重启 | `kubectl logs` 查看启动时间，检查点是否可续跑 |
| 压测 409 | 已有压测在进行 | 等待当前压测完成或取消 |

### 3.3 第 2 层：API / 指标排查

```bash
# 1. 检查 HTTP 请求指标
curl -s http://<console>/metrics | grep platform_http_requests_total
# 关注：status="5xx" 的比例

# 2. 检查请求延迟分布
curl -s http://<console>/metrics | grep platform_http_request_duration_seconds
# 关注：path="/api/benchmark" 的 P99（bucket le="0.5" 的累计）

# 3. 检查活跃作业数
curl -s http://<console>/metrics | grep platform_jobs_active
curl -s http://<console>/metrics | grep platform_jobs_total

# 4. 检查压测次数
curl -s http://<console>/metrics | grep platform_benchmarks_total

# 5. 检查运行时间
curl -s http://<console>/metrics | grep platform_uptime_seconds

# 6. 检查构建信息
curl -s http://<console>/metrics | grep platform_build_info
```

**指标解读**：

| 指标 | 类型 | 标签 | 说明 |
|---|---|---|---|
| `platform_http_requests_total` | Counter | method, path, status | HTTP 请求总数 |
| `platform_http_request_duration_seconds` | Histogram | path | 请求延迟分布 |
| `platform_jobs_active` | Gauge | — | 活跃训练作业数 |
| `platform_jobs_total` | Gauge | status | 各状态作业数 |
| `platform_benchmarks_total` | Counter | — | 压测运行总次数 |
| `platform_uptime_seconds` | Gauge | — | 进程运行时间（秒） |
| `platform_build_info` | Gauge | version | 构建版本号 |

### 3.4 第 3 层：控制器排查

```bash
# 1. 检查 operator Pod 状态
kubectl -n traininfer get pods -l app.kubernetes.io/component=operator

# 2. 查看 operator 日志
kubectl -n traininfer logs deploy/traininfer-operator --tail=200
# 关注：Reconciler error、lease、reclaim、gang 相关日志

# 3. 检查 CRD 状态
kubectl -n traininfer-training get traininferjobs -o wide
# 关注：PHASE、REASON、AGE

# 4. 检查潮汐准入门禁
kubectl -n traininfer-training get cm traininfer-tidal-admission -o yaml

# 5. 检查 Volcano 调度状态（训练场景）
kubectl -n traininfer-training get vcjob
# 关注：STATE、MINMEMBERS、AGE

# 6. 检查 ServiceAccount 权限
kubectl -n traininfer auth can-i create traininferjobs \
  --as=system:serviceaccount:traininfer:traininfer-operator
```

**常见问题**：

| 现象 | 可能原因 | 排查命令 |
|---|---|---|
| Reconciler 报错 | CRD 字段不合法 | `kubectl get tij <name> -o yaml` 检查 spec |
| 租约未获取 | 旧控制器未释放 | 查看 `status.lease` 字段 |
| gang 调度失败 | 资源不足 | `kubectl describe vcjob` 查看 Events |
| 潮汐门禁未更新 | operator 权限不足 | 检查 RBAC RoleBinding |

### 3.5 第 4 层：节点 / 设备排查

```bash
# 1. 检查节点状态
kubectl get nodes -o wide
# 关注：STATUS（Ready / NotReady）、ALLOCATED 资源

# 2. 检查节点设备资源
kubectl get nodes -o custom-columns=\
NAME:.metadata.name,\
GPU:.status.allocatable.'nvidia\.com/gpu',\
ASCEND:.status.allocatable.'huawei\.com/Ascend910',\
LABELS:.metadata.labels.'traininfer\.io/accelerator'

# 3. 检查 GPU 状态（需要节点 exec 权限）
kubectl exec <node-pod> -- nvidia-smi
# 关注：GPU-Util、Memory-Usage、ECC 错误

# 4. 检查 GPU 健康
kubectl exec <node-pod> -- nvidia-smi -q -d ECC,ROW_REMAPPER,TEMPERATURE
# 关注：ECC 错误计数、温度（> 85°C 预警）

# 5. 检查设备插件
kubectl get pods -n kube-system -l k8s-app=nvidia-device-plugin
# 或 ascend-device-plugin

# 6. 检查节点标签
kubectl get nodes --show-labels | grep traininfer.io
# 确认 traininfer.io/accelerator 和 traininfer.io/accelerator-model
```

**常见问题**：

| 现象 | 可能原因 | 排查命令 |
|---|---|---|
| GPU 不可分配 | 设备插件未运行 | 检查 device-plugin Pod 状态 |
| 节点 NotReady | kubelet 故障 / 资源耗尽 | `kubectl describe node` 查看 Conditions |
| ECC 错误增加 | GPU 硬件故障 | 标记节点 NotReady，维修后重跑基准 |
| 温度过高 | 散热不足 | 检查机房温度 / 风扇转速 |

### 3.6 综合决策树

```
用户报告问题
│
├─ "页面打不开 / 503"
│  ├─ 第 1 层：console Pod 状态？
│  │  ├─ Pod 不存在 → 检查 helm release 状态
│  │  ├─ Pod CrashLoopBackOff → kubectl logs --previous
│  │  └─ Pod Running 但 503 → 检查 /readyz
│  │
│  └─ 第 2 层：/readyz 哪个 check 失败？
│     ├─ cluster=error → 第 1 层：kube-context 配置
│     ├─ inference=error → 第 3 层：推理 Deployment 状态
│     └─ jobs=error → 第 2 层：检查 DATA 目录权限
│
├─ "训练作业不动了"
│  ├─ 第 3 层：operator 日志？
│  │  ├─ Reconciler 报错 → 检查 CRD spec
│  │  └─ 无报错 → 第 4 层：节点 / GPU 状态
│  │
│  └─ 第 4 层：Worker Pod 日志？
│     ├─ NCCL hang → 标记节点不健康
│     ├─ OOM → 调整显存预算
│     └─ 检查点目录不可写 → 检查 PVC
│
├─ "推理变慢了"
│  ├─ 第 2 层：/metrics 延迟分布？
│  │  ├─ P99 突然升高 → 第 3 层：潮汐状态？
│  │  └─ P99 持续偏高 → 第 4 层：GPU 利用率？
│  │
│  └─ 第 3 层：潮汐门禁是否冻结？
│     ├─ 冻结 → 等待低谷解冻
│     └─ 未冻结 → 第 4 层：节点 / GPU 健康
│
└─ "潮汐交接超时"
   ├─ 第 3 层：operator 日志？
   │  ├─ 设备回收未完成 → 检查租约状态
   │  └─ 扩容未提交 → 检查 RBAC 权限
   │
   └─ 第 4 层：目标节点 GPU 空闲？
      ├─ 不空闲 → 等待 GPU 释放
      └─ 空闲 → 检查镜像拉取 / 权重加载时间
```

---

## 4. 回滚策略

### 4.1 软件回滚

**场景**：升级后出现异常行为（新 bug、配置错误、性能退化）。

**前置条件**：`helm history` 中有可回滚的 revision。

**步骤**：

```bash
# 1. 查看历史 revision
helm history traininfer -n traininfer
# 输出示例：
# REVISION  UPDATED                  NAME          STATUS        CHART
# 3         2026-11-30 08:00:00      traininfer    deployed      0.2.0
# 2         2026-11-29 14:00:00      traininfer    superseded  0.1.0  ← 目标
# 1         2026-11-29 10:00:00      traininfer    superseded  0.1.0

# 2. 回滚到目标 revision
helm rollback traininfer 2 -n traininfer --wait --timeout 120s

# 3. 验证
kubectl -n traininfer get pods -l app.kubernetes.io/part-of=traininfer
curl -s http://<console>/metrics | grep platform_build_info
# 期望：version 回到 0.1.0
```

**注意事项**：

- `helm rollback` 会创建一个新的 revision（不会复用旧 revision）
- 回滚后 `helm history` 会多出一行（新 revision 指向旧版本）
- 如果升级修改了 CRD，回滚不会自动降级 CRD（CRD 不受 Helm 管理）
  - 如需手动降级 CRD：`kubectl apply -f deploy/crd/<old-version>.yaml`
- 回滚 operator 时，`Recreate` 策略会先停止旧 Pod 再启动新 Pod
  - 短暂影响：潮汐决策暂停（秒级），Reconciler 暂停

**验证**：

| 检查项 | 命令 | 期望 |
|---|---|---|
| 版本回退 | `curl /metrics \| grep platform_build_info` | 旧版本号 |
| Pod Ready | `kubectl get pods` | 全部 `READY 1/1` |
| 功能正常 | `curl /readyz` | 200 `{"status":"ready"}` |
| 作业不受影响 | `kubectl get tij` | 进行中的作业状态未变 |

### 4.2 数据回滚

**场景**：训练数据损坏、模型产物被错误覆盖、检查点丢失。

**原则**：数据回滚以检查点为粒度，模型产物为版本单元。

#### 检查点恢复

```bash
# 1. 确认最近的 committed 检查点
kubectl -n traininfer-training exec <worker-pod> -- \
  ls -la /traininfer-logs/checkpoints/
# 或检查 PVC 上的检查点目录
# 每个检查点目录包含：
#   step-N/
#     manifest.json    # 元数据（步数、时间戳、权重版本）
#     committed        # 提交标记（存在 = 已提交）
#     shards/          # 权重分片

# 2. 确认 latest.json 指针
kubectl -n traininfer-training exec <worker-pod> -- \
  cat /traininfer-logs/checkpoints/latest.json
# 期望：{"step": N, "version": "...", "sha256": "..."}

# 3. 从检查点恢复训练
# 在训练启动参数中添加：
#   --resume-step <N>
#   --store-dir /traininfer-logs/checkpoints
# 训练脚本会读取 latest.json 指向的检查点，验证 sha256 后恢复
```

**验证**：

- 恢复后 `weights_changed` 继续单调推进
- 检查点 sha256 校验通过
- 旧 epoch 的采样/回执被拒（STALE_EPOCH 计数 > 0 属预期）

**注意**：

- 不要强制加载 sha256 不匹配的检查点
- 部分写入的检查点（无 `committed` 标记）不应使用
- 检查点恢复后，数据游标需要重放（新 epoch）

#### 模型产物恢复

```bash
# 1. 确认模型 PVC 上的产物
kubectl -n traininfer get pvc <model-pvc-name>
# 或检查对象存储（S3 / MinIO）中的备份

# 2. 从备份恢复
# 如果是 PVC：
#   从 PVC snapshot 恢复（参见 backup.md）
# 如果是对象存储：
#   从对象存储下载覆盖 PVC 内容

# 3. 验证产物完整性
# 如果部署时启用了 manifest 校验：
#   model-manifest.json 中的 SHA-256 必须与产物匹配
#   不匹配时 Init Container 会阻止副本就绪
```

### 4.3 配置回滚

**场景**：配置变更（认证模式、日志级别、潮汐策略）引入问题。

**方法**：通过 Helm values 覆盖回退。

```bash
# 1. 查看当前配置
helm get values traininfer -n traininfer
# 或
helm get manifest traininfer -n traininfer | grep -A5 "TRAININFER_AUTH_MODE"

# 2. 回滚配置
helm upgrade traininfer ./deploy/helm/traininfer \
  --namespace traininfer \
  --set console.env.authMode=none \  # 回退到默认认证模式
  --set console.env.logLevel=info \  # 回退到默认日志级别
  --wait

# 3. 验证
kubectl -n traininfer exec deploy/traininfer-console -- env | grep TRAININFER
```

**Kustomize overlay 切换**（如使用 Kustomize 管理配置）：

```bash
# 1. 确认当前 overlay
ls deploy/kustomize/
# 期望：base/、staging/、production/

# 2. 切换 overlay
# 回退到 base（默认配置）：
kubectl apply -k deploy/kustomize/base/

# 回退到 staging：
kubectl apply -k deploy/kustomize/staging/
```

**验证**：

| 检查项 | 命令 | 期望 |
|---|---|---|
| 环境变量 | `kubectl exec ... -- env \| grep TRAININFER` | 回退后的值 |
| Pod 重启 | `kubectl get pods` | 滚动更新完成 |
| 功能正常 | `curl /readyz` | 200 |

---

## 5. 附录

### 5.1 常用命令速查

```bash
# --- 部署管理 ---
helm list -n traininfer
helm history traininfer -n traininfer
helm status traininfer -n traininfer
helm get values traininfer -n traininfer

# --- Pod 管理 ---
kubectl -n traininfer get pods -l app.kubernetes.io/part-of=traininfer -w
kubectl -n traininfer describe pod <pod-name>
kubectl -n traininfer logs <pod-name> --tail=200
kubectl -n traininfer logs <pod-name> --previous
kubectl -n traininfer exec <pod-name> -- <command>

# --- 健康检查 ---
curl http://<console>/healthz
curl http://<console>/readyz
curl http://<console>/metrics

# --- 训练作业 ---
kubectl -n traininfer-training get tij -o wide
kubectl -n traininfer-training get tij <name> -o yaml
kubectl -n traininfer-training describe tij <name>
kubectl -n traininfer-training get vcjob

# --- 潮汐 ---
kubectl -n traininfer-training get cm traininfer-tidal-admission -o yaml
kubectl -n traininfer logs deploy/traininfer-operator --tail=100

# --- 节点 / GPU ---
kubectl get nodes -o wide
kubectl get nodes --show-labels | grep traininfer.io
kubectl exec <node-pod> -- nvidia-smi
kubectl exec <node-pod> -- nvidia-smi -q -d ECC,ROW_REMAPPER,TEMPERATURE

# --- 审计日志 ---
kubectl -n traininfer exec deploy/traininfer-console -- \
  tail -20 /app/tmp/console/audit.log
```

### 5.2 升级联系人

| 级别 | 条件 | 联系人 | 响应时限 |
|---|---|---|---|
| P0 | 推理服务不可用 / 数据丢失 | 平台负责人（on-call） | 5 分钟 |
| P1 | 训练卡住 / 潮汐超时 | 平台团队 | 15 分钟 |
| P2 | SLO 未达标 / 容量预警 | 平台团队 | 1 工作日 |
| P3 | 配置优化 / 功能建议 | 平台团队 | 1 周 |

### 5.3 相关文档

| 文档 | 说明 |
|---|---|
| [alerts.md](alerts.md) | 告警规则（Prometheus 表达式 + 阈值 + 级别） |
| [troubleshooting.md](troubleshooting.md) | 故障排查（唤醒 OOM、慢节点、Bubble 率、检查点、潮汐） |
| [recovery_drill.md](recovery_drill.md) | 恢复演练（检查点恢复、租约接管、OOM 回滚、潮汐中断） |
| [slo.md](slo.md) | SLO 定义（服务级 SLO、错误预算策略、指标映射） |
| [capacity.md](capacity.md) | 容量规划（设备池容量模型、扩缩容策略、容量告警） |
| [backup.md](backup.md) | 备份恢复（备份策略、RPO/RTO、恢复演练） |
| [prometheus-rules.yaml](prometheus-rules.yaml) | Prometheus AlertManager 规则 |
| [../docs/PRODUCTION-READINESS.md](../docs/PRODUCTION-READINESS.md) | 发布门槛定义 |
