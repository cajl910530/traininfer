# 备份恢复（Backup & Recovery）

> 定义训推一体化平台的数据备份策略、恢复点目标（RPO）、
> 恢复时间目标（RTO）和恢复演练。
>
> 相关文档：[recovery_drill.md](recovery_drill.md) 恢复演练
> · [runbook.md](runbook.md) 运维手册 · [slo.md](slo.md) SLO 定义

---

## 目录

1. [备份策略](#1-备份策略)
2. [恢复目标](#2-恢复目标)
3. [恢复流程](#3-恢复流程)
4. [恢复演练](#4-恢复演练)
5. [备份验证](#5-备份验证)

---

## 1. 备份策略

### 1.1 备份对象总览

| 数据 | 位置 | 频率 | 保留 | 方法 | RPO | RTO |
|---|---|---|---|---|---|---|
| 训练检查点 | PVC（`/traininfer-logs/checkpoints/`） | 每 N 步 | 最近 5 个 | PVC snapshot | ≤ N 步 | ≤ 5 min |
| 模型产物 | PVC（`/models/`）+ 对象存储 | 每次发布 | 永久 | PVC + 对象存储复制 | 0 | ≤ 10 min |
| 作业历史 | 控制台 `DATA` 目录 | 每小时 | 30 天 | tar 打包 | 1 小时 | ≤ 15 min |
| 压测记录 | 控制台 `DATA` 目录 | 每小时 | 90 天 | tar 打包 | 1 小时 | ≤ 15 min |
| 审计日志 | 控制台 `DATA/audit.log` | 实时 | 180 天 | 集中日志（Loki/ES） | 实时 | ≤ 30 min |
| K8s 状态 | etcd | 每日 | 7 天 | etcd snapshot | 1 天 | ≤ 1 小时 |
| Helm 配置 | Git 仓库 | 每次变更 | 永久 | Git | 实时 | 即时 |
| 潮汐决策状态 | ConfigMap（`traininfer-tidal-admission`） | 每次决策 | 30 天 | ConfigMap + 集中日志 | 实时 | ≤ 15 min |

### 1.2 训练检查点备份

**存储位置**：PVC 挂载的 `/traininfer-logs/checkpoints/<job-id>/`

**目录结构**：

```
checkpoints/
└── <job-id>/
    ├── step-1/
    │   ├── manifest.json      # 元数据（步数、时间戳、权重版本、sha256）
    │   ├── committed          # 提交标记（存在 = 已提交，可恢复）
    │   └── shards/            # 权重分片文件
    ├── step-2/
    │   ├── manifest.json
    │   ├── committed
    │   └── shards/
    ├── ...
    └── latest.json            # 指针：{"step": N, "version": "...", "sha256": "..."}
```

**保留策略**：

- 保留最近 5 个 committed 检查点
- 删除策略：从最旧的 step-N 目录开始删除，保留 `latest.json` 指向的检查点
- 部分写入的检查点（无 `committed` 标记）由 `recover_partial` 自动清理
- `latest.json` 指针只前进不回退（单调递增）

**备份方法**：

```bash
# 方法 1：PVC Snapshot（推荐，K8s 原生）
# 创建 VolumeSnapshot
cat <<EOF | kubectl apply -f -
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata:
  name: checkpoint-snapshot-$(date +%Y%m%d-%H%M%S)
  namespace: traininfer-training
spec:
  source:
    persistentVolumeClaimName: <checkpoint-pvc-name>
EOF

# 创建 VolumeSnapshotClass（如未配置）
cat <<EOF | kubectl apply -f -
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshotClass
metadata:
  name: traininfer-checkpoint-snapshot
  annotations:
    snapshot.storage.kubernetes.io/is-default-class: "true"
driver: <storage-driver>  # 如 csi-aws, csi-azure
deletionPolicy: Delete
EOF

# 列出快照
kubectl get volumesnapshots -n traininfer-training

# 从快照恢复
cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: checkpoint-restored-pvc
  namespace: traininfer-training
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: <size>
  dataSource:
    name: checkpoint-snapshot-<timestamp>
    kind: VolumeSnapshot
    apiGroup: snapshot.storage.k8s.io
EOF
```

```bash
# 方法 2：手动 tar（适用于小规模 / 本地开发）
# 从 PVC 挂载点打包
tar -czf /backup/checkpoints-$(date +%Y%m%d-%H%M%S).tar.gz \
  -C /traininfer-logs/checkpoints .

# 验证
tar -tzf /backup/checkpoints-*.tar.gz | head -20
```

**检查点完整性验证**：

```bash
# 验证 latest.json 指向的检查点
LATEST_STEP=$(cat /traininfer-logs/checkpoints/<job-id>/latest.json | jq -r .step)
CHECKPOINT_DIR="/traininfer-logs/checkpoints/<job-id>/step-$LATEST_STEP"

# 检查 committed 标记
test -f "$CHECKPOINT_DIR/committed" && echo "OK" || echo "MISSING"

# 验证 sha256
MANIFEST_SHA=$(jq -r .sha256 "$CHECKPOINT_DIR/manifest.json")
ACTUAL_SHA=$(cat "$CHECKPOINT_DIR"/shards/* | sha256sum | awk '{print $1}')
[ "$MANIFEST_SHA" = "$ACTUAL_SHA" ] && echo "SHA256 OK" || echo "SHA256 MISMATCH"
```

### 1.3 模型产物备份

**存储位置**：
- 主存储：PVC（`/models/`），挂载到推理 Deployment
- 备份：对象存储（S3 / MinIO / GCS），永久保留

**备份方法**：

```bash
# 方法 1：对象存储复制（推荐）
# 使用 s3cmd / aws cli / gcloud 将 PVC 内容复制到对象存储
aws s3 sync /models/ s3://traininfer-models/$(date +%Y%m%d)/ \
  --only-show-errors

# 方法 2：PVC snapshot
# 同检查点备份方法

# 方法 3：模型 manifest 校验
# 生成 manifest（导出完成后执行一次）
python scripts/model_manifest.py <模型导出目录>
# 输出 model-manifest.json + SHA-256
# 将 manifest 与模型产物一起备份到对象存储
```

**模型版本管理**：

| 字段 | 说明 |
|---|---|
| 模型名 | 服务模型名（如 `llama-3-8b`） |
| 产物 SHA-256 | `model-manifest.json` 的 SHA-256（部署时填写） |
| 推理镜像 | Docker 镜像 digest（如 `sha256:abc123...`） |
| 设备池 | 目标设备（如 `nvidia-a100`） |
| 时间戳 | 模型发布时间 |

**恢复**：

```bash
# 从对象存储恢复
aws s3 sync s3://traininfer-models/<timestamp>/ /models/

# 验证 manifest
# 部署时 Init Container 自动校验 model-manifest.json
# 校验失败时副本不就绪
```

### 1.4 作业历史与压测记录备份

**存储位置**：控制台 `DATA` 目录（默认 `tmp/console/`）

**目录结构**：

```
DATA/
├── audit.log              # 审计日志（JSON Lines）
├── audit.log.1            # 轮转后的审计日志
├── idempotency.json       # 幂等键存储
├── <job-id-1>/
│   ├── job.json           # 作业元数据
│   ├── worker.log         # Worker 日志
│   └── checkpoints/       # 检查点
├── <job-id-2>/
│   ├── ...
└── benchmark/             # 压测记录
    └── history.json       # 最近 50 次压测
```

**备份方法**：

```bash
# 每小时 tar 打包（cron job）
0 * * * * tar -czf /backup/console-data-$(date +\%Y\%m\%d-\%H).tar.gz \
  -C <DATA_DIR> . 2>/dev/null

# 保留策略
# 作业历史：30 天
find /backup -name "console-data-*.tar.gz" -mtime +30 -delete

# 压测记录：90 天（单独打包时）
find /backup -name "benchmark-*.tar.gz" -mtime +90 -delete
```

**恢复**：

```bash
# 恢复整个 DATA 目录
tar -xzf /backup/console-data-<timestamp>.tar.gz -C <DATA_DIR>

# 恢复单个作业
tar -xzf /backup/console-data-<timestamp>.tar.gz -C /tmp/restore <job-id>/
cp -r /tmp/restore/<job-id>/ <DATA_DIR>/
```

### 1.5 审计日志备份

**存储位置**：控制台 `DATA/audit.log`（JSON Lines 格式）

**格式**：

```json
{"ts": "2026-11-30T08:00:00.123Z", "method": "POST", "path": "/api/jobs", "status": 202, "user": "admin", "detail": "job=my-rl-test"}
```

**轮转策略**：

- 单个文件超过 10 MiB 时自动轮转为 `audit.log.1`
- `audit.log.1` 被下一个轮转覆盖
- 本地仅保留当前 + 1 个轮转文件（约 20 MiB）

**集中日志备份**（推荐）：

```yaml
# Filebeat 配置（采集 audit.log 发送到 Loki）
filebeat.inputs:
  - type: filestream
    paths:
      - /app/tmp/console/audit.log
    parsers:
      - json:
          json_keys_under_root: true

output.loki:
  url: http://loki:3100/loki/api/v1/push
  tenant_id: traininfer
```

```yaml
# Loki 保留策略（180 天）
limits_config:
  retention_period: 180d
```

**恢复**：

```bash
# 从 Loki 查询审计日志
# 时间范围：最近 7 天
# 查询：{job="traininfer-console"} | level="info" and msg="job submitted"

# 从集中日志导出到本地
curl -s "http://loki:3100/loki/api/v1/query_range" \
  -d 'query={job="traininfer-console"}' \
  -d 'start='$(date -d "7 days ago" +%s)000000000' \
  -d 'end='$(date +%s)000000000' | \
  jq -r '.data.result[].values[][1]' > audit.log-restored
```

### 1.6 K8s 状态备份（etcd）

**适用场景**：集群灾难恢复（etcd 数据丢失）。

```bash
# etcd snapshot（需要集群管理员权限）
ETCDCTL_API=3 etcdctl snapshot save /backup/etcd-$(date +%Y%m%d-%H%M%S).db \
  --endpoints=https://127.0.0.1:2379 \
  --cacert=/etc/kubernetes/pki/etcd/ca.crt \
  --cert=/etc/kubernetes/pki/etcd/server.crt \
  --key=/etc/kubernetes/pki/etcd/server.key

# 恢复（集群不可用时）
ETCDCTL_API=3 etcdctl snapshot restore /backup/etcd-<timestamp>.db \
  --data-dir=/var/lib/etcd-restored

# 保留 7 天
find /backup -name "etcd-*.db" -mtime +7 -delete
```

**注意**：
- etcd 恢复是最后手段，会丢失未备份的运行时状态
- 恢复后需验证 CRD、Job、Deployment 等关键资源
- 建议配合 Kubernetes 的 `kubectl get all -o yaml > backup.yaml` 作为补充

---

## 2. 恢复目标

### 2.1 RPO（Recovery Point Objective）

RPO 定义：数据丢失的最大可接受量。

| 数据 | RPO | 说明 |
|---|---|---|
| 训练检查点 | ≤ N 步 | N = checkpointEvery 间隔（通常 1-10 步） |
| 模型产物 | 0 | 每次发布立即备份，无数据丢失 |
| 作业历史 | 1 小时 | 每小时备份一次 |
| 压测记录 | 1 小时 | 每小时备份一次 |
| 审计日志 | 实时 | 实时流式传输到集中日志 |
| K8s 状态 | 1 天 | 每日 etcd snapshot |

### 2.2 RTO（Recovery Time Objective）

RTO 定义：从故障发生到服务恢复的最大可接受时间。

| 数据 | RTO | 说明 |
|---|---|---|
| 检查点恢复 | ≤ 5 min | 从 PVC snapshot 恢复 + 训练进程重启 |
| 模型恢复 | ≤ 10 min | 从对象存储恢复 + 推理 Deployment 重启 |
| 作业历史恢复 | ≤ 15 min | 从 tar 包恢复 DATA 目录 |
| 审计日志恢复 | ≤ 30 min | 从集中日志导出 |
| K8s 状态恢复 | ≤ 1 小时 | etcd snapshot 恢复 + 集群重建 |

### 2.3 RPO/RTO 与 SLO 的关系

| SLO | RPO 影响 | RTO 影响 |
|---|---|---|
| 检查点保存成功率 100% | 检查点 RPO 必须 ≤ N 步 | 检查点恢复 RTO ≤ 5 min |
| 推理可用性 99.9% | 模型产物 RPO = 0 | 模型恢复 RTO ≤ 10 min |
| 训练作业完成率 ≥ 95% | 检查点 RPO ≤ N 步 | 检查点恢复 RTO ≤ 5 min |

---

## 3. 恢复流程

### 3.1 检查点恢复流程

**触发条件**：训练作业故障（节点故障、OOM、进程崩溃）后需要恢复。

```
时间线（目标 ≤ 5 min）：
T+0min  确认故障（告警 / 手动检查）
T+1min  确认最近的 committed 检查点（latest.json）
T+2min  验证检查点完整性（sha256）
T+3min  从检查点恢复训练（--resume-step N）
T+5min  验证恢复成功（weights_changed 单调推进）
```

**步骤**：

```bash
# 1. 确认故障
kubectl -n traininfer-training get tij <job-name> -o yaml
# status.phase 应为 Failed 或 Recovering

# 2. 查找最近 committed 检查点
CHECKPOINT_DIR="/traininfer-logs/checkpoints/<job-id>"
LATEST_STEP=$(cat $CHECKPOINT_DIR/latest.json | jq -r .step)
echo "最近检查点：step-$LATEST_STEP"

# 3. 验证检查点
test -f "$CHECKPOINT_DIR/step-$LATEST_STEP/committed" && echo "committed OK"
MANIFEST_SHA=$(jq -r .sha256 "$CHECKPOINT_DIR/step-$LATEST_STEP/manifest.json")
ACTUAL_SHA=$(cat "$CHECKPOINT_DIR/step-$LATEST_STEP"/shards/* | sha256sum | awk '{print $1}')
[ "$MANIFEST_SHA" = "$ACTUAL_SHA" ] && echo "SHA256 OK" || echo "SHA256 MISMATCH - 使用上一个检查点"

# 4. 恢复训练
# 修改作业配置，添加 --resume-step $LATEST_STEP
# 重新提交作业
kubectl -n traininfer-training apply -f <modified-job.yaml>

# 5. 验证恢复
# 等待 2-3 个训练步
# 确认 weights_changed 继续单调推进
# 确认旧 epoch 的采样/回执被拒（STALE_EPOCH > 0 属预期）
```

**故障分支**：

| 情况 | 处理 |
|---|---|
| sha256 不匹配 | 不使用该检查点，回退到上一个 committed 检查点 |
| 无 committed 检查点 | 从头开始（无恢复点），记录事故 |
| 检查点目录损坏 | 从 PVC snapshot 恢复 |
| PVC 不可用 | 从对象存储备份恢复检查点 |

### 3.2 模型产物恢复流程

**触发条件**：模型 PVC 数据损坏、推理 Deployment 异常。

```
时间线（目标 ≤ 10 min）：
T+0min  确认故障（推理 5xx / 模型加载失败）
T+2min  确认备份版本（对象存储中的模型产物）
T+3min  从对象存储恢复模型产物到 PVC
T+7min  重启推理 Deployment
T+10min 验证推理服务恢复（/health + 压测）
```

**步骤**：

```bash
# 1. 确认故障
kubectl -n traininfer get pods -l app=<model-service>
# 关注：CrashLoopBackOff、OOMKilled、权重加载失败

# 2. 确认备份版本
# 查看部署注解中的模型产物 SHA-256
kubectl -n traininfer get deploy <model-service> -o yaml | grep model-revision

# 3. 从对象存储恢复
aws s3 sync s3://traininfer-models/<timestamp>/ /models/
# 验证 manifest
python scripts/model_manifest.py /models/
# 对比 SHA-256 与部署注解一致

# 4. 重启 Deployment
kubectl -n traininfer rollout restart deploy <model-service>
kubectl -n traininfer rollout status deploy <model-service> --timeout=300s

# 5. 验证
curl -s http://<inference>/health
# 运行简单压测验证 TTFT
```

### 3.3 控制台 DATA 目录恢复流程

**触发条件**：控制台数据目录损坏（磁盘故障、误删除）。

```
时间线（目标 ≤ 15 min）：
T+0min  确认故障（控制台无法启动 / 数据丢失）
T+2min  查找最近的 tar 备份
T+3min  停止控制台
T+5min  从 tar 恢复 DATA 目录
T+10min 重启控制台
T+15min 验证数据完整性（作业列表、压测历史）
```

**步骤**：

```bash
# 1. 查找备份
ls -lt /backup/console-data-*.tar.gz | head -5

# 2. 停止控制台
kubectl -n traininfer scale deploy traininfer-console --replicas=0
# 或本地模式：Ctrl+C

# 3. 恢复
mkdir -p /tmp/restore
tar -xzf /backup/console-data-<timestamp>.tar.gz -C /tmp/restore
cp -r /tmp/restore/* <DATA_DIR>/

# 4. 重启
kubectl -n traininfer scale deploy traininfer-console --replicas=1
# 或本地模式：python console/server.py

# 5. 验证
curl http://<console>/api/jobs
curl http://<console>/api/benchmark/history
```

---

## 4. 恢复演练

### 4.1 演练计划

| 演练 | 频率 | 环境 | 目标 | 通过标准 |
|---|---|---|---|---|
| 检查点恢复 | 每月 1 次 | GPU 环境 | 验证 RTO ≤ 5 min | 恢复后 weights_changed 单调推进 |
| 模型恢复 | 每月 1 次 | GPU 环境 | 验证 RTO ≤ 10 min | 推理服务恢复，TTFT 正常 |
| 控制台数据恢复 | 每季 1 次 | Kind | 验证 RTO ≤ 15 min | 作业列表和压测历史完整 |
| etcd 恢复 | 每季 1 次 | 隔离集群 | 验证 RTO ≤ 1 小时 | CRD 和关键资源恢复 |

### 4.2 演练记录

每次演练必须记录：

```yaml
drill_id: DRILL-20261201-001
type: checkpoint-recovery
date: 2026-12-01T10:00:00Z
operator: <operator-name>
environment: gpu-prod
duration_seconds: 240  # 4 分钟

steps:
  - step: confirm_failure
    time: 10:00:00
    result: ok
  - step: find_checkpoint
    time: 10:01:00
    result: ok
    detail: "step-145, sha256=abc123..."
  - step: verify_checkpoint
    time: 10:02:00
    result: ok
  - step: resume_training
    time: 10:03:00
    result: ok
  - step: verify_recovery
    time: 10:04:00
    result: ok
    detail: "weights_changed monotonic, STALE_EPOCH=3"

metrics:
  rto_seconds: 240  # 4 min < 5 min target
  rpo_steps: 2      # 损失 2 步
  data_integrity: ok

issues: []
# 如有问题：
# issues:
#   - description: "检查点目录权限不足"
#     severity: medium
#     resolution: "修正 PVC 权限"

next_drill: 2027-01-01
```

### 4.3 演练失败处理

```
演练失败
│
├─ 记录失败步骤和原因
├─ 按 troubleshooting.md 对应章节定位
├─ 修复后重新演练
├─ 如果 RTO 超标：
│  ├─ 分析瓶颈（恢复慢的环节）
│  ├─ 优化恢复流程
│  └─ 重新演练
└─ 归档演练记录到 ops/drill-records/
```

---

## 5. 备份验证

### 5.1 定期验证

| 验证 | 频率 | 方法 | 通过标准 |
|---|---|---|---|
| 检查点完整性 | 每日 | sha256 校验 latest.json | 校验通过 |
| 备份可恢复性 | 每月 | 实际恢复演练 | RTO 达标 |
| 对象存储完整性 | 每周 | manifest 校验 | SHA-256 匹配 |
| 集中日志可用性 | 每周 | 查询最近 1 小时日志 | 查询成功 |
| etcd snapshot 可恢复 | 每季 | 隔离集群恢复 | 关键资源恢复 |

### 5.2 自动化验证脚本

```bash
#!/bin/bash
# backup_verify.sh - 备份验证脚本

set -euo pipefail

DATA_DIR="${1:-/app/tmp/console}"
CHECKPOINT_DIR="${2:-/traininfer-logs/checkpoints}"
BACKUP_DIR="${3:-/backup}"

echo "=== 备份验证 $(date -u +%Y-%m-%dT%H:%M:%SZ) ==="

# 1. 检查点验证
if [[ -d "$CHECKPOINT_DIR" ]]; then
  for job_dir in "$CHECKPOINT_DIR"/*/; do
    [[ -f "$job_dir/latest.json" ]] || continue
    LATEST_STEP=$(jq -r .step "$job_dir/latest.json")
    CP_DIR="$job_dir/step-$LATEST_STEP"
    if [[ -f "$CP_DIR/committed" ]]; then
      MANIFEST_SHA=$(jq -r .sha256 "$CP_DIR/manifest.json")
      ACTUAL_SHA=$(cat "$CP_DIR"/shards/* 2>/dev/null | sha256sum | awk '{print $1}')
      if [[ "$MANIFEST_SHA" == "$ACTUAL_SHA" ]]; then
        echo "OK: $job_dir step-$LATEST_STEP sha256 match"
      else
        echo "FAIL: $job_dir step-$LATEST_STEP sha256 mismatch"
      fi
    else
      echo "WARN: $job_dir step-$LATEST_STEP no committed marker"
    fi
  done
else
  echo "SKIP: checkpoint dir not found"
fi

# 2. 备份文件验证
if [[ -d "$BACKUP_DIR" ]]; then
  echo "备份文件列表："
  ls -lh "$BACKUP_DIR"/*.tar.gz 2>/dev/null | tail -10
  # 验证最近的 tar 包可解包
  LATEST_BACKUP=$(ls -t "$BACKUP_DIR"/console-data-*.tar.gz 2>/dev/null | head -1)
  if [[ -n "$LATEST_BACKUP" ]]; then
    if tar -tzf "$LATEST_BACKUP" > /dev/null 2>&1; then
      echo "OK: $LATEST_BACKUP is valid"
    else
      echo "FAIL: $LATEST_BACKUP is corrupted"
    fi
  fi
fi

# 3. 审计日志验证
if [[ -f "$DATA_DIR/audit.log" ]]; then
  SIZE=$(stat -c%s "$DATA_DIR/audit.log" 2>/dev/null || stat -f%z "$DATA_DIR/audit.log")
  LINES=$(wc -l < "$DATA_DIR/audit.log")
  echo "审计日志：$SIZE bytes, $LINES lines"
  # 验证最后一行是有效 JSON
  LAST_LINE=$(tail -1 "$DATA_DIR/audit.log")
  if echo "$LAST_LINE" | jq -e . > /dev/null 2>&1; then
    echo "OK: audit.log last line is valid JSON"
  else
    echo "WARN: audit.log last line is not valid JSON"
  fi
fi

echo "=== 验证完成 ==="
```

### 5.3 备份监控告警

| 告警 | 条件 | 级别 | 说明 |
|---|---|---|---|
| 备份失败 | 最近一次备份任务失败 | critical | 无可用备份 |
| 备份过期 | 最近备份时间 > 2 × 备份频率 | warning | 备份可能丢失 |
| 检查点 sha256 不匹配 | 验证脚本发现 mismatch | critical | 检查点损坏 |
| 备份磁盘空间不足 | 备份目录所在磁盘 > 90% | warning | 备份可能写入失败 |
| 集中日志不可用 | Loki/ES 查询超时 | warning | 审计日志无法查询 |
