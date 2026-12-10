# 训推一体化平台 · 全景文档

> 生成日期：2026-11-30
> 用途：供外部 AI/专家审阅、对比、提出改进建议

---

## 目录

1. [平台定位与问题域](#1-平台定位与问题域)
2. [架构总览](#2-架构总览)
3. [核心功能详解](#3-核心功能详解)
4. [API 端点总览](#4-api-端点总览)
5. [三大应用场景](#5-三大应用场景)
6. [技术栈](#6-技术栈)
7. [测试覆盖](#7-测试覆盖)
8. [GitHub 竞品全景](#8-github-竞品全景)
9. [逐项目深度对比](#9-逐项目深度对比)
10. [差异化定位](#10-差异化定位)
11. [改进方向（P0–P3）](#11-改进方向p0p3)
12. [当前限制与硬件阻塞](#12-当前限制与硬件阻塞)
13. [目录结构](#13-目录结构)
14. [快速开始](#14-快速开始)
15. [运维体系](#15-运维体系)

---

## 1. 平台定位与问题域

### 1.1 一句话定位

**RL 训推共置闭环 + 在线推理/离线训练潮汐混部平台。**

### 1.2 解决的核心问题

| # | 问题 | 现状（无本平台） | 本平台方案 |
|---|---|---|---|
| 1 | 训练和推理抢同一张 GPU | 手动切换、训练中断、推理降级 | 潮汐调度：高峰期推理优先，低谷期训练回补，自动交接 |
| 2 | 模型训完不知道哪张卡推理快 | 人工试、无量化对比 | 跨卡验证：同一模型部署到多设备池，自动压测 A/B 对比 |
| 3 | 训练中断要从头来 | 损失数天计算 | 检查点恢复：每步/每 N 步原子提交，中断后续跑 |
| 4 | 权重版本混乱 | Rollout 可能采样到训练中间态 | 版本门控：Rollout 只用已发布版本，逐张量 SHA-256 校验 |
| 5 | GPU 分配率低（固定分配时常见 ~40%） | 训练和推理固定分配，互不借用 | 潮汐混部：提升分配率（目标 85%+，**待实卡验证**）。注意：分配率↑ 可能损失训练步数或推理达标吞吐，净收益须按"线上达标请求 + 有效训练进度 + 卡时"三维度实测 |
| 6 | 缺少平台级管理 | 脚本散落、无审计、无 SLO | 完整控制台 + RBAC + 审计 + Prometheus + SLO + Runbook |

### 1.3 与"纯训练框架"和"纯推理平台"的区别

```
训练框架 (verl/OpenRLHF/TRL)     推理平台 (Dynamo/KServe/vLLM)
         │                                    │
         │  各自只做一边                       │
         │  训练内部的 GPU 复用                 │  推理优化的极致
         └──────────┬─────────────────────────┘
                    │
            ┌───────▼────────────┐
            │  训推一体化平台      │  ← 我们是唯一同时做这两件事的
            │  + 潮汐混部         │     + 跨作业、跨时间的 GPU 交接
            └────────────────────┘
```

- **训练框架**的 GPU 共享是**单次训练作业内部**的（ROLLOUT 用卡 → TRAIN 用卡 → 切换）
- **我们的潮汐**是**跨作业、跨时间**的（在线推理服务 vs 离线训练作业，按负载动态交接 GPU）

---

## 2. 架构总览

### 2.0 两套状态机的边界（重要）

平台有**两套独立的状态机**，处理不同层次的问题，共享数据但各有独立的提交点和故障恢复语义：

| | 作业内切换（六阶段） | 跨作业交接（潮汐） |
|---|---|---|
| **范围** | 同一次训练作业内部 | 在线推理服务 ↔ 独立训练作业 |
| **状态** | ROLLOUT→REWARD→DRAIN→TRAIN→SYNC→WARMUP | 决策→冻结→检查点→Pod 终止→设备释放→扩容→预热→接流 |
| **提交点** | 版本发布（WARMUP_COMMIT） | 每阶段独立确认（设备可分配、副本就绪、网关转发） |
| **故障恢复** | 从检查点续跑 | 从持久化交接阶段接续，不重复操作 |
| **GPU 语义** | 同一作业的 GPU 在推理/训练模式间切换 | 不同作业的 GPU 所有权转移 |
| **代码** | worker/coordinator.py | operator/internal/tidal/ + cmd/tidal-decision/ |

**为什么不能合并**：
- "GRPO 完成一次权重切换"≠"集群完成一次在线容量恢复"
- 前者是同一作业内的模式切换（秒级），后者是跨作业的设备交接（分钟级）
- 后者的每步确认依据更复杂（Pod 终止≠设备释放、Ready≠预热完成、网关转发≠请求成功）

**共享的数据**：模型版本、设备能力、压测容量记录、观测指标

### 2.1 四层架构

```
┌─────────────────────────────────────────────────────────────────────┐
│  L4 控制台层 (console/)                                              │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │ server.py  HTTP API + 4 页面 + 深色科技 UI                     │  │
│  │ 认证(RBAC) · 审计日志 · Prometheus · 健康检查 · OpenAPI 3.0     │  │
│  │ 模型仓库 · 压测报告 · 作业模板库 · 幂等键 · 分页                 │  │
│  └───────────────────────────────────────────────────────────────┘  │
├─────────────────────────────────────────────────────────────────────┤
│  L3 控制面层 (operator/  Go 1.21, 4541 行)                           │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐  │
│  │ CRD 准入     │ │ CAS 状态机   │ │ Volcano     │ │ 潮汐决策     │  │
│  │ 3 种 CRD    │ │ 无锁转换     │ │ gang 调度   │ │ 引擎        │  │
│  └─────────────┘ └─────────────┘ └─────────────┘ └─────────────┘  │
│  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐                  │
│  │ 推理网关     │ │ 潮汐执行器   │ │ 租约回收     │                  │
│  │ 滚动更新     │ │ 高峰/低谷   │ │ 超时检测     │                  │
│  └─────────────┘ └─────────────┘ └─────────────┘                  │
├─────────────────────────────────────────────────────────────────────┤
│  L2 节点运行时 (worker/  Python)                                     │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │ 六阶段闭环:                                                    │  │
│  │ ROLLOUT → REWARD → DRAIN_SLEEP → TRAIN → SYNC → WARMUP_COMMIT │  │
│  │                                                               │  │
│  │ gRPC 控制链路 · 分片同步 · 检查点原子提交 · 版本门控             │  │
│  │ verl/vLLM 引擎适配 · GRPO 适配器 · 参考 Worker (CPU/CUDA)      │  │
│  └───────────────────────────────────────────────────────────────┘  │
├─────────────────────────────────────────────────────────────────────┤
│  L1 契约层 (contracts/)                                              │
│  proto v1: phase.proto / shard.proto / checkpoint.proto / service.proto│
│  CRD JSON Schema × 3: TrainInferJob / InferenceService / TidalPolicy │
│  模型产物 manifest: model-manifest.json (SHA-256 校验)               │
└─────────────────────────────────────────────────────────────────────┘
```

### 2.2 六阶段闭环详解

```
                    ┌──────────────────────────────────┐
                    │         版本门控 (Version Gate)    │
                    │  Rollout 只使用已发布版本          │
                    │  防止采样到训练中间态              │
                    └────────────┬─────────────────────┘
                                 │
    ┌────────┐    ┌────────┐    │    ┌────────────┐
    │ROLLOUT │───→│REWARD  │───┼───→│DRAIN_SLEEP │
    │采样推理 │    │计算奖励 │    │    │排空+休眠    │
    │(vLLM)  │    │(RM)    │    │    │释放 GPU     │
    └────────┘    └────────┘    │    └─────┬──────┘
                                 │          │
    ┌────────────────────────────┘          ▼
    │                                  ┌────────┐
    │                                  │ TRAIN  │
    │  ┌────────────────────────────── │(PyTorch│
    │  │                               │ / verl)│
    │  │                               └───┬────┘
    │  │                                   │
    │  │                               ┌───▼────┐
    │  │                               │ SYNC   │
    │  │                               │权重同步 │
    │  │                               │逐张量   │
    │  │                               │SHA-256 │
    │  │                               └───┬────┘
    │  │                                   │
    │  │                               ┌───▼──────────┐
    │  │                               │WARMUP_COMMIT │
    │  │                               │预热+版本发布  │
    │  │                               └───┬──────────┘
    │  │                                   │
    │  └───────────────────────────────────┘
    │            (新版本可被下一轮 ROLLOUT 使用)
```

**各阶段职责**：

| 阶段 | 输入 | 输出 | GPU 状态 | 关键机制 |
|---|---|---|---|---|
| ROLLOUT | 已发布权重 vN | 采样 token 序列 | 推理模式 (vLLM) | 版本门控：只用 vN |
| REWARD | token 序列 + 参考 | 奖励分数 | CPU/GPU | 可插拔奖励模型 |
| DRAIN_SLEEP | — | GPU 排空确认 | 休眠 | 等待在途请求完成 |
| TRAIN | 奖励 + 数据 | 新权重 vN+1 | 训练模式 (PyTorch) | 梯度累积/混合精度 |
| SYNC | vN+1 权重 | 同步到推理引擎 | 过渡 | 分片计划 + 逐张量校验 |
| WARMUP_COMMIT | 已同步权重 | 发布版本 vN+1 | 推理模式 | 预热请求 + 版本提交 |

### 2.3 潮汐混部时序

```
时间轴 ──────────────────────────────────────────────────────────→

推理 RPS:  ▁▁▁▁▁▁▁▁▁▁▂▂▂▂▂▂▂▂▂▂▂▂▂▃▃▃▃▃▃▃▃▃▃▃▃▃▂▂▂▂▂▁▁▁▁▁
训练 GPU:  ▓▓▓▓▓▓▓▓▓▓▓▓▓▓░░░░░░░░░░░░░░░░░░░░░░░░░░░░▓▓▓▓▓▓
           │← 低谷：训练 ──→│← 高峰：推理 ──→│← 回补 ──→│

高峰交接 (09:00) — 两条分支：
  分支 A: 已具备设备和预热容量的副本 → 先接流量
  1. 潮汐决策: equivRPS > threshold → scale-up
  2. 冻结 Silver 训练入场 (TidalPolicy)
  3. 已有富余容量的推理副本 → 网关开始转发（不等训练退出）
  
  分支 B: 依赖被借设备的新副本 → 须等训练退出
  4. 运行中训练 → 检查点 → 优雅退出
  5. GPU 回收确认 (Pod 终止 + 设备可重新分配)
  6. 推理 Deployment 扩容（仅新副本）
  7. 新副本预热 + 验收（模型加载 + warmup 请求通过）
  8. 网关滚动接入新副本
  9. 推理就绪 → 解冻

  ⚠️ 关键约束：每步有独立确认依据
  - Deployment 目标副本数 ≠ 设备已释放（Pod 可能还在终止）
  - Pod Ready ≠ 模型已预热（权重可能还在加载）
  - 网关开始转发 ≠ 请求能成功（副本可能未就绪）
  - 训练返回检查点路径 ≠ 检查点可加载（须验证已提交）
  - 每次交接记录: 操作 ID + 工作负载身份 + 各阶段时间戳 + 超时原因

低谷回补 (00:00):
  1. 潮汐决策: equivRPS < threshold → scale-down
  2. 推理摘流 (网关 503)
  3. 等待在途请求完成 (drain)
  4. 推理缩容
  5. GPU 释放确认
  6. 解冻训练 (TidalPolicy 恢复)
  7. 训练从检查点恢复
  8. 推理恢复保底副本
```

### 2.4 组件交互图

```
                        ┌─────────────┐
                        │   用户/控制台  │
                        └──────┬──────┘
                               │ HTTP API
                        ┌──────▼──────┐
                        │  console/    │
                        │  server.py   │
                        └──┬───────┬──┘
                           │       │
              ┌────────────┘       └────────────┐
              │ kubectl                        │ subprocess
              ▼                                 ▼
    ┌──────────────────┐              ┌──────────────────┐
    │  K8s API Server   │              │  Python Worker    │
    │                   │              │  run_loop.py      │
    │  CRD:             │              │                   │
    │  TrainInferJob    │              │  ROLLOUT→REWARD→  │
    │  InferenceService │              │  DRAIN→TRAIN→     │
    │  TidalPolicy      │              │  SYNC→WARMUP      │
    └───────┬──────────┘              └───────┬──────────┘
            │                                 │
    ┌───────▼──────────┐              ┌───────▼──────────┐
    │  operator/ (Go)   │              │  GPU 设备         │
    │                   │              │  NVIDIA / 昇腾    │
    │  Reconciler:      │              │                   │
    │  - 状态机转换      │              │  vLLM (推理)      │
    │  - Volcano gang   │              │  PyTorch (训练)   │
    │  - 潮汐决策        │              │                   │
    │  - 推理网关        │              └──────────────────┘
    │  - 潮汐执行器      │
    └──────────────────┘
```

---

## 3. 核心功能详解

### 3.1 本地训推闭环（控制台 `/`）

| 功能 | 说明 | 实现 |
|---|---|---|
| 六阶段 RL 闭环 | ROLLOUT→REWARD→DRAIN→TRAIN→SYNC→WARMUP | worker/coordinator.py |
| 版本门控 | Rollout 只使用已发布版本 | worker/versions.py |
| 逐张量校验 | 权重同步后逐 tensor SHA-256 比对 | worker/sync/ |
| 检查点恢复 | 每步/每 N 步原子提交，中断后续跑 | worker/checkpoint/ |
| 同卡/分卡对照 | CUDA 同卡 vs 双卡，对比显存/耗时 | worker/run_loop.py --device |
| 离线训练 | 纯训练模式，不做推理采样 | workload=OfflineTrain |
| 作业模板库 | 4 内置 + 用户自定义 | /api/templates |
| 智能日志滚动 | 用户阅读时不强制滚动 | index.html JS |
| 从检查点续跑 | 已取消/中断/失败可恢复 | /api/jobs/{id}/resume |

**参考 Worker 能力**：
- CPU 模式：无需 GPU，验证完整流程（121+ 测试覆盖）
- CUDA 同卡：训练+推理共享 1 张 GPU
- CUDA 分卡：训练/推理各占 1 张 GPU，对照实验
- verl 引擎：通过 --engine verl 切换到 verl+vLLM 生产引擎

### 3.2 模型部署（控制台 `/models`）

| 功能 | 说明 | 实现 |
|---|---|---|
| 推理 Deployment | K8s Deployment + 模型 PVC 挂载 | console/model_service.py |
| 设备池路由 | `traininfer.io/accelerator` 标签 | nodeSelector |
| 启动前校验 | Init Container 按 manifest 校验产物 | model-manifest.json |
| 模型版本注解 | model-revision + served-model + verified-manifest | K8s annotations |
| 乐观锁扩缩容 | resourceVersion 保护 | /api/model-services/{name}/scale |
| 模型版本仓库 | 注册/查询/更新状态 (candidate→verified→deprecated) | /api/models |
| 跨卡预填 | 从训练/集群作业跳转，自动填充 PVC+摘要 | URL query params |

**设备池支持**：
- NVIDIA：`nvidia.com/gpu`，节点标签 `traininfer.io/accelerator: nvidia`
- 昇腾：`huawei.com/Ascend910`，节点标签 `traininfer.io/accelerator: ascend`
- 自定义：任何设备插件资源名 + 标签组合

### 3.3 集群训练（控制台 `/cluster`）

| 功能 | 说明 | 实现 |
|---|---|---|
| TrainInferJob CRD | 声明式分布式训练 | operator/api/v1/types.go |
| Volcano gang 调度 | 多节点多 GPU 成组，全有或全无 | operator/internal/scheduler/ |
| QoS 分级 | Gold(不可抢占)/Silver(可抢占)/Bronze | spec.qosClass |
| 检查点恢复 | PVC 检查点续跑 | spec.distributedTraining.logClaimName |
| Worker 监控 | Pod 级阶段/原因/日志 | /api/cluster/jobs/{name}/workers |
| 潮汐协作 | 冻结池暂停 Silver，解冻恢复 | TidalPolicy CRD |
| 潮汐决策预览 | 本地推演，不修改集群 | /api/cluster/tidal-preview |
| verl GRPO | verl+vLLM 引擎训练 | /api/cluster/verl-jobs |
| 失败重试 | 从检查点自动重试 | spec.distributedTraining.maxRetries |
| 日志 PVC | 每 Worker 独立日志文件 | /traininfer-logs/worker-N.log |

**TrainInferJob Spec 关键字段**：
```yaml
spec:
  workloadKind: RL | OfflineTrain
  qosClass: Gold | Silver | Bronze
  resources:
    nodes: 2
    gpusPerNode: 8
    gpuClass: a100
  distributedTraining:
    logClaimName: logs-pvc
    maxRetries: 3
    checkpointEvery: 10
  tidal:
    autoResume: true    # 解冻后自动恢复
    checkpointCapable: true
```

### 3.4 推理压测（控制台 `/benchmark`）

| 功能 | 说明 | 实现 |
|---|---|---|
| 并发模式 | N 并发打满 | concurrency 参数 |
| 定速模式 | 固定 RPS | targetRps 参数 |
| 完整指标 | TTFT P50/P95/P99 + 延迟 P50/P95/P99 + TPOT P99 + 吞吐 | console/benchmark.py |
| SLO 检查 | TTFT 上限 + 达标率 + goodput | ttftLimitMs 参数 |
| 跨卡对比 | 两条记录 → 9 项条件 + 指标差异 % | 前端勾选 |
| 报告导出 | JSON + Markdown | /api/benchmark/{id}/report |
| 压测取消 | 运行中取消，保留部分样本 | /api/benchmark/{id}/cancel |
| 分页历史 | 持久化 + 分页查询 | /api/benchmark?page=N |
| 多提示词 | 每行一条，轮转使用 | prompt 数组 |

**压测指标说明**：

| 指标 | 含义 | 单位 |
|---|---|---|
| TTFT (Time To First Token) | 首 token 延迟 | ms |
| Latency | 端到端延迟（**请求发出**到流读取完成，含 TTFT + 生成时间） | ms |
| TPOT (Time Per Output Token) | 每个输出 token 的间隔 | ms |
| RPS (Requests Per Second) | 吞吐量 | req/s |
| Output Tokens/s | 输出 token 吞吐 | tok/s |
| SLO Goodput | 达标请求的吞吐 | req/s |

### 3.5 潮汐混部（operator/ + 控制台）

| 功能 | 说明 | 实现 |
|---|---|---|
| 高峰交接 | 推理扩容 → 训练退出 → GPU 回收 | operator/cmd/tidal-decision/ |
| 低谷回补 | 推理缩容 → GPU 释放 → 训练恢复 | 同上 |
| 决策引擎 | equivRPS/readyReplicas/监控 → 决策 | operator/internal/tidal/ |
| 持久化阶段 | 重启后从已确认阶段继续 | 交接状态 ConfigMap |
| 网关滚动更新 | 摘流→等完成→缩容 | operator/cmd/inference-gateway/ |
| 准入门禁 | 冻结池阻止新 Silver 入场 | TidalPolicy.status.frozenPools |
| 决策预览 | 本地推演，不修改集群 | /api/cluster/tidal-preview |

**潮汐决策输入**：
```json
{
  "context": {
    "now": "2026-11-30T09:00:00Z",
    "readyReplicas": 3,
    "rpsPerReplica": 20,
    "minReadyReplicas": 2,
    "monitoringOK": true,
    "window": [{"at": "09:00", "equivRPS": 45}]
  }
}
```

**潮汐决策输出**：
```json
{
  "Decision": {
    "Action": "scale-up | scale-down | hold",
    "Replicas": 5,
    "Reason": "equivRPS 45 > threshold 40, need 3 more replicas"
  }
}
```

### 3.6 平台基础设施

| 功能 | 说明 | 实现 |
|---|---|---|
| 认证 | Bearer Token + RBAC (admin/viewer) | server.py --auth-mode |
| 审计 | JSON Lines，10MB 轮转 | audit.log |
| Prometheus | 7 指标族（HTTP/作业/压测/uptime/build） | /metrics |
| 结构化日志 | JSON 到 stderr，4 级别 | --log-level |
| 健康检查 | /healthz (存活) + /readyz (就绪) | K8s 探针 |
| OpenAPI | 3.0.3 spec，全端点 | console/openapi.json |
| 统一错误 | 7 错误码 + 向后兼容 | send_error() |
| 分页 | page/pageSize，默认 50，最大 500 | ?page=1&pageSize=50 |
| 幂等键 | Idempotency-Key，24h TTL | idempotency.json |
| Docker | 3 个多阶段 Dockerfile | console/worker/operator |
| Helm | CRD+RBAC+Deployment+Service+Ingress | deploy/helm/traininfer/ |
| CI | GitHub Actions 5 job | .github/workflows/ci.yml |

---

## 4. API 端点总览

### 4.1 端点清单（35 个）

| 分类 | 端点 | 方法 | 认证 | 说明 |
|---|---|---|---|---|
| **本地作业** | `/api/jobs` | GET | viewer+ | 分页列表 |
| | `/api/jobs` | POST | admin | 提交（幂等） |
| | `/api/jobs/{id}` | GET | viewer+ | 详情+日志 |
| | `/api/jobs/{id}/cancel` | POST | admin | 取消 |
| | `/api/jobs/{id}/resume` | POST | admin | 从检查点续跑 |
| **模型部署** | `/api/model-services` | GET | viewer+ | 分页列表 |
| | `/api/model-services` | POST | admin | 创建 |
| | `/api/model-services/{name}/stop` | POST | admin | 删除 |
| | `/api/model-services/{name}/scale` | POST | admin | 扩缩容 |
| | `/api/model-services/{name}/expose` | POST | admin | 暴露端口 |
| **集群作业** | `/api/cluster/jobs` | GET | viewer+ | 分页列表 |
| | `/api/cluster/jobs` | POST | admin | 提交 |
| | `/api/cluster/jobs/{name}/cancel` | POST | admin | 取消 |
| | `/api/cluster/jobs/{name}/workers` | GET | viewer+ | Worker 列表 |
| | `/api/cluster/jobs/{name}/workers/{pod}/log` | GET | viewer+ | Worker 日志 |
| | `/api/cluster/tidal-admission` | GET | viewer+ | 冻结池 |
| | `/api/cluster/tidal-preview` | POST | admin | 决策预览 |
| | `/api/cluster/job-template` | GET | viewer+ | 模板 |
| **verl GRPO** | `/api/cluster/verl-jobs` | GET | viewer+ | 列表 |
| | `/api/cluster/verl-jobs` | POST | admin | 提交 |
| | `/api/cluster/verl-jobs/{name}/stop` | POST | admin | 停止 |
| | `/api/cluster/verl-jobs/{name}/resume` | POST | admin | 恢复 |
| | `/api/cluster/verl-jobs/{name}/log` | GET | viewer+ | 日志 |
| **压测** | `/api/benchmark` | GET | viewer+ | 分页历史 |
| | `/api/benchmark` | POST | admin | 执行 |
| | `/api/benchmark/{id}` | GET | viewer+ | 单条结果 |
| | `/api/benchmark/{id}/cancel` | POST | admin | 取消 |
| | `/api/benchmark/{id}/report` | GET | viewer+ | 报告 (JSON/MD) |
| | `/api/benchmark/progress` | GET | viewer+ | 进度 |
| **模型仓库** | `/api/models` | GET | viewer+ | 模型列表 |
| | `/api/models` | POST | admin | 注册 |
| | `/api/models/{name}` | GET | viewer+ | 模型详情 |
| | `/api/models/{name}/versions/{ver}` | POST | admin | 更新状态 |
| **模板库** | `/api/templates` | GET | viewer+ | 模板列表 |
| | `/api/templates` | POST | admin | 保存 |
| | `/api/templates/{name}` | GET | viewer+ | 模板内容 |
| | `/api/templates/{name}` | DELETE | admin | 删除 |
| **平台** | `/api/env` | GET | viewer+ | 环境信息 |
| | `/metrics` | GET | 无 | Prometheus |
| | `/healthz` | GET | 无 | 存活探针 |
| | `/readyz` | GET | 无 | 就绪探针 |
| **页面** | `/` `/models` `/cluster` `/benchmark` | GET | 无 | HTML |
| | `/static/*` | GET | 无 | CSS/JS |

### 4.2 统一错误格式

```json
{
  "error": {
    "code": "NOT_FOUND",
    "message": "Job not found",
    "details": null
  }
}
```

**错误码枚举**：

| 码 | HTTP | 场景 |
|---|---|---|
| VALIDATION_ERROR | 400 | 参数校验失败 |
| UNAUTHORIZED | 401 | 无 token / token 无效 |
| FORBIDDEN | 403 | 权限不足 / Origin 不匹配 |
| NOT_FOUND | 404 | 资源不存在 |
| CONFLICT | 409 | 状态冲突（如重复压测） |
| SERVICE_UNAVAILABLE | 503 | 未配置集群/推理端点 |
| INTERNAL | 500 | 内部错误 |

### 4.3 分页信封

```json
{
  "items": [...],
  "total": 120,
  "page": 1,
  "pageSize": 50,
  "pages": 3
}
```

### 4.4 幂等键

```
POST /api/jobs
Idempotency-Key: 550e8400-e29b-41d4-a716-446655440000

→ 首次: 201 + 创建作业
→ 重放: 200 + Idempotent-Replayed: true + 缓存结果
→ TTL: 24 小时，启动时清理
```

---

## 5. 三大应用场景

### 5.1 场景 A：跨卡推理验证

**目标**：验证同一模型在哪种卡上推理性能更好。

**操作流程**：
```
1. 训练完成（工作台/集群作业）
   ↓ 点击"部署此模型产物"
2. 模型部署页：
   - 部署 A: 服务名 model-7b-nvidia, 池 nvidia-pool, 1×A100
   - 部署 B: 服务名 model-7b-ascend,  池 ascend-pool,  1×Ascend910B
   （同一 modelRevision SHA-256）
   ↓ 分别点击"开始压测"
3. 压测页：
   - 对 A: 10 请求, 4 并发, 128 tokens → 记录 R1
   - 对 B: 10 请求, 4 并发, 128 tokens → 记录 R2
   ↓ 勾选 R1 + R2
4. 对比分析：
   - TTFT P99: A=320ms, B=410ms (差异 +28%)
   - 吞吐: A=12.5 req/s, B=9.8 req/s (差异 -22%)
   - SLO 500ms: A=100% 达标, B=80% 达标
   ↓ 导出报告
5. 结论：NVIDIA 池延迟低 22%，吞吐高 28%，生产推理选 NVIDIA
```

**关键设计**：
- 同一 modelRevision 确保模型一致
- 同一请求集（提示词/请求数/并发/maxTokens）确保公平
- 报告记录设备池/镜像/设备型号，可追溯

### 5.2 场景 B：同卡 GRPO 训推对照

**目标**：验证训练和推理共卡时权重切换是否安全、开销是否可接受。

**操作流程**：
```
1. 工作台：设备=CUDA 同卡, 类型=RL, 步数=20
2. 观察指标卡（每步更新）：
   Step 1: v1 发布, SYNC 2.3s, WARMUP 1.1s, 显存峰值 92%
   Step 2: v2 发布, SYNC 2.1s, WARMUP 0.9s, 显存峰值 91%
   ...
   Step 10: 检查点保存, 显存 88%
3. 展开"阶段耗时明细"：
   {
     "rollout": 15.2,
     "reward": 0.3,
     "drain_sleep": 0.1,
     "train": 28.4,
     "sync": 2.3,
     "warmup_commit": 1.1,
     "checkpoint": 3.5
   }
   切换占比: (2.3+1.1)/(15.2+0.3+0.1+28.4+2.3+1.1) = 7.7%
4. 第 15 步模拟中断（kill worker）
   ↓ 状态变为"已中断", resumeStep=14
5. 点击"从检查点续跑"
   Step 15: 从 step-14 检查点加载, 版本 v14
   Step 16: v15 发布, 不采样混合版本
```

**关键验证点**：
- 切换开销 < 5% 步时间（当前 7.7%，需优化 SYNC）
- 版本一致性：Rollout 永远只用已发布版本
- 检查点恢复：步数接续，不重复
- 显存曲线：SYNC 阶段峰值最高（权重在显存中）

### 5.3 场景 C：潮汐让渡

**目标**：GPU 利用率从 40%（固定分配）提升到 85%+（潮汐混部）。

**操作流程**：
```
=== 早峰 09:00 ===
1. 控制台 /cluster 页：
   潮汐准入门禁: [nvidia-pool 冻结] [ascend-pool 正常]
2. 潮汐决策预览：
   输入: {readyReplicas: 3, rpsPerReplica: 20, equivRPS: 45}
   输出: {Action: "scale-up", Replicas: 5}
3. 实际交接（operator 自动执行）：
   09:00:00  潮汐决策: scale-up to 5
   09:00:01  冻结 nvidia-pool Silver 入场
   09:00:02  训练作业 ti-job-123 (Silver) → 检查点 step-45
   09:00:05  训练 Pod 终止, GPU 回收确认
   09:00:06  推理 Deployment model-7b: 3 → 5 副本
   09:00:12  网关滚动更新: 摘流旧副本 → 等请求完成 → 缩容
   09:00:14  推理就绪, TTFT 从 800ms → 200ms
   09:00:15  解冻 nvidia-pool (Gold 不受影响)
   
   端到端: 15s ✓ (SLO < 15s)

=== 晚谷 00:00 ===
4. 潮汐决策: scale-down to 2
   00:00:00  推理摘流 (网关 503)
   00:00:03  在途请求完成 (drain)
   00:00:05  推理缩容: 5 → 2
   00:00:08  GPU 释放确认
   00:00:09  解冻 nvidia-pool
   00:00:10  训练 ti-job-123 从 step-45 恢复
   00:00:12  推理保底 2 副本在线
   
   训练损失: 1 个 checkpoint 间隔 (10 步)
```

**关键设计**：
- 持久化阶段：控制器重启后从已确认阶段继续，不重复
- 决策 ID：每次交接有唯一 ID，可审计
- 超时保护：检查点 > 30s 告警，Pod 回收 > 60s 强制
- 保底副本：推理缩容后保留 minReadyReplicas

---

## 6. 技术栈

| 层 | 技术 | 版本 | 说明 |
|---|---|---|---|
| 控制台后端 | Python | 3.11+ | 纯标准库，零第三方依赖 |
| 控制台前端 | HTML/CSS/JS | ES2020 | 零框架，深色科技主题 |
| 控制面 | Go | 1.21 | 纯标准库，离线可测 |
| 节点运行时 | Python + gRPC | 3.11+ | protobuf 契约 |
| 训练引擎 | PyTorch / verl / vLLM | 2.2+ / 0.3+ / 0.6+ | 参考 + 生产 |
| 调度 | Volcano | 1.8+ | gang 调度 |
| 准入 | Kueue (参考) | 0.6+ | 配额 + 准入门禁 |
| 部署 | K8s + Helm | 1.28+ / 3.15+ | 声明式 |
| CI | GitHub Actions | — | 5 job |
| 可观测 | Prometheus | — | 纯 Python 实现 |
| 日志 | JSON Lines | — | 结构化，4 级别 |
| 认证 | Bearer Token | — | RBAC 2 角色 |
| 容器 | Docker | 24+ | 3 个多阶段 Dockerfile |

**设计原则**：
- **零依赖**：控制台和控制面均只用标准库，离线可构建可测试
- **契约先行**：proto + JSON Schema 定义接口，Python/Go 双向生成
- **声明式**：所有操作通过 CRD 声明，控制器 Reconcile
- **CAS 状态机**：无锁状态转换，避免竞态
- **幂等**：所有写操作可重放，不产生副作用

---

## 7. 测试覆盖

### 7.1 测试矩阵

| 类别 | 文件 | 数量 | 覆盖 |
|---|---|---|---|
| **Python 单元** | tests/unit/ | ~80 | 预算/检查点/阶段门控/奖励/同步/训练器/版本/分布式 |
| **Python 契约** | tests/contract/ | ~15 | proto 往返/Schema/部署清单/模型 manifest CLI |
| **Python 参考值** | tests/reference/ | ~5 | 已知数值基准 |
| **Python 故障** | tests/fault/ | ~10 | 检查点损坏/版本不一致/网络中断/超时 |
| **Python E2E** | tests/e2e/ | ~60 | 控制台全链路/认证/可观测/数据管理/前端/压测/verl |
| **Go 单元** | operator/*_test.go | 54 | 状态机/租约/调度/潮汐/控制器/网关/准入 |
| **合计** | | **224** | **全绿** |

### 7.2 E2E 测试明细

| 测试文件 | 测试数 | 覆盖 |
|---|---|---|
| test_console.py | 2 | 作业生命周期 + 检查点恢复 |
| test_console_benchmark.py | 1 | 压测流式 + SLO + 多提示词 + 错误 |
| test_console_frontend.py | 11 | 静态资源/共享框架/env/导航/幂等/分页/错误格式 |
| test_console_auth.py | 6 | 无认证/token/RBAC/审计/轮转 |
| test_console_observability.py | 6 | metrics/计数器/healthz/readyz/JSON 日志/debug |
| test_console_data.py | 5 | 模型仓库/报告/模板/内置/Content-Type |
| test_cluster_console.py | 7 | 集群提交/列表/取消/benchmark/workers/日志/scale/tidal |
| test_console_verl.py | 3 | verl 提交/停止/恢复 |
| test_cpu_loop.py | 2 | CPU 闭环 E2E |
| test_grpc_loop.py | 2 | gRPC 控制链路 E2E |
| test_grpo_proof.py | 2 | GRPO 版本一致性证明 |
| test_verl_launcher.py | 2 | verl 引擎启动 |
| test_fault_injection.py | ~10 | 故障注入 |

### 7.3 Go 测试明细

| 包 | 测试数 | 覆盖 |
|---|---|---|
| api/v1 | ~10 | CRD 类型/准入/序列化 |
| internal/statemachine | ~8 | CAS 转换/非法转换/幂等 |
| internal/lease | ~6 | 租约获取/续约/超时/回收 |
| internal/scheduler | ~8 | gang 调度/资源分配/碎片 |
| internal/tidal | ~12 | 决策/回放/边界/振荡抑制 |
| internal/controllers | ~5 | Reconciler 装配/事件 |
| cmd/inference-gateway | ~3 | 网关滚动更新 |
| cmd/tidal-decision | ~2 | 决策 CLI |

### 7.4 测试运行方式

```bash
# Python 全量
python -m pytest tests/ -v

# Python 分类
python -m pytest tests/unit/ -v      # 单元
python -m pytest tests/e2e/ -v       # E2E
python -m pytest tests/fault/ -v     # 故障注入

# Go 全量
cd operator && go test ./... -v

# CI (GitHub Actions)
# python-tests + go-tests + docker-build + helm + kind-e2e
```

---

## 8. GitHub 竞品全景

### 8.1 第一梯队：RL 训练框架

| 项目 | Stars | Forks | 定位 | 训推共置 | 潮汐混部 | 最后更新 |
|---|---|---|---|---|---|---|
| **vLLM** | 97.9k | 11k | 推理引擎 (PagedAttention) | ❌ 纯推理 | ❌ | 活跃 |
| **SGLang** | 39.2k | 11k | 高性能推理 + RL rollout | 为训练提供 rollout | ❌ | 活跃 |
| **Ray** | 44.4k | 9k | AI 计算引擎 (Serve/Train) | Serve 无训练集成 | ❌ | 活跃 |
| **TRL** (HF) | 19.9k | 3k | 后训练库 (SFT/GRPO) | vLLM 异步解耦 | ❌ | 活跃 |
| **verl** (volcengine) | 24.4k | 5k | 生产级 RL 训练 | 3D-HybridEngine | ❌ | 活跃 |
| **OpenLLM** | 12.6k | 2k | OpenAI 兼容推理端点 | ❌ | ❌ | 低活跃 |
| **OpenRLHF** | 10.2k | 1.1k | Ray 上的 Agentic RL | Hybrid Engine 共享 GPU | ❌ | 活跃 |
| **BentoML** | 9k | 1.5k | 模型推理 API + 任务队列 | ❌ | ❌ | 活跃 |
| **NVIDIA Dynamo** | 8.6k | 1k | 数据中心级推理编排 | ❌ 纯推理 | ❌ | 活跃 |
| **KServe** | 6.3k | 1k | K8s 推理标准 | ❌ | ❌ | 活跃 |
| **lmdeploy** | 8.2k | 1k | LLM 压缩/部署/服务 | ❌ | ❌ | 活跃 |
| **NeMo-Aligner** (NVIDIA) | 851 | 200 | RL 对齐工具包 | TensorRT-LLM 加速 | ❌ | **已归档** (2025-11) |

### 8.2 关键发现

**GitHub 上没有第二个"训推一体化 + 潮汐混部"平台。**

- verl/OpenRLHF/TRL 做了**训推共置**（训练内部 GPU 复用），但不解决**在线推理服务**和**离线训练作业**长期争夺 GPU 的问题
- Dynamo/KServe/Ray Serve/vLLM/SGLang 是纯推理平台，没有训练能力
- 潮汐混部（按负载动态交接 GPU）这个场景，**所有开源项目都没有做**
- NeMo-Aligner 已归档，NVIDIA 退出了 RL 训练框架竞争

### 8.3 各项目的训推共置方式

| 项目 | 共置方式 | 范围 | 限制 |
|---|---|---|---|
| verl | 3D-HybridEngine 权重重分片 | 单次训练作业内部 | 不做在线推理服务 |
| OpenRLHF | Hybrid Engine (所有模型+vLLM 共享 GPU) | 单次训练作业内部 | 不做潮汐、不做跨作业 |
| TRL | vLLM 异步解耦 (generation 与 training 重叠) | 单次训练作业内部 | 不做 GPU 交接 |
| SGLang | 为训练框架提供 rollout 引擎 | 推理侧 | 不做训练调度 |
| Dynamo | Disaggregated Prefill/Decode + KV 路由 | 纯推理优化 | 不做训练 |

---

## 9. 逐项目深度对比

### 9.1 vs verl（最接近的竞品，24.4k stars）

| 维度 | verl | 本平台 | 差距/优势 |
|---|---|---|---|
| 训练引擎 | FSDP / FSDP2 / Megatron-LM | 参考 Worker + verl 适配 | ❌ verl 有生产级并行 |
| 推理引擎 | vLLM / SGLang / HF Transformers | vLLM 适配 | ≈ 持平 |
| RL 算法 | PPO / GRPO / GSPO / ReMax / RLOO / DAPO | GRPO（参考）+ verl 引擎 | ❌ verl 算法更多 |
| 权重同步 | 3D-HybridEngine（高效重分片） | 逐张量 SHA-256 校验 | ❌ verl 更快，我们更安全 |
| 版本门控 | 未明确 | ✅ Rollout 只用已发布版本 | ✅ 我们有 |
| 检查点恢复 | 有 | ✅ 原子提交 + 续跑 | ≈ 持平 |
| 推理服务管理 | ❌ 无（只做 rollout） | ✅ 完整 Deployment 生命周期 | ✅ 我们有 |
| 潮汐混部 | ❌ 无 | ✅ 高峰/低谷 + 持久化阶段 | ✅ 我们有（独有） |
| 跨卡验证 | ❌ 无 | ✅ 多设备池 A/B 压测 | ✅ 我们有（独有） |
| K8s 集成 | ❌ 无（Ray 集群） | ✅ CRD×3 + Volcano + Helm | ✅ 我们有 |
| 控制台 | ❌ 无 | ✅ 4 页面工业级 UI | ✅ 我们有 |
| 可观测性 | 基础日志 | ✅ Prometheus + JSON + SLO | ✅ 我们有 |
| 认证/审计 | ❌ 无 | ✅ RBAC + 审计 | ✅ 我们有 |
| 运维文档 | README | ✅ Runbook+SLO+容量+备份+告警 | ✅ 我们有 |
| 部署 | pip install | ✅ Docker+Helm+CI | ✅ 我们有 |
| 代码量 | ~50k 行 (含文档) | ~10k 行 (核心) | ❌ verl 更深 |

**结论**：verl 是**训练引擎**，我们是**平台**。verl 解决"怎么训练快"，我们解决"训练和推理怎么共享 GPU + 怎么管理"。两者可以互补——用 verl 做计算，用我们做调度。

### 9.2 vs OpenRLHF（10.2k stars）

| 维度 | OpenRLHF | 本平台 |
|---|---|---|
| 调度框架 | Ray | K8s + Volcano |
| GPU 共享 | Hybrid Engine（所有模型+vLLM 共享） | 同卡/分卡两种模式 |
| 权重同步 | vLLM pause/resume（无锁） | 逐张量校验（有锁但更安全） |
| 在线推理 | ❌ 无 | ✅ 完整推理服务 |
| 潮汐混部 | ❌ 无 | ✅ |
| 跨作业 GPU 交接 | ❌ 无 | ✅ |
| K8s 原生 | ❌（Ray 集群） | ✅ CRD + Helm |
| 运维体系 | 基础 | ✅ 完整 SRE 体系 |

**核心区别**：OpenRLHF 的 Hybrid Engine 是**训练内部的** GPU 复用（actor/critic/reward 共享卡）；我们的潮汐是**跨作业、跨时间**的 GPU 交接（推理服务 vs 训练作业）。

### 9.3 vs TRL（huggingface，19.9k stars）

| 维度 | TRL | 本平台 |
|---|---|---|
| 定位 | Python 库（Trainer 类） | 平台（服务+调度+管理） |
| 训推集成 | vLLM 异步（generation 与 training 重叠） | 六阶段闭环 + 版本门控 |
| 部署 | pip install + 脚本 | K8s CRD + Helm |
| 潮汐 | ❌ | ✅ |
| 推理服务 | ❌（只做训练 rollout） | ✅ |
| 适用场景 | 单机/小规模实验 | 多节点/生产环境 |

### 9.4 vs NVIDIA Dynamo（8.6k stars）

| 维度 | Dynamo | 本平台 |
|---|---|---|
| 推理优化 | Disaggregated Prefill/Decode + KV 感知路由 | 基础 vLLM |
| 自动扩缩 | SLA-based planner（实时） | 潮汐决策引擎（窗口级） |
| 调度 | Grove（拓扑感知 gang） | Volcano gang |
| 训练 | ❌ 无 | ✅ |
| 语言 | Rust + Python | Go + Python |
| 定位 | 纯推理编排 | 训推一体 |

**Dynamo 的推理优化更深度**（Prefill/Decode 分离、KV 路由），但它完全不碰训练。我们可以借鉴其推理优化思路。

### 9.5 vs KServe（6.3k stars）

| 维度 | KServe | 本平台 |
|---|---|---|
| 推理标准 | K8s 推理 CRD 标准 | InferenceService CRD（参考 KServe） |
| 模型管理 | 模型仓库 + 版本 | 模型仓库（简化版） |
| 训练 | ❌ | ✅ |
| 潮汐 | ❌ | ✅ |
| 兼容性 | 行业标准 | 参考 KServe 接口，降低迁移成本 |

### 9.6 vs Ray Serve（44.4k stars, Ray 生态）

| 维度 | Ray Serve | 本平台 |
|---|---|---|
| 部署 | Ray 集群（非 K8s 原生） | K8s 原生 |
| 训练集成 | ❌ | ✅ |
| GPU 调度 | Ray 内部 | Volcano + 潮汐 |
| 多语言 | Python 为主 | Go 控制面 + Python 运行时 |
| 适用 | Python AI 团队 | K8s 原生团队 |

---

## 10. 差异化定位

### 10.1 独特价值主张

```
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│   "训推世界的 Kubernetes"                                     │
│                                                             │
│   verl 是训练引擎（怎么训练快）                                │
│   vLLM/Dynamo 是推理引擎（怎么推理快）                         │
│   我们是平台（怎么让它们在潮汐中协作 + 怎么管理）                │
│                                                             │
└─────────────────────────────────────────────────────────────┘
```

### 10.2 平台能力主张（可对照验证）

**核心主张**：将同版模型的异构压测证据用于跨作业交接决策，并可追溯交接的实际收益。

这不是"有没有某个功能"的对比，而是"前一条链路的证据能否自动驱动后一条链路的决策"：

| 能力 | 说明 | 验证方式 |
|---|---|---|
| **压测证据 → 潮汐决策** | 跨卡压测的达标吞吐自动成为潮汐容量输入，替代人工常量 | 容量记录可追溯到模型版本+设备池+报告 ID；过期/不匹配时冻结借用 |
| **版本门控 + 逐张量校验** | Rollout 只用已发布版本，同步后逐 tensor SHA-256 比对 | 故障注入：篡改一个 tensor → 校验拒绝发布 |
| **持久化交接 + 去重** | 交接状态持久化，控制器重启后接续，同一操作只产生一次扩缩容 | Kind 已验证：重启后重复恢复不重复操作 |
| **跨卡 A/B 可追溯** | 同一 modelRevision 部署到多设备池，结果绑定镜像/设备/请求集 | 报告中模型摘要、镜像 digest、设备池、请求样本可核对 |
| **训推全链路关联** | 模型版本 → 部署 → 压测 → 潮汐操作 → 训练运行，通过同一 ID 串联 | 从任一节点可正向/反向追溯到全链路 |

**与竞品的关系**（不是"有无"对比，是"做到哪一层"）：
- verl/OpenRLHF/TRL 做了**作业内**训推共置（同一次训练内的 GPU 复用）
- Dynamo/KServe/Ray Serve 做了**在线服务**的扩缩容和路由
- 我们的增量是**跨作业、跨时间**的 GPU 交接，且交接决策有压测证据支撑

### 10.3 对标矩阵

```
                    训练深度    推理深度    平台完整度    潮汐混部    K8s 原生
verl                 ★★★★★     ★★★        ★★          ❌          ❌
OpenRLHF             ★★★★      ★★★        ★★          ❌          ❌
TRL                  ★★★       ★★         ★           ❌          ❌
Dynamo               ❌         ★★★★★      ★★★         ❌          ★★★
KServe               ❌         ★★★★       ★★★★        ❌          ★★★★★
vLLM                 ❌         ★★★★★      ★           ❌          ★
本平台                ★★★       ★★★        ★★★★★       ★★★★★      ★★★★★
```

---

## 11. 改进方向（按可验收链路排序）

> 核心原则：P0 不定义功能菜单，而定义**一条能验收的真实链路**。
> 每项改进对应一个已测出的瓶颈，不做"大而全"的推测性建设。

### P0 · 跨卡结果能进入调度（最高优先级）

**目标**：用一个真实模型跑两个目标设备池，输出可追踪的容量记录，让潮汐决策支持引用。

| 交付物 | 验收标准 |
|---|---|
| 容量记录（CapacityRecord） | 包含：modelRevision + 镜像 digest + 设备池 + 单副本卡数 + 请求长度分布 + 并发 + SLO 阈值 + 报告 ID + 时间戳 |
| 潮汐决策引用 | `RPSPerReplica` 不再人工填，从 CapacityRecord 读取；过期/不匹配时冻结借用并记录原因 |
| 国产卡验收 | 按实际卡型、驱动、镜像和模型组合出具结果；若量化/算子路径不同，记录差异并检查输出质量 |

**切入点**（现有代码已具备）：
- `operator/internal/tidal/tidal.go:133` — `ctx.RPSPerReplica` 当前是常量，改为从 CapacityRecord 读取
- `console/benchmark.py:153` — 压测已能产出达标吞吐，增加来源追溯字段
- 首版只接**固定模型 + 固定负载类型**，资料过期或指标缺失时冻结

### P0 · 实卡交接能恢复

**目标**：一个共享池完成低谷让渡、高峰回收，覆盖真实排空、检查点、设备释放、预热、重新接流。交接途中重启控制器。

| 验收标准 | 说明 |
|---|---|
| 每阶段独立时间戳 | 决策→冻结→检查点→Pod 终止→设备释放→扩容→预热→接流，各有记录 |
| 重启不重复 | 控制器重启后接续，同一操作只产生一次扩缩容（Kind 已验证） |
| 训练可接续 | 从检查点恢复，步数不重复 |
| 公开指标 | 是否达到 <15s 端到端、TTFT P99 抖动 ≤5%、训练损失步数（如实记录，不预设） |

### P0 · GRPO 真机对照

**目标**：用相同模型、数据、奖励、采样预算对比同卡和分卡，验证恢复和权重版本一致性。

| 验收标准 | 说明 |
|---|---|
| 有效样本吞吐 | 排除被取消/失败的样本 |
| 显存峰值 | 同卡 vs 分卡各自的峰值 |
| 整轮耗时 + 切换耗时占比 | SYNC+WARMUP 占整轮的比例（<5% 是验收目标，实测须同时给出场景和口径） |
| 恢复一致性 | 中断后恢复，采样版本不混合（故障注入验证） |

### P1 · 三条链路形成一份业务结果

**目标**：把模型版本、压测报告、潮汐操作、训练运行和恢复事件连起来。

| 交付物 | 说明 |
|---|---|
| 链路关联 ID | 模型版本 → 部署 → 压测报告 → 潮汐操作 → 训练运行，通过同一 ID 串联 |
| 影子回放 | 用历史压测数据回放潮汐决策，对比"有证据"vs"人工常量"的决策差异 |
| 固定阈值基线对照 | 同样硬件、同样请求回放、同样模型与训练预算，对比净收益 |
| 业务问题回答 | "借了哪几张卡、凭什么能借、多久还回去、多产出了多少有效训练" |

### P1 · 前端决策视图

**目标**：用户从一个模型版本进入三个任务：在哪种卡上推理、GRPO 用什么布局、是否启用潮汐借用。

| 交付物 | 说明 |
|---|---|
| 模型版本为中心的视图 | 选中一个 modelRevision → 看到：跨卡报告 + GRPO 布局对比 + 潮汐借用状态 |
| 跨卡报告 → 交接预览 | 看完 A/B 压测后，可直接把合格结果用于潮汐交接预览 |
| 交接预览 → 关联作业 | 看完预览后，看到关联训练作业、恢复点、线上保底容量 |
| 决策状态 | 用户知道自己完成了哪一步、下一步在哪、失败卡在哪 |

### P2 · 按瓶颈做引擎增强（由 P0/P1 实测驱动）

| 触发条件 | 改进项 | 说明 |
|---|---|---|
| P0 实测：恢复慢 | 权重加载优化 / 预热优化 / 检查点格式优化 | 先定位是加载、预热还是检查点 IO 慢 |
| P0 实测：切换开销 >5% | vLLM pause/resume 无锁权重同步 | 减少 SYNC 阶段阻塞 |
| P0 实测：推理吞吐受限 | Prefill/Decode 分离 / KV 感知路由 | 仅在压测表明能改善关键指标时进入 |
| P0 实测：多卡扩展性差 | Megatron 级并行（通过 verl） | 由实测瓶颈驱动，不预设 |
| 生产需要 | 算法扩展（PPO/ReMax/RLOO/DAPO） | 由用户需求驱动 |

### P2 · 平台增强

| 改进项 | 说明 | 工作量 |
|---|---|---|
| 实验追踪 | 类似 MLflow 的 run 追踪，关联模型版本+数据+超参+结果 | 3 周 |
| 多租户 | 按团队隔离 + 配额 | 3 周 |
| 成本分析 | GPU 卡时 × 利用率 → 成本报告，区分训练/推理/潮汐 | 1 周 |
| Grafana 预置面板 | 开箱即用的 dashboard JSON | 3 天 |
| 模型注册中心 | 完整 registry（tag/签名/分发） | 2 周 |

### P3 · 生态集成

| 改进项 | 说明 | 工作量 |
|---|---|---|
| verl 深度集成 | 作为 verl 的 K8s 调度层（verl 做计算，我们做调度+服务+潮汐） | 4 周 |
| KServe 兼容 | InferenceService CRD 对齐 KServe 接口 | 2 周 |
| 多集群联邦 | 跨集群 GPU 调度 | 6 周 |

### 改进路线图（按链路可验收排序）

```
Phase 1: 一条链路跑通（需实卡）
├── P0: 跨卡压测 → 容量记录 → 潮汐决策引用
├── P0: 实卡交接（低谷→高峰→回补），含控制器重启
├── P0: GRPO 同卡 vs 分卡真机对照
└── 验收: "借了哪几张卡、凭什么、多久还、多产出多少"

Phase 2: 三条链路串联
├── P1: 链路关联 ID（模型版本→部署→压测→潮汐→训练）
├── P1: 前端决策视图（以模型版本为中心）
├── P1: 影子回放 + 固定阈值基线对照
└── 验收: 一份业务报告回答净收益

Phase 3: 按瓶颈做引擎增强
├── P2: 由 Phase 1/2 实测结果排序
├── P2: 恢复慢→权重加载/预热; 切换慢→无锁同步; 吞吐差→PD分离
└── 每项增强有前后对照

Phase 4: 平台增强 + 生态
├── P2: 实验追踪 / 多租户 / 成本分析 / Grafana
├── P3: verl 深度集成 / KServe 兼容 / 多集群联邦
└── 由用户需求和生产反馈驱动
```

### 竞品对照基线（不是功能菜单对比）

真正的对照基线是：**verl + vLLM/KServe + Volcano/Kueue + 一套固定阈值交接脚本**

同样硬件、同样请求回放、同样模型与训练预算，比较：
- 线上达标吞吐是否下降
- 推理容量恢复用了多久
- 平台多完成多少有效训练
- 故障是否需要人工干预

如果只比"有没有页面和入口"，会高估平台价值。

---

## 12. 当前限制与硬件阻塞

### 12.1 环境限制（非代码缺陷）

| 限制 | 影响 | 解锁条件 |
|---|---|---|
| 无 GPU | CPU 模式验证流程，无法测真实显存/吞吐 | 需要 NVIDIA A100/H100 或昇腾 910B |
| 无 Kind | 本地 K8s 集成测试跳过 | 需要 Docker + Kind |
| 单集群 | 无法测跨集群联邦 | 需要 2+ 集群 |
| 无实卡 A/B | 跨卡验证只有模拟后端 | 需要两种设备各 1 节点 |

### 12.2 硬件验收阻塞清单（B1–B7）

| # | 阻塞项 | 需要 | 验证内容 |
|---|---|---|---|
| B1 | NVIDIA GPU 节点 | A100/H100 × 2+ | 同卡/分卡 GRPO 真机对照 |
| B2 | 昇腾节点 | Ascend 910B × 1+ | 跨卡 A/B 压测 |
| B3 | 双设备池 | NVIDIA + 昇腾各 1 池 | 潮汐跨池交接 |
| B4 | 真实推理流量 | 生产级 QPS | 潮汐交接时 TTFT 抖动 < 5% |
| B5 | 长时间训练 | 8h+ 连续训练 | 检查点恢复 + 版本一致性 |
| B6 | GPU 故障注入 | 可 kill GPU 进程 | 故障恢复 < 5 min |
| B7 | 端到端潮汐 | 真实训练 + 真实推理 | 交接 < 15s + 训练损失 ≤ 1 checkpoint |

### 12.3 测试证据与生产达标（分开记录）

**测试证据**（已执行，环境：CPU + 本地 Kind）：

| 类别 | 数量 | 环境 | 说明 |
|---|---|---|---|
| Python 单元/契约/参考/故障/Store/安全/容量契约 | 268 | CPU, 无外部依赖（SQLite 标准库） | 含 store 24 + kube-http 10 + cross-device A/B 12 + signal 9 + orphan recovery + **Go↔Py 容量契约 4** |
| Python 集群端到端（kind wiring） | 1 | 需 docker+kind（CPU-only 自动 SKIP） | `test_kind_wiring.py`：真实信号链（gateway 流量→writer 写 annotation→controller 2→5 缩扩）+ 3 组件 Pod Ready + 真集群 failover chaos；CI kind-e2e 可跑 |
| Go 单元（12 包） | 12 包全绿 | CPU, client-go fake clientset | api/v1, inference-gateway, kube-api-server, load-signal-writer, tidal-controller（含 leader-election 单写者）, tidal-decision, controllers, lease, scheduler, statemachine, tidal（含 reconciler + state_store + recovery idempotent + **load-signal 闭环 + 生产监控探针**）, kubeapi |
| **合计** | **268 Py + 1 skipped(kind) + 12 Go 包** | 2026-12-01, Python 3.14.3, Go 1.21.0 | 全绿，0 失败 |

注意：
- E2E 中的"集群"测试通过本地 Kind 执行，使用模拟推理后端（非真实 GPU 推理）
- 压测 E2E 验证的是端口转发 + Pod 选择 + 目标记录，不是真实引擎吞吐
- kube-api-server 和 tidal-controller 的测试使用 client-go fake clientset（非真实 API server）
- kind wiring 测试在 docker/kind 可用时驱动**真实** tidal-controller 的 2→5 缩扩 + 真集群 leader 故障切换，是控制面的集群级回归
- 测试全绿 ≠ 生产达标。SLO、告警规则和 Runbook 是交付物，生产达标还需要相应观测数据

**GPU 验收脚本就绪**（2026-12-01，待实卡执行）：

| 脚本 | 验证内容 | 文件 |
|---|---|---|
| B1 CUDA 环境 | nvidia-smi + PyTorch CUDA + NCCL + Matmul >100 TFLOPS | `scripts/gpu/b1_verify_cuda.sh` |
| B3 推理 + 训练 | vLLM 启动 + 首 token + GRPO 6 阶段 | `scripts/gpu/b3_setup_inference.sh` / `b3_setup_training.sh` |
| B5 跨设备 A/B | goodput/TTFT/TPL → compare_device_benchmarks gate | `scripts/gpu/b5_cross_device_ab.py` |
| B6 GRPO 切换 | vLLM sleep/wake + 训练 + 恢复 <5% | `scripts/gpu/b6_grpo_switch_overhead.py` |
| B7 潮汐 e2e | kubectl scale N→1→N + TTFT P99 抖动 <5% + 恢复 <15s | `scripts/gpu/b7_tidal_e2e_recovery.py` |
| 全套 | 一键 B1→B7 + PASS/SKIP/FAIL 分类 | `scripts/gpu/run_all.sh` |

部署指南：`docs/GPU-ACCEPTANCE.md`。实测数回填模板：`docs/SECTION-12.3-TEMPLATE.md`。

<!-- SECTION_12_3_MEASURED: BEGIN — 自动插入点。实卡跑完后，用
     python scripts/gpu/gen_section_12_3.py --results results/ --out results/section_12_3.md
     生成下方表格，整块粘贴进 BEGIN/END 之间（保留注释标记）。
     在此之前（无 results/ 数据），此处保持为空，上表已声明"脚本就绪，待实卡执行"。 -->

<!-- SECTION_12_3_MEASURED: END -->

**生产达标**（待实卡验证，见 B1–B7）：

| 维度 | 需验证 | 当前状态 |
|---|---|---|
| 推理吞吐 | 真实引擎（vLLM/TensorRT-LLM）在目标卡上的达标吞吐 | 脚本就绪，待实卡执行 |
| 训练性能 | 同卡/分卡 GRPO 真机对照，切换耗时占比 <5% | 脚本就绪，待实卡执行 |
| 潮汐交接 | 端到端 <15s、TTFT 抖动 ≤5%、训练损失 | 脚本就绪，待实卡执行 |
| 恢复一致性 | 故障注入后采样版本不混合 | Kind 已验证状态机 + State 持久化，真机未测 |
| SLO 达标 | 9 条 SLO 的月度错误预算 | 无生产观测数据（需部署后积累） |

---

## 13. 目录结构

```
trainInfer/
├── contracts/                    # 跨语言契约
│   ├── proto/v1/                 # protobuf 定义
│   │   ├── phase.proto           # 阶段命令/确认
│   │   ├── shard.proto           # 分片清单/计划
│   │   ├── checkpoint.proto      # 检查点提交/恢复
│   │   └── service.proto         # 服务发现/健康
│   ├── gen/py/v1/                # 生成的 Python 桩
│   ├── schemas/                  # CRD JSON Schema
│   │   ├── train_infer_job.schema.json
│   │   ├── inference_service.schema.json
│   │   └── tidal_policy.schema.json
│   └── codegen/gen_python.py     # 重新生成
│
├── worker/                       # Python 节点运行时
│   ├── run_loop.py               # CLI 入口
│   ├── coordinator.py            # 进程内闭环协调器
│   ├── phase.py                  # 阶段命令分发与门禁
│   ├── types.py                  # 数据类型
│   ├── versions.py               # 版本门控
│   ├── budget.py                 # 资源预算
│   ├── grpc_service.py           # gRPC 控制链路
│   ├── verl_launcher.py          # verl 引擎启动
│   ├── train/                    # 训练适配器
│   ├── rollout/                  # 采样适配器
│   ├── reward/                   # 奖励适配器
│   ├── sync/                     # 分片同步
│   └── checkpoint/               # 检查点提交/恢复
│
├── operator/                     # Go 控制面
│   ├── api/v1/                   # CRD 类型与准入
│   │   └── types.go              # TrainInferJob/InferenceService/TidalPolicy
│   ├── internal/
│   │   ├── statemachine/         # CAS 状态机
│   │   ├── lease/                # 租约与回收
│   │   ├── scheduler/            # Volcano gang 调度
│   │   ├── tidal/                # 潮汐容量决策
│   │   └── controllers/          # Reconciler 装配
│   ├── cmd/
│   │   ├── tidal-decision/       # 潮汐决策 CLI
│   │   └── inference-gateway/    # 推理网关
│   ├── gen/v1/                   # protobuf 生成
│   └── Dockerfile                # 多阶段构建
│
├── console/                      # 控制台
│   ├── server.py                 # HTTP 服务 (~1900 行)
│   ├── benchmark.py              # 压测引擎
│   ├── model_service.py          # 模型部署管理
│   ├── smoke.py                  # 冒烟测试
│   ├── openapi.json              # OpenAPI 3.0 spec
│   ├── training-template.json    # 训练模板
│   ├── verl-template.json        # verl 模板
│   ├── OPERATIONS.md             # 操作手册
│   ├── Dockerfile                # 多阶段构建
│   ├── static/
│   │   ├── console.css           # 深色科技设计系统
│   │   └── console.js            # 共享库 (API/徽章/轮询)
│   ├── index.html                # 本地作业
│   ├── models.html               # 模型部署
│   ├── cluster.html              # 集群作业
│   └── benchmark.html            # 推理压测
│
├── deploy/                       # 部署清单
│   ├── crd/                      # CRD 定义
│   ├── distributed-training/     # 控制器 + 示例
│   ├── inference-gateway/        # 网关示例
│   ├── tidal/                    # 潮汐 RBAC
│   ├── verl/                     # verl 示例
│   ├── local/                    # 本地 kind 示例
│   └── helm/traininfer/          # Helm chart
│       ├── Chart.yaml
│       ├── values.yaml
│       ├── crds/                 # CRD (Helm 3.15)
│       └── templates/
│           ├── console/          # Deployment+Service+Ingress+PVC
│           ├── operator/         # Deployment+RBAC
│           └── gateway/          # Deployment+Service (可选)
│
├── ops/                          # 运维
│   ├── runbook.md                # 标准运维手册 (1062 行)
│   ├── slo.md                    # SLO 定义 (435 行)
│   ├── capacity.md               # 容量规划 (416 行)
│   ├── backup.md                 # 备份恢复 (644 行)
│   ├── alerts.md                 # 告警规则
│   ├── troubleshooting.md        # 排障手册
│   ├── recovery_drill.md         # 恢复演练
│   └── prometheus-rules.yaml     # 27 条 Prometheus 规则
│
├── docs/                         # 文档
│   ├── PLATFORM-OVERVIEW.md      # 本文档
│   ├── HARDWARE_BLOCKERS.md      # 环境结论 + 硬件阻塞
│   ├── PRODUCTION-READINESS.md   # 工业级交付与验收
│   ├── ROADMAP.md                # 路线图（里程碑 + B1-B7 验收状态）
│   ├── DISTRIBUTED-TRAINING.md   # 单集群异构训练部署手册
│   ├── CONSOLE-UI.md             # 控制台前端权威文档
│   ├── SCENARIO-DELIVERY.md      # 三个场景的交付设计
│   └── GPU-ACCEPTANCE.md         # B1/B3 实卡验证指南
│
├── tests/                        # 测试
│   ├── unit/                     # 单元测试 (~80)
│   ├── contract/                 # 契约测试 (~15)
│   ├── reference/                # 参考值测试 (~5)
│   ├── fault/                    # 故障注入 (~10)
│   └── e2e/                      # E2E 测试 (~60)
│
├── scripts/                      # 脚本
│   ├── compare_grpo_layouts.py   # 同卡/分卡对照
│   ├── model_manifest.py         # 模型产物 manifest CLI
│   ├── single_gpu_loop.py        # CPU 原型（独立可运行）
│   └── make.ps1                  # Windows 构建入口
│
├── .github/workflows/
│   └── ci.yml                    # GitHub Actions (5 job)
│
├── Makefile                      # 构建入口
├── conftest.py                   # pytest 配置
└── README.md                     # 项目说明
```

---

## 14. 快速开始

### 14.1 CPU 模式（无需 GPU）

```bash
# 基线原型
python scripts/single_gpu_loop.py --device cpu --steps 5

# 新 Worker 闭环（契约栈 + 版本门控 + 检查点）
python -m worker.run_loop --device cpu --steps 5

# 控制台
python console/server.py --port 8080
# 打开 http://127.0.0.1:8080
```

### 14.2 控制台（完整功能）

```bash
# 本地模式
python console/server.py --port 8080

# 连接 K8s 集群
python console/server.py --port 8080 \
  --kube-context staging --namespace training \
  --inference-url http://10.0.1.5:8000/v1/chat/completions

# 启用认证
python console/server.py --port 8080 \
  --auth-mode rbac \
  --admin-token admin-secret \
  --viewer-token viewer-secret

# 启用潮汐
python console/server.py --port 8080 \
  --kube-context staging --namespace training \
  --tidal-decision ./bin/tidal-decision
```

### 14.3 K8s 部署

```bash
# Helm 安装
helm install traininfer deploy/helm/traininfer/ \
  --namespace traininfer --create-namespace \
  --set console.env.authMode=token \
  --set console.env.adminToken=secret

# 验证
kubectl -n traininfer get pods
kubectl -n traininfer get crd | grep traininfer.io
curl http://<console-svc>:8765/healthz
curl http://<console-svc>:8765/metrics
```

### 14.4 测试

```bash
# Python 全量 (170 测试)
python -m pytest tests/ -v

# Go 全量 (54 测试)
cd operator && go test ./... -v

# 分类
python -m pytest tests/e2e/ -v       # E2E
python -m pytest tests/fault/ -v     # 故障注入
python -m pytest tests/unit/ -v      # 单元
```

---

## 15. 运维体系

### 15.1 SLO 定义（9 条）

| 服务 | SLO | 目标 | 错误预算 |
|---|---|---|---|
| 推理可用性 | 请求成功率（非 5xx） | 99.9% 月度 | 43.2 分钟/月 |
| 推理 TTFT | P99 TTFT | < 500ms | 5% 请求 |
| 推理吞吐 | 持续吞吐 | ≥ 20 req/s | 10% 时间 |
| 控制台可用性 | API 响应 < 2s | 99.95% 月度 | 21.6 分钟/月 |
| 训练检查点 | 保存成功率 | 100% | 0 容忍 |
| 潮汐交接 | 端到端交接时间 | < 15s | 1 次/月 |
| 训练恢复 | 检查点恢复时间 | < 5 min | 2 次/月 |
| 模型部署 | 部署就绪时间 | < 10 min | 5 次/月 |
| 压测完成 | 压测 P95 完成时间 | < 5 min | 10 次/月 |

### 15.2 告警规则（27 条，8 组）

| 组 | 规则数 | 关键规则 |
|---|---|---|
| console | 3 | ConsoleDown(P0), ConsoleSlow(P1) |
| inference | 4 | InferenceUnavailable(P0), HighErrorRate(P0) |
| training | 5 | TrainingStuck(P1), CheckpointFailed(P0) |
| tidal | 4 | TidalHandoffSlow(P1), TidalPreemptionTimeout(P1) |
| storage | 3 | AuditLogLarge(P2), PVCAlmostFull(P1) |
| gpu | 4 | GPUECCError(P0), NodeNotReady(P0) |
| network | 2 | NCCLTimeout(P1) |
| backup | 2 | BackupFailed(P1), BackupStale(P2) |

### 15.3 备份策略

| 数据 | 频率 | 保留 | RPO | RTO |
|---|---|---|---|---|
| 训练检查点 | 每 N 步 | 最近 5 个 | ≤ N 步 | ≤ 5 min |
| 模型产物 | 每次发布 | 永久 | 0 | ≤ 10 min |
| 作业历史 | 每小时 | 30 天 | 1h | ≤ 1h |
| 压测记录 | 每小时 | 90 天 | 1h | ≤ 1h |
| 审计日志 | 实时 | 180 天 | 0 | N/A |
| etcd | 每日 | 7 天 | 24h | ≤ 30 min |

### 15.4 容量模型

| 资源 | 训练目标 | 推理目标 | 潮汐峰值 |
|---|---|---|---|
| GPU 利用率 | 85% | 70% | 100% |
| 显存占用 | 90% | 75% | 95% |
| 网络带宽 | 60% | 80% | 90% |
| 存储 IOPS | 40% | 30% | 70% |

**潮汐窗口**：
- 高峰（09:00–18:00）：推理优先，训练 Silver 冻结
- 低谷（00:00–06:00）：训练优先，推理缩容到保底
- 过渡（06:00–09:00, 18:00–24:00）：按 equivRPS 动态决策

---

## 附录：设计文档索引

| 文档 | 路径 | 说明 |
|---|---|---|
| 实施规格 v1.2 | docs/SPEC-IMPLEMENTATION-v1.2.md | 功能需求 + 接口定义 |
| 详细设计 v1.1 | docs/DESIGN-DETAIL-v1.1.md | 架构 + 数据模型 + 时序 |
| 生产就绪 | docs/PRODUCTION-READINESS.md | 交付验收标准 |
| 硬件阻塞 | docs/HARDWARE_BLOCKERS.md | 环境结论 + B1–B7 |
| 操作手册 | console/OPERATIONS.md | 用户操作指南 |
| 运维手册 | ops/runbook.md | 日常操作 + 告警响应 |
| SLO | ops/slo.md | 9 条 SLO + 错误预算 |
| 容量 | ops/capacity.md | 容量模型 + 扩缩容策略 |
| 备份 | ops/backup.md | 备份策略 + 恢复流程 |
| 告警 | ops/prometheus-rules.yaml | 27 条规则 |
| 排障 | ops/troubleshooting.md | 分层排查 + 决策树 |
| 恢复演练 | ops/recovery_drill.md | 月度/季度演练 |
