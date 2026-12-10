# 训推一体化平台

**TrainInfer** — RL 训推共置闭环 + 在线推理/离线训练潮汐混部（tidal co-scheduling）的 Kubernetes 平台。

[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Go](https://img.shields.io/badge/go-1.21+-00ADD8)](operator/go.mod)
[![CI](https://github.com/cajl910530/traininfer/actions/workflows/ci.yml/badge.svg)](https://github.com/cajl910530/traininfer/actions/workflows/ci.yml)

> 仓库名 `traininfer` 为占位符；正式发布时以实际仓库名为准（徽章与链接需同步更新）。

## 是什么

训推一体化平台解决 RL 训练与在线推理共享 GPU 的两个核心问题：**训推共置**
（同一张卡上交替运行 rollout 推理与策略训练，权重版本受门禁约束）和
**潮汐混部**（高峰把算力让渡给在线推理、低谷回收给离线训练，交接全程
检查点化、可恢复、可审计）。平台以 Go 控制面（CRD + Reconciler + 潮汐决策）
编排 Kubernetes，以 Python Worker 执行六阶段 GRPO 闭环，并提供统一设计系统
的控制台完成作业管理、模型部署与推理压测。

架构全景见 [docs/PLATFORM-OVERVIEW.md](docs/PLATFORM-OVERVIEW.md)
（含 [架构图](docs/platform-architecture.png)）。

## 核心特性

- **三个 CRD**：`TrainInferJob`（训推一体化作业，RL / OfflineTrain）、
  `InferenceService`（在线推理服务）、`TidalPolicy`（潮汐策略），
  清单位于 `deploy/crd/`，Go 类型位于 `operator/api/v1/`。
- **Go 控制面**（纯标准库，离线可测）：CAS 状态机（`internal/statemachine`）、
  租约与回收（`internal/lease`）、Volcano gang 成组调度（`internal/scheduler`）、
  潮汐容量决策与执行链路（`internal/tidal`，含昼夜/突发/单节点故障回放）、
  Reconciler 装配与 leader 选举单写者（`internal/controllers`）。
- **Python Worker**：六阶段 GRPO 闭环（ROLLOUT→REWARD→DRAIN_SLEEP→TRAIN→
  SYNC→WARMUP_COMMIT）、verl 0.5.0 生产引擎启动器、检查点原子提交与恢复、
  采样入口版本门禁、gRPC 控制链路参考实现。
- **推理网关**（`operator/cmd/inference-gateway`）：转发 OpenAI 兼容接口并
  保留 SSE 流，每 5 秒输出负载窗口（QPS / 拒绝率 / TTFT）供潮汐决策消费。
- **控制台 Web UI**（`console/`）：本地作业 / 模型部署 / 集群作业 / 推理压测 /
  潮汐编排页面，统一设计系统，零框架，含认证、SQLite 状态存储与 Prometheus 指标。
- **异构设备池**：节点标签 `traininfer.io/accelerator` 划分设备池，
  NVIDIA `nvidia.com/gpu` 与昇腾 `huawei.com/Ascend910` 双资源名；
  细粒度切分与拓扑感知设计见
  [docs/GPU-SHARDING-TOPOLOGY-DESIGN.md](docs/GPU-SHARDING-TOPOLOGY-DESIGN.md) 与
  [docs/HETEROGENEOUS-UNIFIED-POOL-DESIGN.md](docs/HETEROGENEOUS-UNIFIED-POOL-DESIGN.md)。
- **交付即代码**：Helm chart（`deploy/helm/traininfer/`）+ GitHub Actions CI
  （lint / test / docker build / helm lint / kind e2e）。

## 兼容性

| 组件 | 版本 | 说明 |
|---|---|---|
| Go | 1.21+ | 控制面，纯标准库 + k8s.io/client-go v0.29 |
| Python | 3.11+ | Worker / 控制台 / 测试（`requires-python = ">=3.11"`） |
| Kubernetes | 1.26+ | Helm chart `kubeVersion: ">=1.26.0-0"`；CRD 为 `traininfer.io/v1` |
| NVIDIA GPU | `nvidia.com/gpu` | 代码支持；实卡验收待执行（见下文"当前状态"） |
| 昇腾 NPU | `huawei.com/Ascend910` | 代码支持（`deviceType: ascend-910b`）；实卡验收待执行 |

## 快速开始

```bash
git clone https://github.com/cajl910530/traininfer.git
cd traininfer

# CPU 冒烟：基线原型（独立可运行）
python scripts/single_gpu_loop.py --device cpu --steps 5

# CPU 冒烟：完整契约栈闭环（版本门控 + 逐张量校验 + 检查点）
python -m worker.run_loop --device cpu --steps 5

# 全部可用 make 目标
make help
```

GPU 冒烟（需 CUDA 环境）：

```bash
python scripts/single_gpu_loop.py --device cuda --steps 5
python -m worker.run_loop --device cuda --steps 5
```

控制台（本地作业管理）：

```bash
python console/server.py
# 打开 http://127.0.0.1:8765
```

Web 界面快速验证见 [docs/QUICK_START_WEB_UI.md](docs/QUICK_START_WEB_UI.md)；
控制台全部页面说明见 [docs/CONSOLE-UI.md](docs/CONSOLE-UI.md)。

## 仓库结构

```
contracts/    跨语言契约：proto v1（phase/shard/checkpoint/service）+ CRD JSON Schema
              gen/py/ 为已生成的 Python 桩；codegen/gen_python.py 重新生成
worker/       Python 节点运行时
              phase.py 命令分发与门禁；train/ rollout/ reward/ 适配器；
              sync/ 分片计划与执行；checkpoint/ 快照提交与恢复；
              coordinator.py 进程内闭环；grpc_service.py gRPC 控制链路；
              distributed_training.py 分布式训练控制器；verl_launcher.py 生产引擎；
              run_loop.py CLI 入口
operator/     Go 控制面（纯标准库，离线可测）
              api/v1 CRD 类型与准入；internal/statemachine CAS 状态机；
              internal/lease 租约与回收；internal/scheduler Volcano gang；
              internal/tidal 潮汐容量决策（含回放测试）；
              internal/controllers Reconciler 装配；
              cmd/ 五个二进制：tidal-decision / inference-gateway /
              kube-api-server / load-signal-writer / tidal-controller
deploy/       crd/ CRD 清单；helm/ Helm chart；distributed-training/ 分布式训练
              控制器与示例作业；inference-gateway/ 网关示例；verl/ verl Job 示例；
              local/ 本地 kind 示例作业（含一个必须被拒绝的）；k8s/ 推理与训练 Job
scripts/      GPU/kind 测试入口（缺依赖时 SKIP 退出）；gpu/ B1–B7 验收套件；
              single_gpu_loop.py CPU 原型；make.ps1 Windows 入口
ops/          运维文档：runbook / slo / capacity / backup / alerts /
              troubleshooting / recovery_drill + prometheus-rules.yaml
console/      控制台（统一设计系统 + 多页面）
              server.py HTTP 服务；static/ 设计系统；index/models/cluster/
              benchmark/tidal/evaluation/monitoring 页面
tests/        Python：unit/ contract/ reference/ fault/ e2e
docs/         设计与运维文档（见下文文档索引）
```

## 测试

```bash
make test-unit     # Python 五类测试 + Go 全部单测（CPU）
make test-tidal    # 潮汐决策单测与回放（昼夜/突发/单节点故障）
make test-kind     # kind 集成（缺 kind/docker 时 SKIP）
make test-gpu-single / make test-gpu-multi   # GPU（缺设备时 SKIP）
```

集群/GPU 测试在缺少前置条件（docker/kind/GPU）时以 `SKIP:<原因>` 单独标记
退出（退出码 0），失败与无设备区分记录。Windows 无 make 时使用
`powershell -File scripts/make.ps1 <target>`。

## 文档

| 文档 | 说明 |
|---|---|
| [PLATFORM-OVERVIEW.md](docs/PLATFORM-OVERVIEW.md) | 平台全景：架构、API、场景、竞品对比 |
| [ROADMAP.md](docs/ROADMAP.md) | 路线图：里程碑状态与 B1–B7 验收状态 |
| [DISTRIBUTED-TRAINING.md](docs/DISTRIBUTED-TRAINING.md) | 单集群异构训练部署手册 |
| [CONSOLE-UI.md](docs/CONSOLE-UI.md) | 控制台前端权威文档 |
| [SCENARIO-DELIVERY.md](docs/SCENARIO-DELIVERY.md) | 三个场景的交付设计与验收不变式 |
| [SPEC-IMPLEMENTATION-v1.2.md](docs/SPEC-IMPLEMENTATION-v1.2.md) | 开发实施规格 v1.2 |
| [DESIGN-DETAIL-v1.1.md](docs/DESIGN-DETAIL-v1.1.md) | 详细设计文档 v1.1（LLD） |
| [HARDWARE_BLOCKERS.md](docs/HARDWARE_BLOCKERS.md) | 环境前置条件、里程碑与 B1–B7 阻塞清单 |
| [PRODUCTION-READINESS.md](docs/PRODUCTION-READINESS.md) | 工业级交付与验收三门槛 |
| [GPU-ACCEPTANCE.md](docs/GPU-ACCEPTANCE.md) | B1/B3 实卡验证分步指南 |
| [GPU-REMOTE-RUNBOOK.md](docs/GPU-REMOTE-RUNBOOK.md) | GPU 实卡验收远程收口 Runbook |
| [TEST-ARCHITECTURE.md](docs/TEST-ARCHITECTURE.md) | 无 GPU 测试体系设计 |
| [QUICK_START_WEB_UI.md](docs/QUICK_START_WEB_UI.md) | Web 界面三步快速验证 |
| [WEB_UI_VERIFICATION.md](docs/WEB_UI_VERIFICATION.md) | 潮汐编排完整验证方案 |
| [nsenter-approach.md](docs/nsenter-approach.md) | nsenter 潮汐推理 Pod 方案 |
| [INFERENCE-NODE-ROUTING-DESIGN.md](docs/INFERENCE-NODE-ROUTING-DESIGN.md) | 推理节点池与异构路由设计 |
| [HETEROGENEOUS-UNIFIED-POOL-DESIGN.md](docs/HETEROGENEOUS-UNIFIED-POOL-DESIGN.md) | 异构统一资源池设计 |
| [GPU-SHARDING-TOPOLOGY-DESIGN.md](docs/GPU-SHARDING-TOPOLOGY-DESIGN.md) | 细粒度 GPU 切分 + 拓扑感知设计 |
| [SECTION-12.3-TEMPLATE.md](docs/SECTION-12.3-TEMPLATE.md) | GPU 实测数回填模板 |
| [platform-api-verification.md](docs/platform-api-verification.md) | 平台 API 验证指南 |
| [verification-plan.md](docs/verification-plan.md) | 潮汐推理平台验证方案 |

运维文档（`ops/`）：runbook / slo / capacity / backup / alerts /
troubleshooting / recovery_drill + prometheus-rules.yaml。

## 当前状态

控制面与 Worker 已实现并通过 CPU 验证：**Python 268 项测试通过**
（unit/contract/reference/fault/e2e 五类）+ **Go 全部单测通过**
（`go test ./...` 全绿）。

GPU 实卡验收套件（B1–B7，`scripts/gpu/`）**脚本已就绪但尚未在真实硬件上
执行**——所有 GPU 性能数据（TTFT、切换开销、恢复时间）为待回填状态，
不构成已验证声明。里程碑 M1–M3 的 CPU 层完成、M4/M5 未开始。

详见 [docs/ROADMAP.md](docs/ROADMAP.md) 与
[docs/PRODUCTION-READINESS.md](docs/PRODUCTION-READINESS.md)。

## 贡献

欢迎贡献。请先阅读 [CONTRIBUTING.md](CONTRIBUTING.md)（环境准备、代码规范、
提交规范、测试要求），行为准则见 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)。
Issue 请使用 [.github/ISSUE_TEMPLATE/](.github/ISSUE_TEMPLATE/) 中的模板
（Bug / 功能 / 文档 / 提问 / 不稳定测试）。

## 安全

请勿为安全漏洞开公开 Issue，通过
[SECURITY.md](SECURITY.md) 中的私有漏洞报告通道提交。

## 许可证

本项目基于 MIT 许可证开源，详见 [LICENSE](LICENSE)。