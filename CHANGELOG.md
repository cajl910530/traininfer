# Changelog

本文件记录本项目的所有重要变更。

格式遵循 [Keep a Changelog 1.1.0](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [语义化版本 SemVer 2.0.0](https://semver.org/lang/zh-CN/)。

## [Unreleased]

> 当前状态：pre-1.0 开发阶段，尚未发布正式版本。
> 自 v0.1.0 起将按 SemVer 发布；届时 `Unreleased` 段会拆分进具体版本号。

### Added

#### 控制面（Go operator）

- 三个 CRD 及其准入校验：`TrainInferJob`（训推一体化作业）、
  `InferenceService`（在线推理服务声明）、`TidalPolicy`（潮汐策略），
  清单位于 `deploy/crd/`，Go 类型位于 `operator/api/v1/`。
- Reconciler 装配（`operator/internal/controllers/`）：持有 leader lease 后
  读取 CRD 并推进活动操作；租约丢失时停止 reconcile。
- CAS 状态机（`operator/internal/statemachine/`）与租约回收
  （`operator/internal/lease/`）。
- Volcano gang 调度集成（`operator/internal/scheduler/`）。
- 潮汐容量决策（`operator/internal/tidal/`）：负载信号采集、容量计算、
  检查点→暂停→设备回收→推理扩容的执行链路、缩容恢复幂等，
  并附带回放测试（昼夜曲线 / 突发峰值 / 单节点故障）。
- 五个控制面二进制：`tidal-decision`、`inference-gateway`、`kube-api-server`、
  `load-signal-writer`、`tidal-controller`，由单一 operator 镜像编译，
  在 Helm 中以不同 tag 发布。

#### 节点运行时（Python worker）

- 六阶段 GRPO 闭环（RL）：`ROLLOUT → REWARD → DRAIN_SLEEP → TRAIN → SYNC →
  WARMUP_COMMIT`；离线训练为 `TRAIN → CHECKPOINT`。
- 阶段命令分发与门禁（`worker/phase.py`）：身份/epoch/设备所有权校验、
  去重键 `(job_uid, epoch, step, phase, op_id)`、结果码契约。
- 同步计划与执行（`worker/sync/`）、检查点提交与恢复（`worker/checkpoint/`）、
  版本门禁（`worker/versions.py`）。
- gRPC 控制链路参考实现（`worker/grpc_service.py`）：JobCoordinator
  （协调器侧）+ ControllerIngest（控制器侧）。
- CLI 入口 `worker/run_loop.py`，含 SIGTERM/SIGINT 宽限期处理与退出码约定
  （0 / 130 / 143）。
- 生产 verl 引擎接入（`worker/verl_launcher.py`）：opt-in 的单机
  verl 0.5.0 GRPO/FSDP/vLLM 启动器，强制 Linux + CUDA，
  并校验已安装 verl 版本。

#### 跨语言契约

- `contracts/proto/v1/`：`phase.proto`、`shard.proto`、`checkpoint.proto`、
  `service.proto`。
- 生成产物已提交：`contracts/gen/py/`（Python 桩）、`operator/gen/`（Go 桩生成入口）。

#### 控制台（Web UI）

- 本地控制台（`console/`，纯 Python 标准库）：统一设计系统 + 多页面
  （本地作业、模型部署、集群作业、推理压测、潮汐编排、监控、评估）。
- HTTP 服务、容量计算、模型服务与 OpenAPI 描述。

#### 部署与 CI

- Helm chart `deploy/helm/traininfer/`：operator / tidal-controller /
  load-signal-writer / gateway / console / kube-api-server 模板，
  含 CRD、Ingress、PVC、RBAC。
- 本地 kind 示例作业（`deploy/local/`），含一个必须被准入拒绝的反例。
- GitHub Actions CI（`.github/workflows/ci.yml`）：Python 测试、Go 测试、
  Docker 多二进制镜像构建与断言、Helm lint/template、可选 kind e2e。
- `Makefile`（Linux/CI）与 `scripts/make.ps1`（Windows）等效入口。
- 运维文档 `ops/`：runbook、SLO、容量规划、告警规则、备份恢复、排障、恢复演练。

#### 测试

- 五类测试目录 `tests/{unit,contract,reference,fault,e2e}`，
  覆盖单元逻辑、跨语言契约、参考数值、故障注入与端到端。
- kind 控制面闭环集成测试（`tests/e2e/test_kind_wiring.py`，`kind` marker +
  `TRAININFER_KIND` 门控），驱动真实 tidal-controller 的 2→5 扩缩容。
- GPU 验收套件 B1–B7（`scripts/gpu/`，统一入口 `run_all.sh`）：
  CUDA 环境校验、vLLM 推理 + GRPO 训练环境、跨设备 A/B 压测、
  阶段切换开销、潮汐 e2e 恢复。缺前置条件时以 `SKIP:` 标记退出（退出码 0），
  把「失败」与「无设备」区分记录。

#### nsenter 方案

- 特权 Pod + nsenter 进入宿主机命名空间运行推理进程的实现
  （见 `docs/nsenter-approach.md`），用于规避容器内缺少 venv/驱动库/编译工具链
  以及节点无法访问镜像仓库的场景。

### 已验证

- **CPU 层**：`make test-unit`（Python 五类测试 + Go 全部单测）与
  `make test-tidal`（潮汐回放）通过。
- **CPU 闭环**：`python scripts/single_gpu_loop.py --device cpu --steps 5` 与
  `python -m worker.run_loop --device cpu --steps 5` 可跑通完整契约栈闭环。
- **构建**：`go build ./...`、Docker 多二进制镜像构建、Helm lint/template 通过。

### 未验证 / 待办

> 以下项目在代码与脚本层面已实现，但**尚未在真实硬件上执行验收**，
> 因此不视为「已验证」。

- **GPU 验收套件 B1–B7**：脚本与判读标准已实现，等待在真实 GPU 机器
  （2× A100 或等效）上执行并回填证据。执行手册见
  [`docs/GPU-ACCEPTANCE.md`](docs/GPU-ACCEPTANCE.md)。
- **B2（昇腾）**、**B4（真实流量）** 等硬件阻塞项各有独立解除条件，
  清单见 [`docs/HARDWARE_BLOCKERS.md`](docs/HARDWARE_BLOCKERS.md)。
- **verl 生产引擎**：代码路径与版本校验已实现，实际运行需 Linux + CUDA
  环境，尚未在实卡上跑通完整训练步。
- **跨设备 A/B 压测（B5）**、**阶段切换开销 < 5%（B6）**、
  **潮汐 e2e 恢复 < 15s 且 TTFT P99 抖动 < 5%（B7）** 的实测数值均待采集。

### 版本规划

- 自 **v0.1.0** 起按 SemVer 发布：major（不兼容 API/CRD 变更）、
  minor（向后兼容的功能新增）、patch（向后兼容的缺陷修复）。
- CRD 与 proto 契约在 v1.0 之前仍可能演进；破坏性变更会在本节与
  PR 的 `release-note` 中明确标注 `BREAKING CHANGE`。
- v1.0 之后，`SECURITY.md` 的支持版本表将列出各受支持分支与安全更新窗口。

[Unreleased]: https://github.com/cajl910530/traininfer/commits/main