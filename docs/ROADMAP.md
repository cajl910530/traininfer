# 路线图

本文给出项目的交付路线图：已完成什么、已实现但未在真实硬件验证什么、
下一步做什么。状态以代码与测试为准，不做超出证据的声明。

## 里程碑状态（M1–M5）

依据规格 v1.2 第 11 节，实现分 M1–M5 批次推进。详细版本矩阵与
环境前置条件见 [HARDWARE_BLOCKERS.md](./HARDWARE_BLOCKERS.md)。

| 里程碑 | 状态 | 内容 |
|---|---|---|
| **M1** Python Worker 单 GPU | **CPU 层完成**（GPU 执行待硬件） | 六阶段 GRPO 闭环（ROLLOUT→REWARD→DRAIN_SLEEP→TRAIN→SYNC→WARMUP_COMMIT）；proto 契约栈；版本门控；逐张量校验；检查点原子提交/保留/部分恢复；故障注入与参考值测试；场景 2 新权重使用证明 + 同卡切换开销量化 |
| **M2** Go 控制面 | **逻辑层完成**（集群执行待硬件） | `api/v1` CRD 类型+准入、CAS 状态机、租约回收、Volcano gang 调度、Reconciler 装配、CRD YAML 清单、分布式训练控制器（检查点→暂停→恢复全链路）；Volcano/Ray/FSDP2/NCCL 实际编排需 GPU+kind 环境 |
| **M3** 潮汐决策与执行 | **决策+执行链路完成**（真实集群闭环待硬件） | 水位决策（低水位完整窗口/高水位/TTFT 临警/冷却/保底/抢占选择/监控缺失冻结）+ 昼夜/突发/单节点故障回放测试；`cmd/tidal-decision` 执行器；`cmd/inference-gateway` 负载窗口；场景 3 验收不变式；真实集群摘流/设备回收/训练恢复闭环需 GPU+kind 环境 |
| **M4** Megatron/SGLang/VMM 高级路径 | **未开始** | 依赖 GPU 与对应引擎安装；契约层（TransferMode.VMM_HANDLE、TensorLayout.MOE_EXPERTS 等）已预留 |
| **M5** 生产化 | **未开始** | 依赖 M2–M4 的集群验证、流量基线与监控接入 |

## 测试现状（CPU 已验证）

- **Python**：268 passed + 1 skipped（kind wiring，CPU-only 环境自动 SKIP）。
  覆盖 unit / contract / reference / fault / e2e 五类，含 gRPC 控制链路
  端到端、控制台本地/集群作业生命周期、推理压测、模型部署、潮汐预览与
  门禁、场景 2 新权重证明与切换开销量化、前端回归测试。
- **Go**：`go test ./...` 全绿（api/v1、statemachine、lease、scheduler、
  controllers、tidal、inference-gateway、tidal-decision、kube-api-server、
  load-signal-writer、tidal-controller 等 15 个包），`go vet` 无告警。
- **CI**：GitHub Actions 跑 Python lint（ruff）+ Go lint（golangci-lint）+
  Python tests + Go tests + Docker build + Helm lint/template + kind e2e
  （缺 docker/kind 时 SKIP）。

## 已实现但未在真实硬件验证（GPU B1–B7 验收套件）

**重要：以下验收套件脚本已就绪并通过语法验证，但尚未在真实 GPU 硬件上
执行。所有 GPU 相关的性能数据（TTFT、切换开销、恢复时间、显存峰值）
均为待回填状态，不得视为已验证。**

| 阻塞项 | 内容 | 验收入口 |
|---|---|---|
| **B1** | CUDA 环境校验（nvidia-smi + PyTorch CUDA + NCCL + Matmul >100 TFLOPS） | `scripts/gpu/b1_verify_cuda.sh` |
| **B2** | 昇腾设备验证 | 待硬件 |
| **B3** | 推理 + 训练（vLLM 启动 + 首 token + GRPO 六阶段 / verl 生产引擎） | `scripts/gpu/b3_setup_inference.sh` / `b3_setup_training.sh` |
| **B4** | Go protobuf 桩生成（protoc-gen-go） | 见 HARDWARE_BLOCKERS §6 |
| **B5** | 跨设备 A/B（goodput/TTFT/TPL） | `scripts/gpu/b5_cross_device_ab.py` |
| **B6** | GRPO 切换开销 <5%（vLLM sleep/wake + 训练 + 恢复） | `scripts/gpu/b6_grpo_switch_overhead.py` |
| **B7** | 潮汐 e2e 恢复 <15s + TTFT P99 抖动 <5% | `scripts/gpu/b7_tidal_e2e_recovery.py` |

一键全套：`bash scripts/gpu/run_all.sh`（CPU 机上 CUDA 门步骤 SKIP，
GPU 机须全 PASS）。分步执行与判读见 [GPU-ACCEPTANCE.md](./GPU-ACCEPTANCE.md)。
远程一键收口流程见 [GPU-REMOTE-RUNBOOK.md](./GPU-REMOTE-RUNBOOK.md)。
实测数回填模板见 [SECTION-12.3-TEMPLATE.md](./SECTION-12.3-TEMPLATE.md)。

## 下一步

1. **GPU 实卡验收（B1–B7）**：在具备 GPU 的 Kubernetes 环境执行验收套件，
   回填实测数据到 `docs/PLATFORM-OVERVIEW.md` §12.3 与
   `docs/PRODUCTION-READINESS.md` 硬件门槛。这是控制面发布到
   "工业级发布完成"的唯一剩余项。
2. **引擎矩阵锁定**：vLLM/SGLang/Ray/Megatron/FSDP2 的 GPU 条目验证后
   锁定版本矩阵（当前仅 matrix-cpu-ref=1）。
3. **流量基线标定**：部署方压测标定等效 QPS（`rpsPerReplica`），
   替换回放占位值。
4. **M4 高级路径**：Megatron/SGLang/VMM 交接、MoE 布局（依赖 GPU 与引擎）。
5. **M5 生产化**：SLO 达标验证（需生产集群积累月度错误预算数据）、
   监控接入、发布流程。

## 相关文档

- [HARDWARE_BLOCKERS.md](./HARDWARE_BLOCKERS.md) — 环境前置条件、里程碑
  状态、版本矩阵、实测结果与 B1–B7 阻塞清单。
- [PRODUCTION-READINESS.md](./PRODUCTION-READINESS.md) — 软件/硬件/运维
  三门槛与当前验收证据。
- [GPU-ACCEPTANCE.md](./GPU-ACCEPTANCE.md) — B1/B3 实卡验证分步指南。
- [TEST-ARCHITECTURE.md](./TEST-ARCHITECTURE.md) — 无 GPU 测试体系设计。