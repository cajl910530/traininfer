# 硬件/环境前置条件与交付状态

依据规格 v1.2 第 11 节：实现分 M1–M5 批次推进；GPU 输入缺失时继续本地契约与
单元测试，并列出硬件验证阻塞项。本文档随每次交付更新。

## 1. 环境前置条件（部署前需确认）

下表为运行完整验收所需的环境前置条件。当前仓库在纯 CPU 环境下可完成控制面
与 Worker 契约验证；GPU 相关验收需在满足下列条件的节点上执行。

| 项 | 前置条件 | 说明 |
|---|---|---|
| GPU 驱动/设备 | 需 NVIDIA GPU + 驱动 | `nvidia-smi` 可用；GPU 设备节点存在 |
| PyTorch | CUDA 版 torch | CPU 版仅能跑契约/单元测试 |
| Python | 3.10+ | pytest、grpcio、grpcio-tools 可用 |
| vLLM / Ray / SGLang / Megatron / FSDP2 | 按需安装 | GPU 引擎矩阵验证需对应引擎 |
| Go | 1.21+ | 控制面包以纯标准库实现，离线可测 |
| kind / docker / kubectl | 需集群环境 | `make test-kind` 需 kind 可用 |
| make | GNU make 或 `scripts/make.ps1` | Windows 提供 PowerShell 等价入口 |
| 模型权重（受信 digest） | 需部署方提供 | 当前以参考模型（8 词表/32 维）替代 |
| 流量基线（等效 QPS 标定） | 需部署方压测标定 | 当前回放使用标定占位值 |
| 多节点拓扑 | ≥2 GPU 节点 | gang/NCCL/跨机同步需多节点 |

## 2. 里程碑状态

| 里程碑 | 状态 | 内容 |
|---|---|---|
| **M1** Python Worker 单 GPU | **CPU 层完成**（GPU 执行阻塞） | 闭环 ROLLOUT→REWARD→DRAIN_SLEEP→TRAIN→SYNC→WARMUP_COMMIT；proto 契约栈（PhaseCommand/PhaseAck/ShardPlan/CheckpointManifest）；版本门控 4 证明；CPU 交接逐张量校验；检查点原子提交/保留/部分恢复；故障注入与参考值测试全绿；**场景 2** 新权重使用证明（采样入口版本门禁拒绝提交前/旧版本）+ 同卡切换 vs 分离部署冷重载的节省量化 |
| **M2** Go CRD/Controller + Volcano + Ray + FSDP2 + NCCL | **逻辑层完成**（集群执行阻塞） | `api/v1`（CRD 类型+准入）、`internal/statemachine`（CAS 迁移+epoch 失效+回执去重）、`internal/lease`（租约+回收流程）、`internal/scheduler`（gang 成组入场+队列准入）、`internal/controllers`（Reconciler 装配）、CRD YAML 清单；`distributed_training.py` 控制器实现检查点→暂停→恢复全链路（退出码 75、门禁时序、自动恢复）；Volcano/Ray/FSDP2/NCCL 实际编排需 GPU+kind 环境 |
| **M3** InferenceService/TidalPolicy/网关 | **决策+执行链路完成** | `internal/tidal` 水位决策（低水位完整窗口/高水位/TTFT 临警/冷却/保底/抢占选择/监控缺失冻结）+ 昼夜/突发/单节点故障回放测试；`cmd/tidal-decision` 执行器（冻结 ConfigMap、检查点请求注解/直投、`--wait-for-release` 确认 Paused+Pod 清零、`--wait-for-inference-release` 摘流后开闸）；`cmd/inference-gateway` 5s 负载窗口（QPS/拒绝率/TTFT P99）；**场景 3** 验收不变式（高峰 TTFT 守线、低谷净卡时>抢占损失）；真实集群摘流/设备回收/训练恢复闭环需 GPU+kind 环境 |
| **M4** Megatron/SGLang/VMM 高级路径 | **未开始** | 依赖 GPU 与对应引擎安装；契约层（TransferMode.VMM_HANDLE、TensorLayout.MOE_EXPERTS 等）已预留 |
| **M5** 生产化 | **未开始** | 依赖 M2–M4 的集群验证、流量基线与监控接入 |

## 3. 版本矩阵（发布前锁定项）

| 组件 | 版本 | 状态 |
|---|---|---|
| 控制协议 proto | v1（phase/shard/checkpoint/service） | 已生成 Python 桩；Go 桩待 protoc-gen-go（见阻塞 B4） |
| CRD schema | traininfer.io/v1 | JSON Schema + CRD YAML 已交付，与 Go 类型对齐 |
| 引擎矩阵 matrix-cpu-ref | 1 | reference-torch（CPU）已验证 |
| 引擎矩阵 matrix-gpu-* | — | **缺失**（需 GPU 环境验证后锁定） |
| 模型 digest | 占位 | **需部署方替换**为受信模型摘要 |
| 等效 QPS 标定 | 占位（rpsPerReplica=20 用于回放） | **需部署方压测标定** |

## 4. 启动命令

```bash
# CPU 基线（既有原型，独立可运行，未修改）
python scripts/single_gpu_loop.py --device cpu --steps 5

# 新 Worker 闭环（契约栈 + 版本门控 + 逐张量校验 + 检查点）
python -m worker.run_loop --device cpu --steps 5
python -m worker.run_loop --device cuda --steps 5      # GPU 冒烟（当前环境阻塞）

# 测试
#   Windows（无 make）:
powershell -File scripts/make.ps1 -Target test-unit
powershell -File scripts/make.ps1 -Target test-tidal
#   或分别：
python -m pytest tests/unit tests/contract tests/e2e tests/fault tests/reference
cd operator && go test ./...
cd operator && go test ./internal/tidal/... -v
#   硬件入口（缺依赖时 SKIP 退出）：
bash scripts/test_gpu_single.sh   # GPU 单卡冒烟
bash scripts/test_kind.sh         # kind 集成（CRD 准入/租约/交接）
bash scripts/test_gpu_multi.sh    # 多卡/多节点
```

## 5. 实测结果

### 2026-11-26 复核（CPU + 本机 kind 控制面）

- Python 测试：**128 passed**（unit/contract/reference/fault/e2e 五类，
  含控制台本地作业生命周期、集群控制台 kubectl 装配与命名空间隔离、
  推理压测端口转发与清理、模型部署/扩缩/停止、潮汐预览与门禁、
  gRPC 控制链路端到端、**场景 2** 新权重使用证明与切换开销量化、
  前端回归测试：四页面共享框架引用、顶栏导航高亮、/api/env 契约、
  静态资源路径遍历防护）。
- Go 测试：**54 passed**（`go test ./...` 无失败，`go vet` 无告警；api/v1、
  cmd/inference-gateway、cmd/tidal-decision、controllers、lease、scheduler、
  statemachine、tidal；含 **场景 3** 高峰 TTFT 守线与低谷净卡时>抢占损失
  验收不变式）。
- **场景 1（跨卡模型验证）**：部署表单填模型产物 SHA-256（可选 Init Container
  按 model-manifest.json 实际校验 PVC 产物，变更即拒绝），压测记录保存
  摘要/镜像/设备池，比较页面对摘要或请求条件不同或缺失时提示；
  回归 `tests/contract/test_model_service.py` + `tests/e2e/test_console_benchmark.py`。
- **场景 2（同卡 GRPO）**：采样入口版本门禁证明下一轮只用新权重（提交前
  ROLLOUT 被 WRONG_VERSION 拒绝、提交后拒绝旧版本）；同卡切换段（排空+同步+
  预热）实测低于分离部署整卡冷重载，给出单轮节省时间与卡时比例
  （`tests/e2e/test_grpo_proof.py`）。
- **场景 3（潮汐让渡）**：执行链路接通——决策器冻结准入 + 检查点请求
  （注解/直投）→ 训练容器退出码 75 → 控制器校验后删 Volcano 子作业、
  Paused 保留 checkpointStep → 执行器确认 Pod 清零后扩容推理；低谷经网关
  摘流确认后逐批释放并开闸。验收不变式：高峰扩容后容量覆盖负载、P99 TTFT
  低于警戒；低谷净训练卡时（释放副本×15m 窗口）> 抢占损失（恢复预算+回退步）
  （`operator/internal/tidal/acceptance_test.go`）。
- 控制台 `python console/server.py`：`/`、`/models`、`/cluster`、`/benchmark`
  均返回 200；统一设计系统（`/static/console.css` + `/static/console.js`）
  正常服务；`/api/env` 返回集群/推理/潮汐配置状态；无集群配置时
  `/api/cluster/jobs` 返回 503 中文提示，未配置推理 URL 时
  `/api/benchmark` 返回 503，未配置潮汐二进制时
  `/api/cluster/tidal-admission` 返回 503（前端显示错误，不崩溃）。
- `go run ./cmd/tidal-decision`：stdin 样本返回 `Decision`（scale-up、
  FreezeSilver）与 `State`，冷却序号递增。
- 本机 kubectl 指向本地 kind 控制面（`~/.kube` 发现缓存 127.0.0.1:54528，
  Volcano batch API 已注册），集群控制台可列出 `traininfer-training`
  命名空间下的分布式作业（含已完成作业状态与检查点步数）。

### 2026-11-23（CPU）

- `python scripts/single_gpu_loop.py --device cpu --steps 5`：版本 0→5，逐轮通过。
- `python -m worker.run_loop --device cpu --steps 5`：
  已发布版本 1–5（单调递增）；每轮 7 个同步桶（共 27,424 B，
  峰值在途 12,288 B，duration ~0.4–0.6 ms）；每张量 `torch.equal`
  校验全部通过；per-phase 计时与 overhead_ratio 按 LLD §1 并集切换
  时长口径输出。overhead_ratio p50≈0.145、p95≈0.161。
  **口径说明**：参考模型训练段仅 ~5 ms（CPU 极小计算量），固定切换
  成本（sync+warmup ~1.2 ms）占比因此偏高；15% 验收线针对真实模型
  规模（训练段秒级），须在 GPU 环境（B1 解除后）复测方为验收依据。
- **gRPC 控制链路实测**（`tests/e2e/test_grpc_loop.py`，localhost 真实套接字）：
  控制器侧独立构造 PhaseCommand 经 `JobCoordinator` 通道投递 3 轮完整
  RL 闭环（版本 1→3）；重复命令（同 opId）重发返回已记录结果不重复执行；
  旧 epoch 命令 STALE_EPOCH 拒绝；损坏 batch_ref digest 拒绝（BATCH_INCOMPLETE）
  且同 opId 失败回执计入去重、新 opId 重试成功；版本提交 CAS 拒跳号；
  心跳 epoch 校验；BroadcastPhase 单 rank 语义（多成员标记 missing）。7/7 通过。
- Python 测试：**82 passed**（unit/contract/e2e/fault/reference 五类，
  contract 含部署清单 YAML 与准入规则一致性测试）。
- Go 测试：**37 passed**（api/v1 9、controllers 6、lease 4、
  scheduler 6、statemachine 6、tidal 6），`go vet` 无告警。
- 潮汐回放：昼夜 24h 曲线出现扩缩潮汐且无振荡（冷却 ≥10m）；
  突发峰值触发预热优先+带检查点抢占（deadline=15s）；
  监控缺失 30m 冻结让渡；单节点故障（TTFT 临警+监控缺口）行为正确。

## 6. 已知限制与待验证项（需相应环境后执行）

| # | 阻塞项 | 受影响测试/验收 | 解除条件 |
|---|---|---|---|
| B1 | 无 GPU 驱动/设备 | `test-gpu-single`、`test-gpu-multi`、GPU 峰值内存上报、NCCL 同步路径 | 提供 GPU 节点 + 驱动 + CUDA 版 torch |
| B2 | 无 kind/docker | `test-kind`（CRD 准入、租约接管、模拟设备交接） | 提供 kind/docker/kubectl |
| B3 | 无 vLLM/Ray/SGLang/Megatron/FSDP2 | M3/M4 引擎矩阵 GPU 条目、VMM 交接、MoE 布局 | 安装对应引擎（GPU 环境） |
| B4 | protoc-gen-go 未安装 | `operator/gen/v1` Go 桩生成、跨语言 gRPC 联调 | 在可执行网络命令的环境运行 `go install google.golang.org/protobuf/cmd/protoc-gen-go && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc` 后 `cd operator && go generate ./...` |
| B5 | 无受信模型权重 digest | 真实模型端到端、引擎矩阵锁定 | 部署方提供模型与摘要 |
| B6 | 无流量基线 | 潮汐 `rpsPerReplica` 标定、早峰 15s 目标实测 | 部署方压测标定等效 QPS |
| B7 | 单节点（无多机拓扑） | gang 多机组、DP/TP/PP 跨 rank、NCCL 全收集 | 提供 ≥2 节点 GPU 组 |

**说明**：所有 CPU 原型与 mock 测试仅计其测试层价值（规格 11 节）；
上表解除前，GPU 执行路径的"通过"不得作为验收依据。
