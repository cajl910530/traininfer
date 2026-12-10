# 无 GPU 测试体系设计：CPU/Kind 环境验证三条 P0 链路

> 设计目标：让三条 P0 链路（跨卡压测→容量记录→潮汐决策 / 同卡 GRPO / 潮汐交接）
> 在 **无 GPU 的 CPU + Kind 环境**有**可执行的验收标准**，并明确区分
> "CPU 测试证明流程正确性"与"GPU 验收证明性能正确性"的边界。
>
> 依据：`docs/PRODUCTION-READINESS.md` 验收标准、`docs/HARDWARE_BLOCKERS.md` B1–B7、
> 现有 224 个测试（Python 170 + Go 54）。

---

## 0. 核心命题：CPU 测试验证什么，GPU 验证什么

| 维度 | CPU/Kind 测试能证明 | GPU 硬件验收必须额外证明 |
|---|---|---|
| **流程正确性** | ✅ 状态机迁移、门禁时序、版本门控、检查点原子性、回执去重、冷却防振荡、幂等、命名空间隔离、API 契约、前端/控制台链路 | —（CPU 已覆盖） |
| **数据正确性** | ✅ 逐张量交接校验（`torch.equal`）、RNG 种子复现、损失/奖励数值（参考模型）、proto 往返一致 | ✅ 真实模型权重 digest 匹配、真实 batch 数值 |
| **性能正确性** | ❌ 仅能证明**计时口径与统计逻辑正确**（P99/overhead_ratio 计算、窗口聚合、分位数公式） | ✅ 真实 TTFT/吞吐/延迟/显存/切换开销绝对值 |
| **容量正确性** | ❌ `rpsPerReplica` 为标定占位（=20） | ✅ 两种真实设备的达标吞吐/TTFT/错误率 A/B 对比 |
| **硬件语义** | ❌ 无 CUDA 卸载/NCCL/多 rank/设备回收 | ✅ GPU 回收、显存峰值上报、NCCL 全收集、设备插件 |

**关键结论**：CPU 测试的验收标准只能是**不变式（invariant）与口径（metric definition）**，
不能是**绝对数值**。例如：
- ✅ CPU 可断言：`overhead_ratio = switch_ms / wall_ms ∈ (0,1)`、`ttft_ms.p99 ≤ latency_ms.p99`、
  扩容后 `load ≤ 0.75` 时 `TTFT ≤ 0.8×limit`、`净卡时 > 抢占损失`。
- ❌ CPU **不可**断言：`overhead_ratio < 5%`（这是 GPU 验收线）、`TTFT P99 抖动 < 5%`（需真实流量）、
  `端到端恢复 < 15s`（需真实设备回收）。

下面所有 L0–L2 的"通过标准"都遵循此原则；L3 才承载绝对数值验收。

---

## 1. 测试分层模型

### L0 单元测试（纯逻辑，CPU，无 I/O 或仅 tmp 文件系统）

**测什么**：单一模块的纯逻辑分支与边界——状态机迁移、决策器分支、检查点原子写/恢复、
版本注册表、奖励归一化、预算算术、分位数/口径函数。

**不测什么**：跨进程/跨服务协作、真实网络、真实设备、真实集群对象语义。

| 项 | 内容 |
|---|---|
| **文件路径模式** | `tests/unit/test_*.py`（Python）；`operator/internal/**/*_test.go`（Go 纯函数） |
| **现有文件** | `tests/unit/{test_budget,test_checkpoint,test_distributed_training,test_phase_gate,test_reward,test_sync_plan,test_trainer,test_versions}.py`；`operator/internal/{tidal,statemachine,lease,scheduler}/*_test.go`、`operator/api/v1/types_test.go` |
| **运行命令** | `python -m pytest tests/unit -q`（Python）；`cd operator && go test ./internal/tidal/... ./internal/statemachine/... ./internal/lease/... ./internal/scheduler/... ./api/v1/... -q`（Go） |
| **通过标准** | 全绿 + `go vet` 无告警；每个分支有正向+反向用例；参考数值（`tests/reference/test_reference_values.py`）逐张量/逐位一致 |
| **与下一层衔接** | L0 是 L1 契约测试与 L2 流程测试的**行为基线**：L1 断言的"API 返回结构"必须与 L0 的"模块返回结构"一致；L2 用 L0 已验证的纯函数作为模拟后端的内核（如 `tidal.Controller.Evaluate` 直接驱动 L2 潮汐流程） |

**典型 L0 断言示例**（已有）：
- `tidal_test.go::TestDayNightReplay` — 24h 回放出现扩缩潮汐且无振荡（冷却 ≥10m）。
- `test_checkpoint.py::test_restore_only_committed` — 未提交清单不可恢复。
- `test_phase_gate.py` — 旧 epoch 命令 `STALE_EPOCH` 拒绝、重复 opId 去重。

---

### L1 契约测试（API 格式 / 协议往返，CPU）

**测什么**：
- proto 消息**字段级往返一致**（serialize→deserialize→字段相等）与枚举名稳定；
- CRD/部署清单**准入规则一致**（合法 Job 通过、非法 Job 拒绝）；
- 控制台 REST API 的**请求/响应 schema**（envelope、字段类型、错误格式）；
- 模型 manifest 的**确定性**（同输入同摘要、覆盖嵌套权重）。

**不测什么**：业务时序、真实后端、性能。

| 项 | 内容 |
|---|---|
| **文件路径模式** | `tests/contract/test_*.py`；（Go 侧 `api/v1` 的 JSON Schema 一致性） |
| **现有文件** | `tests/contract/{test_proto_roundtrip,test_deploy_manifests,test_model_service,test_model_manifest_cli,test_schemas}.py` |
| **运行命令** | `python -m pytest tests/contract -q` |
| **通过标准** | 全绿；任何 proto/CRD/API schema 变更必须同步更新对应用例（防止契约漂移）；错误响应遵循统一格式（`test_error_format_unified`） |
| **与下一层衔接** | L2 的模拟后端**必须返回 L1 已锁定的契约格式**——L2 的压测客户端（`console/benchmark.py`）与 L1 的 `test_proto_roundtrip` 共享同一 SSE/JSON 语义。L1 失败则 L2 的集成断言无意义 |

**新增 L1 用例（本文档 §3 矩阵中标 `[NEW]`）**：
- `[NEW] test_benchmark_sse_contract` — 锁定压测 SSE 事件序列契约（`data:{choices:[{delta}]}` → `data:{usage}` → `data:[DONE]`），与 `benchmark.py::measure` 的解析逻辑双向绑定。
- `[NEW] test_tidal_decision_json_contract` — 锁定 `cmd/tidal-decision` 的 stdin/stdout JSON 契约（`Decision`/`State` 字段），与 `tests/e2e/test_cluster_console.py::test_tidal_preview_invokes_decision_binary_without_mutation_flags` 对接。

---

### L2 流程测试（Kind + 模拟后端，CPU）

**测什么**：三条 P0 链路在**真实 Kubernetes 对象模型**（CRD、Deployment、ConfigMap、
Service、PVC、命名空间、RBAC）上的**端到端流程正确性**，但**数据面用确定性模拟后端**
（模拟推理 SSE / 模拟训练 Job / 模拟设备池）替代真实 GPU 工作负载。

**验收标准（CPU 层）**：以下不变式在 Kind 上可执行且必须成立：
1. **跨卡链路**：两个"设备池"（模拟）部署同一模型产物（相同 SHA-256），对同一请求集
   各跑一次压测；报告**可查询、可取消、可导出**；比较页面**仅在**模型摘要+请求条件
   完全一致时允许比较，否则提示缺失/不一致（不崩溃）。
2. **GRPO 链路**：Job 创建、PVC 预检、检查点目录传递；**采样入口版本门禁**在真实
   Deployment/Job 生命周期下仍拒绝提交前/旧版本；故障后从已提交检查点恢复，
   训练步数接续、不混合版本。
3. **潮汐链路**：门禁按设备池更新（ConfigMap `frozen` + 冻结 epoch 注解）；高峰
   检查点请求（退出码 75）→ 控制器校验 → 删 Volcano 子作业 → `Paused` 保留
   `checkpointStep` → 执行器确认 Pod 清零后扩容推理；低谷经网关摘流确认后逐批释放
   并开闸；**重启/断网后从持久化阶段重试**，保留决策 ID/对象 UID/时限，重复恢复
   只产生一次扩缩容（幂等）。

| 项 | 内容 |
|---|---|
| **文件路径模式** | `tests/e2e/test_*.py`（进程内 Kind/kubectl mock 或真实 kind 控制面）；`scripts/test_kind.sh`（真实 kind 集群） |
| **现有文件** | `tests/e2e/{test_cluster_console,test_console_benchmark,test_grpo_proof,test_grpc_loop,test_console_verl,test_cpu_loop}.py`；`scripts/test_kind.sh` |
| **运行命令** | `python -m pytest tests/e2e -q`（进程内，无需 kind）；`bash scripts/test_kind.sh`（需 kind+docker，缺依赖 SKIP） |
| **通过标准** | 全绿；模拟后端的**确定性**（固定种子）使断言可复现；幂等/重启用例必须证明"重复恢复只产生一次扩缩容" |
| **与下一层衔接** | L2 的**验收不变式**（§3 矩阵 L2 行）逐条映射到 L3 的**绝对数值验收**（§4 对照表）。L2 的模拟设备池参数（`rpsPerReplica`、TTFT 模型）在 L3 用真实标定值替换 |

**当前 L2 缺口（本文档 §2 模拟后端要补齐）**：
- 跨卡链路目前只验证"Pod 选择/端口转发/目标记录"，**缺"两种设备对比"的 A/B 流程**。
- 潮汐链路目前用"模拟排空"，**缺"模拟训练检查点产出 + 模拟 GPU 回收"的完整时间线**。
- GRPO 链路**缺"同卡 vs 分卡布局对照"的流程骨架**（仅字段语义）。

---

### L3 硬件验收（实卡，GPU）

**测什么**：真实模型、真实设备、真实流量下的**性能与容量正确性**。仅当 B1/B3/B5/B6 解除后执行。

**验收标准（绝对数值，来自 PRODUCTION-READINESS.md）**：

| 链路 | 验收项 | 门槛 |
|---|---|---|
| 跨卡 | 两种设备跑同模型同请求集 | 报告含相同模型产物+请求集、各自镜像/设备信息、达标吞吐、TTFT、错误率；比较页允许 A/B |
| GRPO 同卡 vs 分卡 | 切换开销 | **< 5%**（overhead_ratio，真实秒级训练段口径） |
| GRPO 恢复 | 故障后从已提交检查点恢复 | 检查点可加载、训练步数接续、Rollout 使用已提交权重版本（不混合） |
| 潮汐 | 端到端恢复 | **< 15s** |
| 潮汐 | TTFT P99 抖动 | **< 5%** |
| 潮汐 | 训练损失步数 | 可量化（恢复预算 15s + 回退步，净卡时 > 损失） |

| 项 | 内容 |
|---|---|
| **文件路径模式** | `scripts/test_gpu_single.sh`、`scripts/test_gpu_multi.sh`、`scripts/test_kind.sh`（GPU 版）；`worker/run_loop.py --device cuda` |
| **运行命令** | `bash scripts/test_gpu_single.sh`；`python -m worker.run_loop --device cuda --steps 5`；`bash scripts/test_gpu_multi.sh`（≥2 节点） |
| **通过标准** | 上表门槛全部满足；记录型号/驱动/运行时/镜像摘要；证据分级标记为"生产等效验收" |
| **前置条件** | B1（GPU+驱动+CUDA torch）、B3（vLLM/Ray/SGLang/Megatron/FSDP2）、B5（受信模型 digest）、B6（流量基线标定）、B7（多机拓扑，多节点项） |

---

## 2. 模拟后端设计

> 设计原则：**确定性优先，参数化差异**。所有模拟后端以固定种子驱动，
> 使 L2 断言可复现；设备差异用**参数化系数**表达，而非随机噪声。

### 2.1 推理模拟（模拟 vLLM/OpenAI 兼容 SSE 端点）

**现状**：`tests/e2e/test_console_benchmark.py::test_console_benchmark_stream` 已用一个
`ThreadingHTTPServer` 内联 `Endpoint` 返回固定 SSE 流。需**抽成可参数化、可复用的
模拟推理后端**，供 L2 跨卡 A/B 使用。

**新建**：`tests/mocks/inference_backend.py`（新目录 `tests/mocks/`）

```
class MockInferenceBackend:
    """确定性模拟推理 SSE 端点。

    参数（每个"设备池"独立配置，用于跨卡 A/B）：
      - ttft_base_ms:    首 token 基准延迟（如 device-A=120, device-B=200）
      - ttft_load_knee:  负载拐点（负载比→TTFT 的曲率，device 越快 knee 越靠右）
      - tokens_per_sec:  每请求完成 token 速率（决定 TPOT 与吞吐）
      - error_rate:      固定失败率（默认 0，可注入）
      - seed:            RNG 种子（固定，默认 42）

    行为：
      - 请求到达后，sleep(ttft_ms) 再发首 chunk（模拟 TTFT）。
      - 后续每 chunk 间隔 = 1.0 / tokens_per_sec（模拟 TPOT）。
      - ttft_ms = ttft_base_ms * (1 + ttft_load_knee * load_ratio)
        load_ratio = 在途请求数 / 并发上限（确定性，无需真实排队）。
      - 固定 prompt→固定 token 数映射（如 "short"→2 tokens, "longer request"→4），
        使 usage.completion_tokens 确定。
      - SSE 帧格式严格遵循 L1 契约：data:{choices:[{delta:{content}}]} ...
        data:{choices:[],usage:{completion_tokens:N}} ... data:[DONE]
    """
```

**TTFT/吞吐/延迟的模拟口径**（必须与 `benchmark.py::measure` 的测量口径一致）：
- **TTFT** = 首含 `content` 的 chunk 时间 − 请求发出时间（`benchmark.py` 中 `first - start`）。
- **TPOT** = `(last - first) / (tokens - 1)`（`benchmark.py` 已实现，`tokens` 来自 `usage`）。
- **吞吐** = `succeeded / elapsed`（RPS）与 `sum(tokens)/elapsed`（output tok/s）。
- **P50/P95/P99** = `benchmark.py::quantiles` 的 `ceil(n*p/100)-1` 索引公式（L0 已单测该公式）。

**确定性 vs 随机**：
- **默认确定性**（无 RNG）：同参数同请求序列→同 TTFT/TPOT/吞吐，断言可复现。
- **可选 `jitter=0.0..1.0`**：用固定种子 `random.Random(seed)` 叠加 ±jitter 噪声，
  用于 L2 的"TTFT P99 抖动"逻辑验证（验证 P99 计算与抖动度量口径，**不**验证绝对抖动值）。

**用于跨卡对比**：同一请求集 + 同一 `seed`，两个 `MockInferenceBackend` 实例
（device-A / device-B）各起一个端口；控制台对两者分别 `/api/benchmark`，
比较页面读两条记录。**差异完全来自参数**（ttft_base_ms / tokens_per_sec），
从而在 CPU 上验证"比较逻辑只认同摘要+同条件"。

### 2.2 训练模拟（模拟 Job 产出检查点/显存/损失）

**现状**：真实 CPU 参考训练（`worker.train.reference.ReferenceTrainerAdapter`）已能在
tmp 文件系统产出真实检查点（`CheckpointStore`），损失曲线真实可算（参考模型）。
L2 需要的是**在 Kind Job 语义下模拟"检查点产出 + 显存占用 + 损失曲线"**，
供潮汐抢占/恢复链路使用，而无需真实 GPU Job。

**新建**：`tests/mocks/training_backend.py`

```
class MockTrainingJob:
    """模拟训练 Job：按步产出检查点、上报显存与损失。

    参数：
      - steps_per_checkpoint: 每 N 步打检查点（如 3）
      - loss_schedule: 确定性的损失曲线（如 loss(step) = 1.0 / (1 + step)），
        固定种子下可复现，使"恢复后损失接续"可断言。
      - vram_mib_per_step: 显存占用随步增长（如 100 + 10*step），
        用于模拟"训练占用 → 抢占后释放 → GPU 回收"。
      - exit_on_checkpoint_request: 收到检查点请求文件（attempt 匹配）→
        打检查点 → 退出码 75（与 worker/run_loop.py 真实行为一致）。

    产出物（写入 PVC 模拟目录）：
      - step-{N}/shard-*.pt + manifest.json + committed（复用 CheckpointStore 布局）
      - metrics.jsonl：每行 {step, loss, vram_mib, timestamp}
    """
```

**损失曲线可量化**（L2 验收用）：
- 恢复后训练步数接续 = `restored_step == 原步`（`test_cpu_loop.py::test_checkpoint_restore_new_epoch_and_resumes` 已验证进程内版）。
- **损失步数** = 恢复点之后重放的步数 × 每步损失增量；L2 用确定性 `loss_schedule`
  断言"恢复后第 k 步 loss == loss_schedule(restored_step + k)"（证明未跳过/未重复步）。

**显存占用**：CPU 环境无真实 `torch.cuda`，用 `vram_mib_per_step` 参数模拟上报值，
写入 `metrics.jsonl`，供潮汐链路"确认 GPU 回收"（Pod 清零 + 显存归零）断言。
（`test_cpu_loop.py::test_cuda_phase_metrics_include_peak_and_whole_device_free_memory`
已验证**真实 `torch.cuda` 被 mock 时**的字段口径，L2 沿用同一口径。）

### 2.3 设备模拟（模拟两种"设备"差异，用于跨卡对比）

**现状**：`operator/api/v1` 已有"设备池（pool）"概念（`TidalPolicy`/`inference-gateway`
按 pool 观测）。跨卡对比需要**两个参数化设备画像**。

**新建**：`tests/mocks/device_profiles.py`

```
# 两种设备的确定性画像（参数化，非随机）：
DEVICE_PROFILES = {
    "device-A": {   # 模拟"快卡"
        "model": "A100-80G", "ttft_base_ms": 120, "ttft_load_knee": 0.3,
        "tokens_per_sec": 40, "rps_per_replica": 30, "vram_mib": 81920,
    },
    "device-B": {   # 模拟"慢卡"
        "model": "L4-24G",  "ttft_base_ms": 200, "ttft_load_knee": 0.5,
        "tokens_per_sec": 22, "rps_per_replica": 18, "vram_mib": 24576,
    },
}
# 跨卡 A/B 时：同一模型产物 SHA-256 + 同一请求集，
# 两个 pool 各挂一个 MockInferenceBackend(profile) + 设备画像写入压测记录。
# 断言：比较页只在 modelDigest 与 requestSet 一致时允许比较；
#       device-A 的达标吞吐/TTFT 数值 ≠ device-B（差异来自画像，非随机）。
```

**关键**：设备差异**只通过参数**（ttft_base_ms / tokens_per_sec / rps_per_replica）
体现，**绝不**通过随机噪声——否则 L2 的 A/B 断言不可复现。`rps_per_replica` 在
L2 用画像值替代 B6 的标定占位（=20），在 L3 用真实压测标定值替换。

---

## 3. 验收用例矩阵

> 每条 P0 链路 × 每层 × 具体断言。`[EXIST]` = 已有测试，`[NEW]` = 本文档新增。
> 通过标准遵循 §0 原则：L0–L2 断不变式/口径，L3 断绝对数值。

### 链路 1：跨卡压测 → 容量记录 → 潮汐决策

| 层 | 测试文件::函数 | 输入 | 断言（通过标准） |
|---|---|---|---|
| L0 | `tests/unit/`（新增 `test_quantiles.py`）::`test_quantile_formula_p99` `[NEW]` | 已知序列 `[1..100]` | `p99 == 99`（`ceil(100*0.99/100)-1` 索引），验证 `benchmark.py::quantiles` 公式 |
| L0 | `tidal_test.go`::`TestScaleUpCoversLoad` `[EXIST]` | 80 QPS / 20 每副本 / 1 ready | `need == 3`；扩容后 `load ≤ 1.0` |
| L0 | `tidal_test.go`::`TestPreemptOnlyCheckpointCapableSilver` `[EXIST]` | 1 有 ckpt + 1 无 ckpt 候选 | 抢占 `with-ckpt`；仅无 ckpt 时不可抢占 |
| L1 | `tests/contract/test_proto_roundtrip.py`::`test_service_messages_roundtrip` `[EXIST]` | service proto 消息 | 字段级往返一致 |
| L1 | `tests/contract/`（新增 `test_benchmark_sse_contract.py`）::`test_benchmark_sse_contract` `[NEW]` | 固定 SSE 字节流 | 解析出 2 content chunk + usage + `[DONE]`；与 `benchmark.py::measure` 口径一致 |
| L2 | `tests/e2e/test_console_benchmark.py`::`test_console_benchmark_stream` `[EXIST]` | 内联模拟 SSE + 真实控制台 | `succeeded==4, errors==0`；`outputTokensPerSecond ≈ 2×RPS`；`ttftMs.p99 ≤ latencyMs.p99`；慢流取消保留部分样本；重启后可重读 |
| L2 | `tests/e2e/test_cluster_console.py`::`test_cluster_benchmark_forwards_ready_deployment_and_cleans_up` `[EXIST]` | Kind 模拟 Deployment + 端口转发 | 转发到 ready Deployment，结束后清理 |
| L2 | `tests/e2e/test_console_benchmark.py`（新增跨卡 A/B 用例）::`test_cross_device_ab_report_and_compare_gate` `[NEW]` | 两个 `MockInferenceBackend`（device-A/B 画像）+ 同模型 SHA-256 + 同请求集 | 两条记录各含 `modelDigest/image/acceleratorModel`；比较页**仅在**摘要+请求条件一致时允许；摘要不同→提示不一致不崩溃；device-A 吞吐 ≠ device-B（参数差异） |
| L2 | `tests/e2e/test_console_benchmark.py`（新增）::`test_cross_device_missing_digest_blocks_compare` `[NEW]` | 一条记录缺 `modelDigest` | 比较页拒绝比较并给出中文提示（不 500） |
| L3 | `scripts/test_gpu_single.sh`（新增跨卡段）`[NEW]` | 两种真实 GPU 池 + 受信模型 + 真实请求集 | A/B 报告含真实镜像/设备/达标吞吐/TTFT/错误率；比较页允许 A/B；数值为真实标定 |

### 链路 2：同卡 GRPO（→ 分卡对照）

| 层 | 测试文件::函数 | 输入 | 断言（通过标准） |
|---|---|---|---|
| L0 | `tests/unit/test_phase_gate.py`（已有去重/epoch 用例）`[EXIST]` | 重复 opId / 旧 epoch 命令 | 去重返回已记录结果；`STALE_EPOCH` 拒绝 |
| L0 | `tests/unit/test_versions.py`::（版本 CAS 用例）`[EXIST]` | 跳号提交 | CAS 拒跳号 |
| L0 | `tests/unit/test_checkpoint.py`::`test_restore_only_committed` `[EXIST]` | 未提交/已提交清单 | 仅已提交可恢复；重复提交幂等 |
| L0 | `tests/reference/test_reference_values.py` `[EXIST]` | 固定种子参考模型 | 损失/奖励/采样逐位一致 |
| L1 | `tests/contract/test_proto_roundtrip.py`::`test_phase_command_roundtrip` `[EXIST]` | PhaseCommand/Ack | 字段往返一致；枚举名稳定 |
| L2 | `tests/e2e/test_grpo_proof.py`::`test_next_round_sampling_rejects_pre_commit_and_accepts_only_new_version` `[EXIST]` | 提交前/后 ROLLOUT 命令 | 提交前 `WRONG_VERSION`；提交后旧版本拒绝、新版本放行 |
| L2 | `tests/e2e/test_grpo_proof.py`::`test_weights_changed_each_round_and_rollout_model_matches_committed` `[EXIST]` | 3 轮训练 | 每轮 `weights_changed`；rollout 权重 == 提交版本（逐张量） |
| L2 | `tests/e2e/test_cpu_loop.py`::`test_checkpoint_restore_new_epoch_and_resumes` `[EXIST]` | 步 3 打 ckpt 后崩溃 | `restored_step==3, new_epoch==2, weight_version==3`；恢复后版本 4,5 接续 |
| L2 | `tests/e2e/test_cpu_loop.py`::`test_offline_worker_honors_checkpoint_request_and_leaves_restorable_state` `[EXIST]` | 检查点请求文件 | 退出码 75；`latest_committed==1`；可恢复 |
| L2 | `tests/e2e/test_grpo_proof.py`（新增）::`test_grpo_restore_no_version_mixing_after_fault` `[NEW]` | 故障注入（丢弃 coord）→ 从 ckpt 恢复 | 恢复后 `can_sample(新)=True`、`can_sample(旧)=False`；`restored_step` 接续；损失第 k 步 == `loss_schedule(restored+k)` |
| L2 | `tests/e2e/test_grpo_proof.py`（新增）::`test_split_layout_skeleton_reports_two_devices` `[NEW]` | `cuda-split` 语义（CPU 下 mock 双设备字段） | `rollout_device != train_device` 且均记录；真实双卡校验在 L3 |
| L3 | `scripts/test_gpu_single.sh`（新增 GRPO 段）`[NEW]` + `worker/run_loop.py --device cuda` | 同模型同样本预算，同卡 vs 分卡 | **切换开销 < 5%**（真实秒级训练段）；检查点可加载、步数接续、Rollout 用已提交版本、不混合 |

### 链路 3：潮汐交接（高峰让渡 / 低谷回收 / 恢复）

| 层 | 测试文件::函数 | 输入 | 断言（通过标准） |
|---|---|---|---|
| L0 | `tidal_test.go`::`TestDayNightReplay` `[EXIST]` | 24h 昼夜曲线 | 出现扩缩潮汐且无振荡（冷却 ≥10m） |
| L0 | `tidal_test.go`::`TestMonitoringGapFreezesHandoff` `[EXIST]` | 监控缺失 30m | 冻结让渡 |
| L0 | `tidal_test.go`::`TestCooldownNoOscillation` `[EXIST]` | 连续决策 | 冷却内不反复扩缩 |
| L0 | `acceptance_test.go`::`TestPeakTTFTHeldAfterScaleUp` `[EXIST]` | 早峰 80 QPS 回放 | 扩容后 `load≤0.75` 时 `TTFT ≤ 0.8×limit`；稳态 TTFT 健康 |
| L0 | `acceptance_test.go`::`TestLowTroughNetCardTimeExceedsPreemptionLoss` `[EXIST]` | 低谷完整低水位窗口 | `净卡时 > 抢占损失`（≥ 释放窗口 90%） |
| L0 | `operator/internal/lease/*_test.go`::`TestAcquireRenewRelease` `[EXIST]` | 租约获取/续/放 | 幂等接管、过期回收 |
| L0 | `operator/internal/scheduler/*_test.go`::`TestAdmitSufficientCapacity` `[EXIST]` | gang 入场 | 容量足够则准入 |
| L1 | `tests/contract/test_deploy_manifests.py`::`test_crd_manifests_well_formed` `[EXIST]` | CRD 清单 | 清单合法、准入规则一致 |
| L1 | `tests/contract/`（新增 `test_tidal_decision_json_contract.py`）::`test_tidal_decision_json_contract` `[NEW]` | `cmd/tidal-decision` stdin 样本 | stdout `Decision`/`State` 字段符合契约（scale-up/FreezeSilver/冷却序号递增） |
| L2 | `tidal-decision/main_test.go`::`TestRunPublishesFreezeForSpecifiedPool` `[EXIST]` | 高峰决策 | 冻结 ConfigMap（pool=frozen + epoch 注解） |
| L2 | `tidal-decision/main_test.go`::`TestScaleDownRequiresDrainForThisDecisionAndPreservesFloor` `[EXIST]` | 低谷缩容 | 需本决策的排空确认；保持 minReady 下限 |
| L2 | `tidal-decision/main_test.go`::`TestInferenceReleaseWaitsForReadySurvivorsAndTerminatingPods` `[EXIST]` | 摘流+Pod 回收 | 等 ready 存活 + terminating Pod 清零 |
| L2 | `tidal-decision/main_test.go`::`TestReleaseRequiresMatchingCheckpointAndNoPods` `[EXIST]` | 检查点回执 | 检查点匹配 + Pod 清零才开闸 |
| L2 | `tidal-decision/main_test.go`::`TestHandoffFreezeMatchesRefreshButRejectsNewCycle` `[EXIST]` | 重复恢复 | 重复恢复只产生一次扩缩容（幂等） |
| L2 | `tests/e2e/test_cluster_console.py`::`test_tidal_admission_reads_frozen_pools_in_selected_namespace` `[EXIST]` | Kind ConfigMap | 门禁按设备池更新、命名空间隔离 |
| L2 | `tests/e2e/test_cluster_console.py`::`test_tidal_preview_invokes_decision_binary_without_mutation_flags` `[EXIST]` | 预览 | 调用决策二进制无 mutation flag |
| L2 | `tests/e2e/test_console.py`::`test_console_resumes_interrupted_job_from_checkpoint` `[EXIST]` | 中断后恢复 | 从检查点恢复 |
| L2 | `tests/e2e/`（新增 `test_tidal_recovery_idempotent.py`）::`test_tidal_restart_resumes_from_persisted_stage` `[NEW]` | 执行器重启/断网（kill 进程） | 新进程接续原操作；保留 Decision ID/对象 UID/时限/最后错误；重复恢复只一次扩缩容 |
| L3 | `scripts/test_kind.sh`（GPU 版）+ 真实集群时间线 `[NEW]` | 真实网关请求 + 真实训练 ckpt + 真实 GPU 回收 | **端到端恢复 < 15s**；**TTFT P99 抖动 < 5%**；训练损失步数可量化；记录完整时间线 |

---

## 4. "CPU 测试通过 → GPU 验收"对照映射

> 每行：CPU 测试证明了什么 → GPU 还需额外证明什么。这是"证据分级"（PRODUCTION-READINESS.md）的落地。

| # | CPU 测试（已证明） | GPU 验收还需额外证明（B 项解除后） |
|---|---|---|
| M1 | 跨卡比较页**只认同模型摘要+同请求条件**，否则拒绝比较不崩溃（L2 `test_cross_device_ab_report_and_compare_gate`） | 两种**真实设备**跑出真实的达标吞吐/TTFT/错误率，且数值差异是真实的硬件差异（非参数）；镜像摘要/设备型号记录为真实值（B1/B5） |
| M2 | 压测**计时口径正确**：`ttftMs.p99 ≤ latencyMs.p99`、`outputTok/s ≈ tokens×RPS`、P99 公式（L0/L2） | **绝对 TTFT/吞吐/延迟值**达标（真实模型+真实流量）；`rpsPerReplica` 用真实标定替代占位 20（B6） |
| M3 | 潮汐**决策不变式**：扩容后容量覆盖负载、稳态 TTFT 守线、净卡时>抢占损失（L0 `acceptance_test.go`） | **端到端恢复 < 15s**、**TTFT P99 抖动 < 5%**（真实设备回收+真实网关请求+真实训练恢复时间线）（B1/B6） |
| M4 | 检查点**原子提交/恢复/步数接续/不混合版本**（L0/L2 `test_grpo_proof`+`test_cpu_loop`） | 检查点在**真实 GPU 上可加载**、训练步数接续、Rollout 确实用已提交权重（非 CPU 参考模型）；显存峰值真实上报（B1/B3） |
| M5 | 同卡切换**开销口径可统计**：`overhead_ratio = switch_ms/wall_ms ∈ (0,1)`（L2 `test_colocated_switch_overhead_is_bounded_and_reported`） | **切换开销绝对值 < 5%**（真实秒级训练段，CPU 段极小导致占比偏高，不作验收依据）（B1/B3） |
| M6 | 抢占**只选有检查点的 Silver**、按优先级/时效选择（L0 `TestPreemptOnlyCheckpointCapableSilver`） | 抢占触发后**真实 GPU 回收 + 推理就绪 + 探针**在 15s 预算内完成（B1） |
| M7 | 门禁/冷却/幂等：**重复恢复只一次扩缩容**、监控缺失冻结（L0/L2 `tidal-decision/main_test.go`） | **真实断网/重启**后从持久化阶段恢复，保留 Decision ID/UID/时限（真实集群对象）（B1/B2） |
| M8 | 版本门控：**提交前/旧版本采样被拒**（L2 `test_next_round_sampling_rejects_pre_commit...`） | 真实 vLLM/verl 引擎下**采样确实用新权重**（引擎级证明，非 CPU 参考 rollout）（B3） |

**一句话**：CPU 层把"流程、口径、不变式"钉死为可回归的断言；GPU 层只负责把
**绝对数值**（<5% / <15s / <5% 抖动 / 真实吞吐）补上，并证明数值差异来自真实硬件而非 mock。

---

## 5. 回归策略（CI 分层）

| 层 | 进 CI 每次跑（PR 门禁） | 进 nightly | 只进硬件验收（手动/有 GPU 时） |
|---|---|---|---|
| **L0 单元** | ✅ 全部（`pytest tests/unit` + `go test ./internal/... ./api/v1/...`，~秒级） | — | — |
| **L1 契约** | ✅ 全部（`pytest tests/contract`，防 proto/CRD/API 漂移） | — | — |
| **L2 流程（进程内，无 kind）** | ✅ `pytest tests/e2e` 中标记 `@pytest.mark.local` 的子集（控制台/门禁/检查点恢复/跨卡 A/B，~分钟级） | ✅ 全量 `pytest tests/e2e` + `tests/fault` + `tests/reference` | — |
| **L2 流程（真实 kind）** | ⚠️ 仅 `scripts/test_kind.sh` 的**准入+CRD**段（快） | ✅ 完整 `bash scripts/test_kind.sh`（CRD 准入/租约/交接/幂等/重启） | — |
| **L3 硬件** | ❌ | ❌ | ✅ 全部（`test_gpu_single.sh`/`test_gpu_multi.sh`/真实集群时间线），仅在有 GPU+kind+引擎时跑 |

**标记约定**：
- `@pytest.mark.local`：进程内可跑（mock 后端，无需 kind）→ 进 PR 门禁。
- `@pytest.mark.kind`：需 kind+docker → nightly（缺依赖 SKIP，不阻断 PR）。
- `@pytest.mark.gpu`：需 GPU+引擎 → 仅硬件验收（`scripts/test_gpu_*.sh` 内置 B1/B3 检查，缺则 SKIP）。

**为什么这么分**：
- L0/L1 快且纯逻辑，是**回归红线**，任何 PR 必须绿。
- L2 进程内版用确定性 mock，足够快进 PR；真实 kind 版慢（建集群），进 nightly。
- L3 有硬件依赖，**绝不能**进 CI（无 GPU 环境会全 SKIP 或误报）。

---

## 6. 测试数据管理（固定种子 / 固定请求集 / 固定模型产物）

> 原则：**单一事实来源 + 内容寻址**。所有确定性输入入库版本化，运行时只读。

### 6.1 固定种子
- 全局默认种子 `42`（与现有 `JobConfig(seed=42)`、`Coordinator` 一致）。
- 所有 mock 后端（§2）以 `seed=42` 构造 `random.Random(42)` / `torch.manual_seed(42)`。
- `tests/reference/test_reference_values.py` 锁定参考模型在 `seed=42` 下的**逐位数值基线**
  （损失/奖励/采样张量），任何数值回归在此层暴露。
- **禁止**在测试中用 `time.time()`/`uuid4()`/未播种 RNG 作为断言输入。

### 6.2 固定请求集（跨卡 A/B 共用）
- **新建** `tests/data/request_sets/cross-device-suite.jsonl`（入库版本化）：
  ```jsonl
  {"id": "short", "prompt": "short", "max_tokens": 4, "expected_tokens": 2}
  {"id": "longer", "prompt": "longer request", "max_tokens": 8, "expected_tokens": 4}
  {"id": "multi-turn", "prompt": ["short", "longer request"], "max_tokens": 8, "expected_tokens": 4}
  ```
- `expected_tokens` 与 `MockInferenceBackend` 的 prompt→token 映射**双向锁定**（L1 契约用例断言一致）。
- 跨卡 A/B 的**两条压测记录必须引用同一 `request_set_sha256`**——比较页以此 + `modelDigest`
  作为"同条件"判据（§3 链路 1 L2 断言）。

### 6.3 固定模型产物（内容寻址）
- **模型 manifest** 复用现有 `scripts/model_manifest.py`（`test_model_manifest_cli.py::test_model_manifest_is_deterministic_and_covers_nested_weights` 已锁定确定性）。
- **测试模型产物**：CPU 层用现有参考模型（8 词表/32 维）生成**固定权重文件**
  `tests/data/models/ref-8v32-ckpt/`（`seed=42` 下 `Policy.state_dict()` 落盘，入库或 git-lfs），
  其 `model-manifest.json` 含 SHA-256。
- 跨卡 A/B 两个 pool 部署**同一 `modelDigest`**（同一 SHA-256），差异只来自设备画像。
- **受信模型 digest**（B5）：部署方提供真实模型后，替换 `tests/data/models/` 为真实产物，
  manifest SHA-256 更新并入库；L3 用此 digest 做端到端。
- **流量基线**（B6）：`rpsPerReplica` 标定值在 `tests/data/baselines/rps-per-replica.json`
  记录（CPU 层用画像值 30/18，真实标定后替换），潮汐 L2 回放读取此文件。

### 6.4 数据目录布局（建议）
```
tests/data/
  request_sets/cross-device-suite.jsonl      # 固定请求集
  models/ref-8v32-ckpt/                      # 固定参考模型产物（seed=42）
    weights/...
    model-manifest.json                      # 含 SHA-256
  baselines/rps-per-replica.json             # 流量基线（占位→真实标定）
  reference_values/                          # L0 数值基线（损失/奖励逐位）
```

---

## 附：新增测试用例清单（≥20，名称 + 输入 + 期望输出）

> 覆盖三条链路 × L0/L1/L2。标 `[GPU]` 的为 L3 入口（无 GPU 时 SKIP）。

### 链路 1：跨卡压测 → 容量记录 → 潮汐决策

| # | 用例（文件::函数） | 输入 | 期望输出/断言 |
|---|---|---|---|
| 1 | `tests/unit/test_quantiles.py::test_quantile_formula_p99` `[NEW]` | 序列 `list(range(1,101))` | `quantiles` 返回 `p99 == 99`、`p50 == 50`、`p95 == 95`（验证 `ceil(n*p/100)-1` 索引） |
| 2 | `tests/contract/test_benchmark_sse_contract.py::test_benchmark_sse_contract` `[NEW]` | 固定 SSE 字节流（2 content + usage + `[DONE]`） | 解析出 `first/last/tokens=2`；`ttft > 0`、`tpot > 0`；`[DONE]` 后停止 |
| 3 | `tests/contract/test_benchmark_sse_contract.py::test_benchmark_sse_rejects_non_string_content` `[NEW]` | `delta.content = 123`（非 str） | `measure` 报 `流式响应的正文不是字符串`，`errors==1` |
| 4 | `tests/e2e/test_console_benchmark.py::test_cross_device_ab_report_and_compare_gate` `[NEW]` | 2×`MockInferenceBackend`（A: ttft120/40tps, B: ttft200/22tps）+ 同模型 SHA-256 + 同请求集 | 两条记录各含 `modelDigest/image/acceleratorModel`；比较页允许 A/B；`sloPassRate` 计算正确；A 吞吐 > B 吞吐（参数差异，确定） |
| 5 | `tests/e2e/test_console_benchmark.py::test_cross_device_missing_digest_blocks_compare` `[NEW]` | 一条记录缺 `modelDigest` | 比较页拒绝比较，返回中文提示（不 500、不空指针） |
| 6 | `tests/e2e/test_console_benchmark.py::test_cross_device_condition_mismatch_blocks_compare` `[NEW]` | 同模型但不同 `request_set_sha256` | 比较页提示"请求条件不同"，拒绝比较 |
| 7 | `operator/internal/tidal/acceptance_test.go::TestScaleUpCoversLoad` `[EXIST]` | 80 QPS / 20 每副本 / 1 ready | `need==3`；扩容后 `load≤1.0` |
| 8 | `tests/e2e/test_cluster_console.py::test_tidal_admission_reads_frozen_pools_in_selected_namespace` `[EXIST]` | Kind ConfigMap（pool 冻结） | 门禁按设备池更新；命名空间隔离（跨 ns 读不到） |
| 9 | `scripts/test_gpu_single.sh::cross_device_gpu_ab` `[GPU][NEW]` | 两种真实 GPU 池 + 受信模型 + 真实请求集 | A/B 报告含真实镜像/设备/达标吞吐/TTFT/错误率；比较页允许 A/B（B1/B5/B6 解除后） |

### 链路 2：同卡 GRPO（→ 分卡对照）

| # | 用例（文件::函数） | 输入 | 期望输出/断言 |
|---|---|---|---|
| 10 | `tests/e2e/test_grpo_proof.py::test_grpo_restore_no_version_mixing_after_fault` `[NEW]` | 跑 3 步→打 ckpt→丢弃 coord→新 coord 恢复 | `restored_step==3`、`new_epoch==2`；`can_sample(4)=True`、`can_sample(3)=False`；恢复后第 1 步 loss == `loss_schedule(4)` |
| 11 | `tests/e2e/test_grpo_proof.py::test_grpo_loss_curve_quantified_after_restore` `[NEW]` | `loss_schedule(step)=1/(1+step)`，恢复后跑 2 步 | `loss[0]==1/(1+4)`、`loss[1]==1/(1+5)`（证明未跳步/未重复，损失步数可量化） |
| 12 | `tests/e2e/test_grpo_proof.py::test_split_layout_skeleton_reports_two_devices` `[NEW]` | mock 双 cuda 设备字段（CPU 下） | `rollout_device != train_device` 且均记录；`memory_sample_device`/`rollout_memory_sample_device` 分别正确 |
| 13 | `tests/e2e/test_cpu_loop.py::test_cuda_phase_metrics_include_peak_and_whole_device_free_memory` `[EXIST]` | mock `torch.cuda`（peak=3MiB, free=12MiB） | `phases["sync"].peak_active_mib==3`、`phases["drain_sleep"].device_free_mib==12`；双设备时两设备分别采样 |
| 14 | `tests/e2e/test_grpo_proof.py::test_colocated_switch_overhead_is_bounded_and_reported` `[EXIST]` | 6 轮闭环 | 每轮 `0 < overhead_ratio < 1`；六阶段 `phase_ms` 齐全 |
| 15 | `tests/unit/test_checkpoint.py::test_recover_partial_skips_committed` `[EXIST]` | 部分损坏的 step 目录 | 恢复跳过已提交、检测损坏分片（`CheckpointError`） |
| 16 | `tests/e2e/test_cpu_loop.py::test_kl_resume_requires_original_reference_policy` `[EXIST]` | KL>0，换 seed 恢复 | `RuntimeError("KL reference...")`（参考策略必须一致） |
| 17 | `tests/e2e/test_grpo_proof.py::test_next_round_sampling_rejects_pre_commit_and_accepts_only_new_version` `[EXIST]` | 提交前/后 ROLLOUT 命令 | 提交前 `WRONG_VERSION`（"not committable"）；提交后旧版本拒绝、新版本放行 |
| 18 | `scripts/test_gpu_single.sh::grpo_gpu_switch_overhead` `[GPU][NEW]` | 同模型同样本，同卡 vs 分卡 | **切换开销 < 5%**（真实秒级训练段）；检查点可加载、步数接续、不混合版本（B1/B3 解除后） |

### 链路 3：潮汐交接（高峰/低谷/恢复）

| # | 用例（文件::函数） | 输入 | 期望输出/断言 |
|---|---|---|---|
| 19 | `tests/e2e/test_tidal_recovery_idempotent.py::test_tidal_restart_resumes_from_persisted_stage` `[NEW]` | 执行器跑到一半 kill 进程→重启 | 新进程接续原操作；保留 Decision ID/Deployment UID/Deadline/最后错误；**重复恢复只一次扩缩容**（幂等） |
| 20 | `tests/e2e/test_tidal_recovery_idempotent.py::test_tidal_network_partition_then_recover` `[NEW]` | 模拟断网（kubectl 超时）→ 恢复 | 断网期间冻结让渡（fail-closed）；恢复后从持久化阶段重试，不重复扩容 |
| 21 | `tests/contract/test_tidal_decision_json_contract.py::test_tidal_decision_json_contract` `[NEW]` | `cmd/tidal-decision` stdin 样本（高峰） | stdout `Decision.Action=="scale-up"`、`FreezeSilver==true`、`State.Seq` 递增；JSON 字段符合契约 |
| 22 | `tests/mocks/training_backend_test.py::test_mock_training_exit75_leaves_restorable_ckpt` `[NEW]` | `MockTrainingJob`（steps_per_ckpt=3）+ 检查点请求文件 | 退出码 75；`latest_committed==3`；`metrics.jsonl` 含 3 行 `{step,loss,vram_mib}`；`loss==loss_schedule(step)` |
| 23 | `tests/mocks/inference_backend_test.py::test_mock_inference_deterministic_ttft` `[NEW]` | 固定参数 + 固定请求序列，跑两次 | 两次 `ttftMs/latencyMs/requestsPerSecond` 完全一致（确定性） |
| 24 | `tests/mocks/inference_backend_test.py::test_mock_inference_jitter_reproducible_with_seed` `[NEW]` | `jitter=0.2, seed=42`，跑两次 | 两次 P99 一致（同种子可复现）；`jitter=0` 时无抖动 |
| 25 | `tests/e2e/test_cluster_console.py::test_tidal_preview_invokes_decision_binary_without_mutation_flags` `[EXIST]` | 预览请求 | 调用决策二进制无 mutation flag（只读预览） |
| 26 | `operator/cmd/tidal-decision/main_test.go::TestHandoffFreezeMatchesRefreshButRejectsNewCycle` `[EXIST]` | 重复 handoff 恢复 | 重复恢复只一次扩缩容；新 cycle 被拒 |
| 27 | `scripts/test_kind.sh::tidal_gpu_e2e_recovery` `[GPU][NEW]` | 真实网关请求 + 真实训练 ckpt + 真实 GPU 回收 | **端到端恢复 < 15s**；**TTFT P99 抖动 < 5%**；训练损失步数可量化；完整时间线（B1/B6 解除后） |

---

## 落地优先级（建议执行顺序）

1. **P0-1**：新建 `tests/mocks/{inference_backend,training_backend,device_profiles}.py`（§2），
   解锁跨卡 A/B 与潮汐 GPU 回收的 L2 流程。
2. **P0-2**：落地 §3 链路 1 的 L2 跨卡 A/B 用例（#4/#5/#6）——当前最大缺口。
3. **P0-3**：落地 §3 链路 3 的 `test_tidal_recovery_idempotent.py`（#19/#20）——
   重启/断网幂等是 PRODUCTION-READINESS.md 明确要求的 L2 验收项。
4. **P1**：L1 契约补齐（#2/#3/#21）防 proto/JSON 漂移。
5. **P1**：固定测试数据目录 `tests/data/`（§6）入库版本化。
6. **P2**：CI 标记（`local`/`kind`/`gpu`）+ nightly 真实 kind（§5）。
7. **P2**：L3 GPU 入口（#9/#18/#27）脚本骨架，B1/B3/B5/B6 解除后填充真实断言。
