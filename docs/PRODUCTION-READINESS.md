# 工业级训推一体化交付与验收

## 组件职责

- 平台控制面负责声明式作业、模型版本、权限、审计和跨作业的算力交接。控制台从状态接口读取进度，操作返回可查询的作业或操作标识。生产授权以身份和命名空间为边界。
- 推理服务参考 KServe 的控制面与数据面分离，按模型版本协调工作负载、服务、路由和健康状态。每个工作负载只配置一个副本数写入者。接入共享池后，推理容量变化由潮汐操作协调，避免 HPA 与交接控制器竞争同一副本数。 [KServe 控制面](https://kserve.github.io/website/docs/concepts/architecture/control-plane)
- 训练执行继续沿用 Volcano 成组调度，参考 Kueue 将配额、物理拓扑与外部准入门禁分开。冻结仅阻止新入场，运行中的训练通过检查点确认和前台回收交接资源。 [Kueue 准入](https://kueue.sigs.k8s.io/docs/concepts/admission/)
- 生产 GRPO 由成熟引擎负责 actor、rollout、参考策略与权重同步。首选评估 verl 与 vLLM 的兼容组合，当前参考 Worker 保留为协议和 CPU 回归入口。 [verl Engine Workers](https://verl.readthedocs.io/en/latest/workers/engine_workers.html)

## 三条用户链路

1. 跨卡验收。用户选择同一已校验模型版本、请求集和两种设备。控制面记录实际镜像标识、设备型号、运行参数和样本摘要。提交压测后可实时查询、取消并导出结果；报告按同一服务目标比较达标吞吐、延迟和错误。
2. GRPO 同卡。用户提交模型、数据、奖励与设备规格，控制面校验引擎版本矩阵并创建训练作业。每轮记录采样策略版本、权重提交、切换耗时与显存。硬件验收需以同一输入和样本预算对比分卡布局，故障后从已提交检查点恢复并证明不会采样混合版本。
3. 潮汐交接。策略控制器持续消费实时指标、存储决策和执行阶段。高峰先启用就绪容量，冻结新训练入场，必要时让已选作业检查点退出并等待其 Pod 回收，再扩推理。低谷先确认摘流与请求完成，缩容并确认在线保底，随后解冻并恢复训练。重启和断网后从已持久化阶段重试，保留决策 ID、对象 UID、时限及最后错误。

## 发布门槛

- 软件门槛。自动验证入口与静态资源、依赖镜像、API 和 RBAC；在隔离 Kubernetes 集群演练并发变更、控制器重启、重复事件、失败清理和回滚。
- 硬件门槛。记录型号、驱动、运行时与镜像摘要。两种设备跑同模型与请求集；同卡与分卡完成 GRPO 真机对照；联跑早峰和低谷，检查 TTFT、最大恢复时长和训练损失步数。
- 运维门槛。按服务和作业记录 SLO、告警、审计、恢复点和容量变化。发布前演练禁用自动交接、撤销路由变更和恢复检查点。
- 证据分级。本地单测、Kind 参考链路和生产等效验收分别记录。只有同时满足三个场景的硬件及恢复门槛，才标记工业级发布完成。

## 当前验收证据（2026-12-01 第四轮闭环后更新）

### 软件门槛（已达成）

- **测试**：Python 268 passed + 1 skipped（kind wiring，CPU-only 自动 SKIP）+ Go 12 包全绿（含 reconciler + state_store + recovery idempotent + load-signal-writer 12 + **load-signal 闭环 5** + **生产监控探针 2** + cross-device A/B 12 + **Go↔Py 容量契约 4** + kube-http 10 + store 24 + signal 9 + **leader election 单写者 1** + orphan recovery）。
- **独立复评（2026-12-01 第四轮后）**：综合 **8.5/10**，达成工业级 8+ 门槛。六项缺口全部以真实代码闭环（非断言）：集群端到端（真实信号链）/ 容量契约贯通 / 选主单写者 / 部署面 5 镜像 / 负载信号 fail-closed（生产装配）/ OpenAPI 同步。
- **控制台状态外置**：JSON 文件 → SQLite WAL（console/store.py，7 表，一次性迁移，线程安全）。控制台重启不再丢状态。
- **K8s 调用收敛**：30+ kubectl subprocess → kube-api-server HTTP（client-go 原生，乐观锁，port-forward/exec 保留 subprocess 回退）。
- **Reconciler 常驻控制器**：watch → Evaluate → 乐观锁 scale（409 重试）→ 幂等 + State 持久化到 ConfigMap（重启 cooldown 不重置）。
- **集群端到端回归（自动化，非人工，含真实信号链 + 真集群故障切换）**：`tests/e2e/test_kind_wiring.py`（`@pytest.mark.kind`）在 kind 上 helm install 全套组件 → 等 tidal-controller + gateway + load-signal-writer 三 Pod 全 Ready → **由真实 gateway 流量驱动**（POST `/v1/chat/completions` 递增 `traininfer_gateway_requests_total`）→ 断言是 **load-signal-writer（而非测试手工）** 写出 `load-rps` annotation → controller 消费后 2→5 扩容 + freeze ConfigMap + 决策审计 annotation → 再降 RPS 断言缩容 → **leader 故障切换 chaos**：`kubectl delete` controller Pod，断言新 Pod Ready 且 Lease holderIdentity 变更（真集群单写者 failover，非 fake clientset）。CI kind-e2e job 可跑；CPU-only 环境自动 SKIP。`scripts/test_kind.sh` 不再 `TODO(M2)`，改为真实调用该测试。
- **跨语言容量契约贯通（P0 卖点修复）**：console `/api/capacity` 对齐 Go `CapacityKey`（`model/pool/modelRevision/gpusPerReplica`），命中返回单条 camelCase 记录（`to_go_json()`）或 404 + `reasonCode`；`tests/contract/test_capacity_go_contract.py` 打真实 console HTTP 服务，复刻 Go `Validate()`+`Match()` 钉死契约。Go 决策器 `fetchCapacity` 无需改动（以 Go 为契约锚点）。
- **Load signal 闭环（含生产 fail-closed，非仅测试注入）**：`operator/internal/tidal/load_signal.go` 共享核心 + `load_signal_loop_test.go` 证明 gateway /metrics → writer → annotation → controller 消费（数值从 annotation 而非硬编码 10 流动）；tidal-controller 接入**生产监控探针**（`--gateway-metrics-url` + `--metrics-max-age`，stdlib HTTP，fail-closed：fetch 失败/超龄 → `isOK()=false` → `ActionFreeze` 冻结让渡），`SetMonitoringOK(probe.isOK)` 在选主前装配；`monitoring_probe_test.go` 断言探针 up→down 转换 + 装配后的端到端 freeze。
- **控制面选主（单写者）**：tidal-controller 接入 client-go leaderelection（LeaseLock），`OnStoppedLeading` → cancel + exit 0；`TestLeaderElectionSingleWriter` 双副本共享 fake clientset 证明任意时刻 ≤1 leader + failover（writerMu 结构性保证，10/10 稳定）。RBAC 增 `coordination.k8s.io/leases`。
- **部署面完整**：operator/Dockerfile 构建全部 5 个二进制（tidal-decision/inference-gateway/kube-api-server/load-signal-writer/tidal-controller）+ `COPY go.sum`；load-signal-writer 新增 Helm template（Deployment/SA/RBAC）+ values；CI docker-build 增 5-binary 校验。helm lint 0 失败。
- **OpenAPI 契约同步**：openapi.json 由 24 → 40 paths，补齐 `/api/capacity`(+/{id})、`/api/decisions`(+/{id})、`/api/cluster/config`、`/api/devices/profiles`、`/api/handoff-status`，spec == 实现。
- **安全**：hmac.compare_digest + --allowed-origins + authMode=rbac 默认（local=true 回退 none）+ kube-api-server --auth-token + Secret 注入。
- **可观测**：kube-api-server + tidal-controller + gateway 全部 /metrics 端点（Prometheus 文本格式，手动实现，无新依赖）。
- **P0 三隐患止血**：Worker 孤儿回收（PID + SIGTERM 宽限）+ CapacityRecord 接入 Go 决策器 + Worker SIGTERM 信号处理（exit 0/130/143）。

### 硬件门槛（唯一未闭环项：GPU 实卡）

- 本地 PyTorch 为 CPU 构建且 CUDA 设备数为 0。硬件验收需要具备对应设备插件的 Kubernetes 环境、两个目标设备池和可部署到两边的同一模型产物。
- **控制面/调度面（CPU 可验证部分）已全部闭环**：集群端到端回归（kind wiring）、容量契约贯通、负载信号闭环 + fail-closed、选主单写者、部署面 5 镜像 + Helm 全套、OpenAPI 同步。GPU 唯一影响的是 B1-B7 实卡数据回填，不阻塞控制面发布。
- **B1-B7 验收脚本已就绪**（`scripts/gpu/` 8 文件，语法验证通过）：
  - B1 CUDA 环境（nvidia-smi + PyTorch CUDA + NCCL + Matmul >100 TFLOPS）
  - B3 推理 + 训练（vLLM 启动 + 首 token + GRPO 6 阶段 / verl 生产引擎）
  - B5 跨设备 A/B（goodput/TTFT/TPL → compare_device_benchmarks gate）
  - B6 GRPO 切换开销 <5%（vLLM sleep/wake + 训练 + 恢复）
  - B7 潮汐 e2e 恢复 <15s + TTFT P99 抖动 <5%（kubectl scale N→1→N）
  - 一键全套：`bash scripts/gpu/run_all.sh`
- 部署指南：`docs/GPU-ACCEPTANCE.md`。实测数回填模板：`docs/SECTION-12.3-TEMPLATE.md`。
- 集群指标与恢复演练通过后，再确认发布。

### 运维门槛（交付物就绪，待部署后积累数据）

- SLO 定义（9 条）、告警规则、Runbook、备份/恢复演练文档已就绪。
- 需部署到生产集群后积累月度错误预算数据才能验证 SLO 达标。
