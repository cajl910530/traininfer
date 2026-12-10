# 大模型训推一体化平台开发实施规格

版本 v1.2 · 配套《大模型训推一体化平台详细设计文档 v1.1》

本规格用于向开发 AI 或工程团队分派整个平台的实现任务。v1.1 提供设计背景，本规格定义目录、契约、关键算法、上线顺序和验收条件。`scripts/single_gpu_loop.py` 是现有 CPU 已验证的原型，保留为最小闭环回归入口。Go 控制面（CRD/Reconciler/Helm）已实现并通过 CPU 验证；GPU 实卡验收套件（B1-B7）脚本已就绪，待在真实 GPU 硬件上执行回填实测数据。多节点训练及在线交付按里程碑逐步推进。

## 1. 工作负载与交付范围

- Gold 离线 RL 作业。实现 rollout、奖励、训练、同步、版本发布与检查点恢复。首发使用规则奖励、单卡 PyTorch/vLLM；逐步接入 FSDP2、Megatron-LM、SGLang 和独立奖励服务。
- Platinum 在线推理。实现服务声明、模型版本与健康探针、流量权重、保底容量、扩容及摘流。设备为整卡，或独立在线节点池中经验证的 MIG 配置。
- Silver 离线训练。实现基于 Volcano 的成组入场、检查点协作抢占、整作业恢复及按检查点边界调整并行拓扑。
- 潮汐控制。配置为线上服务与训练队列之间的容量协调。首发基于 Kubernetes GPU Device Plugin 完成跨 Pod 设备交接。节点磁盘缓存用于加速启动，预热余量用于即时响应。
- 支持部署清单、测试配置、指标告警、操作手册、版本矩阵和复现命令。GPU、驱动、CUDA、NCCL、框架组合在发布前逐一锁定并验证，具体生产 SKU 和模型在压测配置中由部署方提供。

## 2. 仓库与进程边界

以下为目标目录，按实施里程碑创建。

- operator/ 为 Go 控制面。api/ 定义 CRD 和条件，controllers/ 实现 reconcile 及租约，internal/scheduler/ 负责 Volcano 资源编排，internal/tidal/ 负责容量决策。生成的 CRD 与部署清单进入 deploy/。
- worker/ 为 Python 节点运行时。phase.py 实现命令分发与门禁，train/、rollout/ 和 reward/ 存放适配器，sync/ 负责分片计划和执行，checkpoint/ 负责快照提交和恢复。
- native/ 为可选 C++ 扩展。提供 VMM 分配、引用登记和本地 IPC，只有同卡传输测试证明必要且能力探测通过时启用。
- contracts/ 管理带版本的 Protobuf 与清单 JSON Schema。控制指令通过 gRPC 投递给 Python 作业协调器，Ray 在作业内派发 rank 命令。跨语言代码由同一契约生成。
- gateway/ 提供作业提交、查询、取消及在线服务状态入口。首发对接 Kubernetes API；在线推理请求由独立网关代理。
- deploy/ 保存开发与 GPU 测试环境部署配置，tests/ 保存契约、参考数值、故障注入与端到端用例，ops/ 保存告警规则、排障和恢复演练说明。

Kubernetes CRD 保存作业权威状态。Ray 处理易失控制消息，Worker 保持本地活动进程和 GPU 状态。训练样本分配经独立批数据通道，权重经 GPU 通道，检查点经持久化存储，所有大对象绕开 Ray Object Store。

## 3. 声明式资源和访问接口

资源全部 namespaced，并通过 API 校验及准入逻辑拒绝不支持的引擎组合、非法拓扑、缺少保底容量和越权引用。

### 3.1 TrainInferJob

- spec.workloadKind 取 RL 或 OfflineTrain。spec.queue、qosClass、modelRef.digest、engineMatrixRef、checkpointStoreRef 必填。RL 额外填写 trainer、rollout、reward。
- spec.resources 声明 nodes、gpusPerNode、gpuClass、cpu、memory、pinnedMemoryBytes、scratchBytes。并行配置记录 dp、tp、pp、ep、cp 及 rank 映射规则，具体约束由适配器校验。
- spec.run 声明 maxSteps、seed、globalBatchSize、rolloutGroupSize、maxResponseTokens。spec.checkpoint 声明 everySteps、maxAgeSeconds、retention、expectedMaxLostSteps。
- spec.policy 声明 phaseTimeouts、maxRetries、checkpointOnPreempt、允许的传输模式及是否接受 CPU 权重交接。默认通信和单轮超时分别为 30 秒和 300 秒，允许以模型配置覆盖。
- status 保存 observedGeneration、phase、epoch、step、committedWeightVersion、lastCommittedCheckpoint、activeOperation、conditions。每 rank 详情写入事件和 trace。活动操作记录 commandId、目标阶段、成员摘要和截止时间。

### 3.2 InferenceService 与 TidalPolicy

- InferenceService.spec 包含 modelRef.digest、engineMatrixRef、gpuClass、minReadyReplicas、maxReplicas、容量测量配置、TTFT 上限、排空和预热预算。status 保存 readyReplicas、servingRevision、availableCapacity、conditions。
- TidalPolicy.spec 包含 inferenceServiceRef、silverQueueRef、capacityProfile、lowWatermark=0.30、highWatermark=0.75、lowWindow=15m、cooldown、restoreBudget=15s、minReadyReplicas。初始比例和时窗允许按服务覆盖。
- Job 和 Service 的 spec 是用户意图，status 是观察结果。修改运行中的模型或并行拓扑通过新 revision 或新作业触发，避免在活动阶段隐式生效。
- 提交作业返回 namespace/name/uid，查询返回 status，取消通过声明期望停止并等待 reconcile 完成。提交幂等键按租户与请求 ID 保存并校验请求摘要，同键异内容返回冲突。
- 用户只读本租户状态；配置 Pod、设备、租约与服务路由由专用 ServiceAccount 执行。模型、镜像和存储通过受信引用和凭据绑定。Unix socket 校验本机对端身份和分配标识。

## 4. 作业控制协议与状态提交

### 4.1 生命期与阶段顺序

Pending → Admitting → Initializing → Running → Succeeded。异常进入 Recovering，达重试上限进入 Failed。取消与抢占进入 Draining，随后按意图结束或从检查点恢复。

RL Running 内部顺序为 Rollout → Reward → DrainSleep → Train → Sync → WarmupCommit → Rollout。OfflineTrain 执行 Train → Checkpoint → Train。回执集合随阶段定义，例如 Sync 要求全部源与目标参与者报告结束，发布要求全部目标 rank 报告就绪。

1. Controller 持有 leader lease 后读取 CRD，用 resourceVersion 条件写入下一活动操作。节点分配、worker 进程和通信域绑定 jobUid、epoch、rank。
2. 协调器分发 PhaseCommand，字段包含 protocolVersion、jobUid、epoch、step、phase、opId、expectedRanks、deadline、inputVersion、candidateVersion、planHash、batchRef。
3. Worker 校验身份、epoch 和设备所有权，以 jobUid/epoch/step/phase/opId 去重。仅在所需 GPU event 执行完成、通信已收尾、状态观测符合契约时写 PhaseAck。
4. PhaseAck 附带 rank、outcome、batch/version/plan 摘要和 GPU 水位。Controller 去重、验证成员和结果，收齐后用 CAS 推进。连接重建后可重发活动命令；Worker 重启丢失本地状态时升 epoch 并恢复。
5. 发布具有单一提交点。候选权重加载、布局校验、后处理、KV 和探针全部通过后，Controller CAS 写入 committedWeightVersion。采样入口只接受该版本和当前 epoch。发布回执丢失时按 CRD 提交结果重试开门。
6. epoch 失效时先封锁采样和训练入口，再停止旧进程。GPU 新持有者须观察旧进程退出和设备回收，租约过期只触发回收流程。

### 4.2 错误及动作

- INVALID_SPEC 或 UNSUPPORTED_CAPABILITY 在入场时拒绝，condition 给出冲突字段。
- STALE_EPOCH 或 WRONG_VERSION 拒绝执行并上报。重复回执合并，未来阶段回执丢弃并记录。
- GPU_OOM 冻结阶段并输出预算明细；仅当配置允许时按显式策略降低在途桶数或缓存预算后重试。
- SYNC_TIMEOUT、RANK_LOST、GPU_UNHEALTHY 完成诊断、关闭下游入口、终止故障进程组，重建 epoch。新 epoch 能够重新验证完整候选训练源时从同步重试，否则读取持久检查点。
- CHECKPOINT_INCOMPLETE 回退最近已提交清单。权重同步途中禁止原地恢复采样，必须重新验证完整版本。
- 存储暂时失败时退避重试，超过 checkpoint 最大时效后标记降级；暂停依赖可恢复检查点的扩缩容和可控让渡。

## 5. Python 运行时实现契约

### 5.1 采样、奖励和训练

- RolloutAdapter 提供 capabilities、initialize、generate、drain、sleep、wake_weights、load_bucket、finalize_weights、wake_kv、warmup、shutdown。generate 输入 prompt 批及策略版本，输出 token IDs、response mask、旧策略逐 token log probability、采样配置、sampleId、groupId、停止原因和版本。
- RewardAdapter 根据同一 sampleId 返回标量分数与奖励规则版本。首发同步规则奖励，服务化后以 batchId 去重并校验结果完整。无效样本按配置整组丢弃或判本轮失败。
- TrainerAdapter 提供 capabilities、initialize、update、export_shards、quiesce、snapshot、restore、shutdown。训练先校验批完整性、版本及掩码，按 groupId 归一化奖励，忽略 padding。固定训练配置记录 clip 系数、更新次数、归一化 epsilon、KL 系数和参考模型版本。KL 为零的最小配置可无参考模型。无有效响应批返回明确错误，训练指标记录有效 token、组内方差、loss、梯度范数。
- 采样批包含 jobUid、epoch、step、policyVersion、seed、batchId、数据对象 URI 和校验摘要。清单提交后方可训练。大批次经持久或节点共享的数据通道，避免通过控制面传输。

### 5.2 显存门禁和优化器卸载

- 每 rank 分四类预算，常驻、训练、推理与同步。同步预算显式包括训练源、目标权重、桶租借和非托管分配。启动前用权重规模与实测安全余量校验，通过阶段观测检查偏差。
- Gold 的同卡训练与推理工作进程置于单个申请 GPU 的容器。协调器为设备发放阶段使用权。休眠前排空及同步相关流，确认显存达到门限后唤醒训练。同步窗口允许经计划约束的两侧权重同时驻留。
- 首发使用引擎内建接口，保守的 CPU 压测路径可通过主机交接权重。VMM 扩展按映射维度记录 deviceUUID、allocationId、ownerEpoch、用途、对齐字节和引用。销毁遵循完成事件、解除映射、释放引用和关闭句柄顺序，失败按逆序清理。
- 设备侧优化器桶按真实梯度归约完成事件调度。锁页预取、计算流更新及回写用 event 建立依赖，回写完成后可回收槽位，检查点需等待必要回写。按 NUMA 配置锁页配额、在途槽和背压。

## 6. 权重计划与数据面

1. ShardManifest 为每张量记录 canonicalName、shape、dtype、layout、shardRanges、rank、deviceUUID、replicaGroup、transformSpec。生成摘要并绑定当前引擎版本和实例拓扑。
2. 编译器为每个目标分片枚举相交源片，选择唯一 DP 副本，按目标 rank、参数名及偏移固定顺序。普通张量直接交集，QKV、MoE、共享权重、量化通过明确的适配器规则。验证完整覆盖、禁止重复写和越界，未知布局提前拒绝。计划变更必须重新握手。
3. BucketPlan 记录 bucketId、源/目标 rank、字节范围、转换、传输模式、预期字节及 planHash。512 MiB 为示例上限，以阶段显存预算约束切桶和并发。
4. 同节点同卡可用 VMM 可共享句柄与受限 Unix socket 交付 FD。消费者导入后做设备内拷贝，完成事件及导入引用释放后允许源回收。首发简单路径使用 CPU 交接，记录该路径的实际耗时和峰值。
5. 跨卡用独立 NCCL 同步通信组，按确定顺序组织点对点或广播。训练、推理、同步通信域分别管理，故障组整体中止后重建。通过拓扑日志和硬件计数器确认实际链路。
6. 目标端收齐计划后刷新派生权重并将缓存隔离到新版本，然后初始化 KV、重建或验证 CUDA Graph、完成预热。版本提交以后允许后续采样。

## 7. 检查点、一致性与弹性

- 每次快照绑定已完成训练步。保存模型、优化器、学习率调度、各 rank RNG、全局数据游标及拓扑。异步落盘前需冻结或复制所需数据，防止下一步改写。
- 以不可变对象写分片，生成每文件长度和摘要。各 rank 回传持久化结果，通过条件写入发布 manifest，再推进 CRD 指针。节点本地 NVMe 仅暂存，只有共享存储的已提交清单提供跨节点恢复。
- 同拓扑恢复用完整清单就位；跨 world size 恢复由适配器先验证分片与优化器转换、全局 batch 和数据分配。能力缺失时保持原规模。
- 故障恢复可回退策略版本，恢复后的新 epoch 与旧样本隔离。未提交迭代由恢复后的数据游标重放。执行计划记录训练步损失和恢复耗时。
- 预抢占冻结入场并传递硬截止时间。预算足够才启动额外快照；快照超时基于最近持久状态恢复。垃圾清理需跳过任何活动 manifest 与正在写入的作业。

## 8. 潮汐混部和在线服务

1. 根据模型 revision、GPU 类别和实测单副本容量估计等效 QPS，同时观察队列、TTFT、拒绝率及流量增速。监控缺失时冻结让渡。
2. 满足低水位完整窗口且 TTFT 健康时，逐批摘流，等待在途请求排空，终止 Pod，观察 GPU 回收并开放 Silver 配额。每次决策都保持 minReadyReplicas，未完成交接的容量禁止重复分配。
3. 高水位或 TTFT 临近警戒时先启用预热余量并冻结 Silver 新入场。按优先级、最近检查点时效与预计释放 GPU 数选抢占对象，发出带截止时间的命令。
4. 确认设备回收后补充在线副本，校验版本、预热和健康，渐进挂流。Platinum 与训练物理卡隔离。常驻余量承担早峰 15 秒目标，设备交接及冷启动需单独测量。
5. 每次迁移记录 DecisionId、原因、目标量、摘流时间、设备回收时间、就绪和重新接流时间。冷却窗口防止振荡，人工冻结和离线抢占开关需有审计事件。

## 9. 部署、可观测性和验收

- 发布锁定镜像 digest 与引擎兼容矩阵。CI 分 CPU 单测、交叉语言契约、控制器集成、单卡 GPU、多卡/多节点 GPU、线上流量回放。GPU 任务失败、跳过或无设备均单独标记。
- 指标使用 Prometheus，追踪按 jobUid、epoch、step、phase、rank 和版本关联。统计活跃/保留显存、切换耗时、气泡、网络链路、快照时效、拒绝率、TTFT 与恢复用时。高基数字段归日志和 trace。
- CPU 基线入口为 python scripts/single_gpu_loop.py --device cpu --steps 5。其对应 GPU 冒烟入口为 python scripts/single_gpu_loop.py --device cuda --steps 5。两个入口均要求版本递增与每轮逐张量交接校验，GPU 入口需报告实测峰值。
- 为新仓库实现可复现的 make test-unit、make test-kind、make test-gpu-single、make test-gpu-multi、make test-tidal；实现后文档列出前置依赖和样例配置。kind 校验 CRD、幂等入场、租约、取消和模拟设备交接。真实硬件验收通过 GPU 用例。
- 单卡验收包括首轮训练源/推理目标的权重一致，固定输入 logits 对比，错误权重拒绝发布，连续切换显存稳定。多卡验收包括 TP/DP 布局变化、桶中断、rank 死亡和 epoch 重建。
- 潮汐验收回放昼夜曲线、突发峰值和单节点故障，全链路记录 TTFT、排队、拒绝、恢复和训练丢失步数。
- 生产目标为已定义负载下 RL 单轮切换开销比例 P95 小于 5%、集群活跃利用率高于 80%、在线 P99 TTFT 对比独占基线增幅不超过 5%、早峰目标在线容量恢复小于 15 秒。GPU 活跃率与训练 MFU 独立计量，测试报告注明拓扑、统计窗口、容量基线与失败轮次。

## 10. 分阶段开发顺序

- M1 真实单卡。Python Worker、训练与 vLLM 适配器、规则奖励、版本门禁、检查点和 CUDA 数值验收。复用原型的闭环概念，保持原脚本可独立运行。
- M2 Gold 集群。Go CRD/Controller、Volcano 成组入场、Ray 控制分发、FSDP2、NCCL 同步、分片编译器和 rank 故障恢复。通过两节点同步和重新入场试验。
- M3 在线及 Silver。InferenceService、TidalPolicy、网关摘流挂流、检查点抢占、持久恢复、在线保底容量与负载回放。
- M4 高级布局与加速。Megatron-LM、SGLang、MoE 等转换、优化器卸载、VMM/IPC 与 CUDA Graph 复用。每项独立增加版本矩阵和数值、故障、峰值、性能数据。
- M5 上线。租户隔离、容量告警与应急开关、生产配置、压测报告、恢复演练和升级回退。

## 11. 交给开发 AI 的任务指令

以本文、原 LLD 和现有脚本作为输入。先检查仓库与实际 GPU 环境，按 M1 到 M5 分批实施。每次提交给出对应里程碑、已实现接口、启动命令、实测结果和受环境限制未执行的硬件测试。CPU 原型或 mock 测试只计入相应测试层。首次 GPU 部署前从部署方取得模型权重、可用 GPU、驱动和在线流量基线，缺少这些输入时继续完成本地契约与单测，并列出硬件验证的阻塞项。
