# 三个场景的交付设计

本文完整记录三个交付场景的设计与实现状态，以及支撑它们的
操作手册（模型产物清单、推理网关、verl 验证）。

## 场景 1：跨卡验收

模型部署绑定产物摘要、推理镜像与设备池，压测记录请求指纹、
并发、目标速率和指标。固定速率模式按独立时间表发请求，并发已满的请求
记为未发出并计入未成功数。目标设备各部署一次，通过同一请求集确定满足
延迟和错误率目标的吞吐。

**已补齐模型版本依据**：部署表单填写模型产物
SHA-256（可选勾选 Init Container 按 model-manifest.json 实际校验 PVC 产物，
失败副本不就绪），压测记录保存摘要、推理镜像与设备池；比较两次压测时
若模型摘要/请求条件不同或缺失，页面明确提示。回归测试
`tests/contract/test_model_service.py`（摘要校验门禁、产物变更拒绝）与
`tests/e2e/test_console_benchmark.py`（记录字段）覆盖。

跨卡校验可勾选启动前校验。将 model-manifest.json 放在模型 PVC 根目录，
内容是相对文件路径到 SHA-256 的 JSON 对象。部署表单填写清单文件本身的
SHA-256。Init Container 复用推理镜像的 Python 3.11+ 校验清单及其列出的
文件，失败时副本不会就绪。清单应覆盖引擎实际加载的全部模型文件，且验证
期间 PVC 产物应保持不可变。现有部署可继续使用声明摘要。

## 场景 2：同卡 GRPO

作业页提交模型、设备池、采样与奖励配置。Worker 在排空、
引擎休眠、训练更新、同步候选权重与唤醒之间推进，将设备内存和权重版本
发布到作业详情。

**新权重使用证明**：采样入口版本门禁强制只接受已提交
版本——候选权重未 CAS 提交前，下一轮 ROLLOUT 被 WRONG_VERSION 拒绝；
提交后同一输入只接受新版本、拒绝旧版本（`tests/e2e/test_grpo_proof.py`）。

**切换开销量化**：同卡路径单轮增量（排空+同步+预热）实测低于分离部署
整卡冷重载，给出节省的单轮时间与卡时比例（同测试）。真实引擎
（vLLM/SGLang）的休眠、显存释放与设备直传待 GPU 硬件后对测迭代耗时、
显存峰值与总卡时。

参考 Worker 的 CUDA 同卡运行会在排空后将推理权重迁到 CPU，再释放 PyTorch
缓存。同步阶段先恢复推理设备分配，然后写入并验证候选版本。该路径用于
验证同卡分时释放，仍包含 CPU 权重搬运。与 vLLM/SGLang 的休眠及设备直传
需要分别实测。

## 场景 3：潮汐让渡

运维侧配置在线容量和可抢占队列。执行器先启用在线余量，
再冻结新训练入场、协调检查点和设备回收，设备确认可用后扩容推理。
低谷按保底容量摘流并恢复训练。页面展示决策、执行阶段、TTFT、恢复
时间和训练回滚步数。

**执行链路已接通**：决策器（`go run ./cmd/tidal-decision`）
在 FreezeSilver 时发布训练准入 ConfigMap，`--request-training-checkpoint`
向选中 Silver 作业下发检查点请求（注解或直投 trainer），训练容器在安全步
边界提交检查点后以退出码 75 结束，控制器（`worker/distributed_training.py`）
校验后删除 Volcano 子作业、标记 Paused 并保留 checkpointStep；执行器
`--wait-for-release` 确认 Paused 且 Pod 清零后扩容推理。可加
`--wait-for-inference-ready=15s`，在扩容请求被接受后等待 Deployment 的更新副本达到可用状态。
超时以非零退出码返回，已提交的扩容由 Kubernetes 继续协调。启用两段等待并确认交接后，
JSON 输出包含 `restoration`，记录本次执行从发起检查点请求到训练释放、推理副本可用的耗时，
并对照策略的恢复预算。

实际流量恢复时间由网关观测。低谷缩容经网关
摘流确认（`--allow-drained-scale-down`）后逐批释放并打开训练准入。确认方在验证摘流后，
应在同一个 Deployment 上同时写入 `traininfer.io/drained-decision` 和
`traininfer.io/drained-generation`，分别记录决策 ID 和摘流时的 `metadata.generation`。
写入时须使用读到的 Deployment resourceVersion 做条件更新。两条确认注解的更新会令代次增加 1，
缩容或更新 Deployment 后，需要对新一代重新确认。

使用实时指标进行两次评估时，第二次把近期已确认的决策 ID 传入
`--confirmed-drain-decision`（须同时提供 `--metrics-url` 和
`--allow-drained-scale-down`）。应沿用预览之前的状态，实际执行时再提交更新后的状态。
若最新指标已不满足低谷条件，命令会拒绝缩容。

**验收不变式**（`operator/internal/tidal/acceptance_test.go`）：高峰扩容后
容量覆盖负载、P99 TTFT 保持低于警戒线；低谷净训练卡时（释放副本×窗口）
大于一次抢占的恢复损失（恢复预算+检查点回退步）。真实集群的摘流、
设备回收与训练恢复闭环仍需 GPU+kind 环境实测（HARDWARE_BLOCKERS B1/B2）。

### 潮汐决策器

潮汐决策器可在 operator 目录通过 `go run ./cmd/tidal-decision` 调用。
标准输入接受一个 JSON 对象，字段为 context、state 和可选 policy，
标准输出返回 Decision 和 State。调用方可传回 State 保留冷却窗口及序号。
该入口只计算决策，集群执行器应在接线时记录执行结果并管理在途操作。

控制台的潮汐决策预览需要编译 operator/cmd/tidal-decision，并在启动
console/server.py 时用 --tidal-decision 指向可执行文件。页面用手填样本
计算扩缩容或冻结建议，预览调用不附带任何 Kubernetes 写入参数。

### 潮汐准入门禁

潮汐准入门禁使用训练命名空间内的 traininfer-tidal-admission ConfigMap。
data 的键为设备池，值为 frozen 时，控制器暂停该池没有 Volcano 子作业的
Silver 作业。删除对应键可恢复准入。此门禁对现有 Volcano 作业及 Gold
作业没有影响，执行器仍需负责发布门禁和协调运行中作业。

为潮汐决策命令同时指定 --kube-context、--namespace 和 --freeze-pool，
可在 FreezeSilver 为 true 时发布训练准入 ConfigMap。每个设备池独立使用
服务器端应用的字段管理器。发布失败时命令返回错误，便于调用方重试。
此入口不会因下一次决策平稳就解除门禁，因为解除应等待算力交接确认。

### 检查点请求与暂停

运行中的 Silver 作业可由潮汐执行者设置 traininfer.io/checkpoint-request
注解。JSON 包含 id、attempt（当前 Volcano 作业名称）及 deadline（Unix 秒）。
训练容器可轮询 /traininfer-gate/checkpoint-request，校验截止时间后在安全步
边界提交检查点。控制器会清除过期请求。该通知通过 ConfigMap 卷投递，
传播速度受 kubelet 同步周期影响，不能直接用于承诺 15 秒恢复目标。
当前协议仅下发请求，后续仍需接入持久化确认、回收和恢复。

参考单 rank OfflineTrain Worker 可启用
`--checkpoint-request /traininfer-gate/checkpoint-request --attempt <Volcano作业名称>`，
并显式传入持久共享 `--store-dir`。它在安全步边界检查请求和截止时间，验证本步检查点
可读取后输出 checkpoint_ready 和退出码 75。外部训练镜像需实现同等协作，
多 rank 需要全体确认。集群控制器尚未将退出码 75 转为暂停并自动恢复。

在集群运行参考单 Worker 时，指定 `--checkpoint-termination-log
/dev/termination-log`。训练控制器核对退出码 75、当前批次、请求 ID 与确认
时间后，先删除 Volcano 子作业，再将 TrainInferJob 标记为 Paused，并
保留 checkpointStep。这条路径当前仅处理单 Worker，恢复执行仍需接线。

### 恢复暂停训练

恢复暂停训练时，在设备池门禁解除后，将 TrainInferJob 的
traininfer.io/resume-request 注解设为 status.checkpointRequestID。
控制器创建新执行批次，并向训练容器传递 TRAININFER_JOB_UID、
TRAININFER_ATTEMPT 和 TRAININFER_RESUME_STEP。训练入口应以稳定作业 ID
读取原共享检查点，并将恢复步交给 --resume-step，只执行剩余步数。

为支持检查点的 Silver 作业添加 traininfer.io/tidal-auto-resume=true 标签，
可在低谷缩容确认回收后自动恢复。执行器在解除门禁的同一次更新中记录设备池
释放时间。控制器只恢复检查点确认时间早于或等于该释放时间的暂停作业。
显式 resume-request 仍适用于人工恢复。

DIRECT_TRAINING_START 默认为 false。启用后，对声明支持检查点的单节点作业，
控制器在该批次全部训练容器就绪后，通过 trainer 容器 exec 放行启动，
无需等待挂载 ConfigMap 更新。容器需能写入 /traininfer-direct；失败会回退
到原有投影门禁。集群需允许控制器在训练命名空间读取 pods/exec 子资源。

## 生成模型产物清单

导出完成且目录内容固定后，运行 `python scripts/model_manifest.py <模型导出目录>`。
工具递归写入 model-manifest.json，并在标准输出打印清单 SHA-256。
将同一份导出产物放在部署所挂载的 PVC 根目录，再在部署表单启用文件校验。

## 部署推理网关

从仓库根目录运行
`docker build -f operator/Dockerfile.inference-gateway -t traininfer/inference-gateway:0.1.0 operator`。
参考
deploy/inference-gateway/gateway.example.yaml 部署到模型 Service 所在命名空间。
应用前填写可拉取的镜像和 `--upstream`。存活探针使用 `/healthz`，就绪探针使用
`/readyz`。网关排空时，就绪和负载指标接口返回 503，正在处理的请求可在宽限期内完成。
示例稳态为单副本，滚动更新允许短暂并存。负载窗口保存在各进程内，多副本运行需要聚合指标。
Service 为 ClusterIP，公网接入应经独立的认证和流量入口。

推理流量可以经过 operator/cmd/inference-gateway。用
`go run ./cmd/inference-gateway --upstream http://模型服务地址:8000` 启动，默认监听
127.0.0.1:8090，转发 /v1/chat/completions 并保留 SSE 流。潮汐执行器可用
`--metrics-url http://127.0.0.1:8090/metrics/load-window` 获取每 5 秒产生的
负载窗口。QPS 基于进站请求，拒绝率计入代理错误、HTTP 429/5xx 和未正常结束的 SSE 流。
TTFT 按首个可见正文增量计算，窗口还会记录采样时的在途请求数。

## 在 Kubernetes 验证 verl

deploy/verl/job.example.yaml 把单节点 verl 启动器封装成 Kubernetes Job。
准备包含项目代码和 verl==0.5.0 的 Linux CUDA 镜像，锁定经验证的 PyTorch、
CUDA 和 vLLM 组合，替换示例镜像、节点池和 PVC。模型和 Parquet 数据只读挂载，
检查点保存到独立的可写 PVC。GPU 限额须与 --gpus 一致。
失败后通过新 Job 名称指向原检查点目录并加入 --resume，恢复前确认旧 Pod 已结束。
该 Job 是生产引擎独立验收入口，调度和作业状态由 Kubernetes 管理，当前不参与潮汐抢占。

## 相关文档

- [控制台前端](./CONSOLE-UI.md) — 三个场景对应的页面操作。
- [分布式训练部署](./DISTRIBUTED-TRAINING.md) — 场景 2/3 依赖的训练控制器。
- [GPU 验收指南](./GPU-ACCEPTANCE.md) — B1–B7 实卡验收步骤。
- [生产就绪](./PRODUCTION-READINESS.md) — 软件/硬件/运维三门槛。