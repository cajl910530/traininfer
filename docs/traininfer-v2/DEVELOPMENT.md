# TrainInfer v2.0 开发与审核手册

2026-12-14 · 面向接手开发的 AI、代码审核人和真机值守人员

先读 [详细设计](DESIGN.md)，再读 [任务数据](tasks.json)。本文件定义开发顺序与验收证据。基线为 79d6c62 和当时工作区，存在未提交、未跟踪文件。设计约定优先于历史文档的目标描述，实际接口、生产绑定和设备条件必须重新核实。发现矛盾时在 PR 记录差异与影响，不要自行改动生产。

## 1. 复制给开发 AI 的首轮任务

> 在 trainInfer 仓库中读取 docs/traininfer-v2/DESIGN.md、DEVELOPMENT.md、tasks.json。你本轮只执行 B00，提交可运行的测试、基线清单和复现说明。先检查 git status、未跟踪的 deploy/local 文件及工作区规范。禁止覆盖已有工作、复制密钥、调用真实集群、修改 CronJob 或启停模型。使用临时目录、假时钟、伪 API 与脱敏事件，测试进程不得访问实际服务。若旧脚本导入时读取 ServiceAccount，优先通过隔离加载或注入测试替身解决。不要在生产脚本中放测试后门。先说明现有行为，再展示失败和成功路径。交付本任务的差异、命令、退出码、通过/失败/跳过数、已知风险及下一步，不自动推进下一项。按本手册第 7 节填写审核包。

后续每轮把 B00 替换为已解锁 ID 和该项范围，明确读到的前置 PR 或基线。若开发 AI 在另一台机器，只有这三份文档不能替代实际源码。需要同步受控的项目快照和必要未跟踪源码，排除 kubeconfig、账号、日志、数据集和模型文件。不得直接复制整个未过滤的工作目录。

## 2. 分批交付与边界

|批次|任务|交付物|进入下一阶段的依据|
|---|---|---|---|
|0 基线|B00|路径清单、旧行为测试、风险列表|离线可复现，未触碰真实环境|
|1 数据与协议|B01、B08|策略与事件金样、可信容量判定|Go/Python 契约一致，旧数据可读|
|2 观测与协调|B02、B03、B04、F01|只读投影、状态机、设备证据、页面样例|故障注入通过，影子不写|
|3 交接与收益|B05、B06、B07、F02、B15|真实适配器、单写者切换、独立日报、演练报告|隔离集群通过后再安排首个受控真机窗口|
|4 异构实验|B09、F03|三类对照、推荐和拒绝原因|可从报告定位原始实验；缺硬件部分单列|
|5 调度优化|B10、B11、F04|准入预算、确定性回放、影子观察|先校准误差，再评估是否启用|
|6 训练协同|B12、B13、F05、B14|可恢复训练、GRPO 证据和显存实验|按物理设备条件逐级验证|

批次是推荐顺序，机器依赖见 tasks.json。B08 可在 B00 后优先修复，B13 的 CPU 部分无需等真机。F01 可先按契约开发，联调必须等 B06。B15 是 A 场景发布门槛，不能替代 B/C 独立验收。共享文件 console/server.py、console/store.py、console/openapi.json、operator/internal/tidal/reconciler.go 同一时间只设一个合并负责人。每项以小 PR 提交，跨端契约改变先合金样再改调用方。不得以删除旧入口或放宽断言的方式修绿 CI。

## 3. 开发任务卡

每张卡的目录为优先检查与建议修改范围。新增路径以实际工程组织为准。所有任务同时遵守第 4–7 节。每个勾选项通过审核后再标完成。

### B00 基线与旧行为固化

- 分工为后端，依赖 无。对应详细设计第 1–2 节。
- 检查范围为 tests/e2e/、deploy/local/（只读基线）。
- 用假时钟、伪 K8s、脱敏 JSONL 固化现有目标时间、冷却和六项夜验。记录手动入口及所有可变更受管对象的路径、未跟踪文件指纹与依赖。
- [ ] 07:39:59、07:40、23:00、月末跨日正确；缺任一事件失败；证明测试无外联。

### B01 操作与策略契约

- 分工为后端，依赖 B00。对应详细设计第 3–5 节。
- 检查范围为 contracts/schemas/、console/openapi.json、tests/contract/。
- 定义 HandoffPolicy、意图、状态、事件、错误及分页契约和双语言样例，统一 UTC 与空值。
- [ ] 拒绝未知模式、重复目标、反向窗口、缺权限及过期请求；旧 v1 样例仍通过。

### B02 只读接入和持久审计

- 分工为后端，依赖 B01。对应详细设计第 3、5–6 节。
- 检查范围为 console/store.py、console/tidal_scheduler.py、console/server.py。
- 事件投影和归档去重；旧 JSONL 由受限只读导入器读取，去掉特权临时 Pod。对未接入的池返回明确原因。
- [ ] 同一文件导入两次计数相同；坏行不吞后续；断连返回 503；跨租户不可读；无建 Pod 调用。

### B03 池锁与可恢复状态机

- 分工为后端，依赖 B01。对应详细设计第 3–4 节。
- 检查范围为 operator/internal/tidal/、operator/cmd/tidal-controller/。
- 实现纯状态转移、CAS、Lease、epoch、事件发件箱、幂等收件及超时恢复。默认 observe，不接生产执行器。
- [ ] 两个实例竞争只产生一个有效操作；每个副作用前后崩溃恢复无重复；旧 leader、旧 UID、事件缺号均有测试。

### B04 设备身份与真实遥测

- 分工为后端，依赖 B01。对应详细设计第 3、6 节。
- 检查范围为 operator/、deploy/、console/store.py。
- 适配设备身份、Pod 与进程映射，采集忙碌率、显存、功耗、分配和数据质量。先实现 NVIDIA，其他后端返回能力矩阵。
- [ ] 同一物理 UUID 四切片只计一张；显存降低但分配未退不可交接；采集断档计未知。

### B05 门禁、排空、启动与补偿

- 分工为后端，依赖 B03 B04。对应详细设计第 4 节。
- 检查范围为 operator/internal/tidal/、deploy/local/sdmai-wan22-admission.py、operator/internal/gateway/。
- 实现文本和视频动态门禁、真实探针、释放确认与回滚，接入独立测试池。
- [ ] 外部双路径封锁；有在途请求不退卡；视频坏文件回滚文本；晨间文本失败不重开视频；超时不重复提交。

### B06 统一触发与单写者迁移

- 分工为后端，依赖 B02 B05。对应详细设计第 2–5 节。
- 检查范围为 console/server.py、console/tidal_scheduler.py、console/tidal_orchestrator.py、operator/、deploy/。
- 接入旧手动入口、定时和负载意图，限制通用写接口，增加归属校验、切换开关和回退清单。默认不接管。
- [ ] 旧入口返回操作 ID；模拟活跃 Cron、HPA 或相同设备双池均拒绝接管；未纳管服务行为不变。

### F01 调度中心与操作详情

- 分工为前端，依赖 B01。对应详细设计第 4–5、10 节。
- 检查范围为 console/tidal-scheduler.html、console/tidal.html、console/static/。
- 展示设备、时区、影响、入口状态、时间轴、错误和补偿。先使用契约样例，接 B06 后联调。
- [ ] 重复点击一次提交；刷新接续；202 不显示完成；只读角色无写入口；双活显式报错。

### B07 独立夜验与收益核算

- 分工为后端，依赖 B02 B04。对应详细设计第 5–6 节。
- 检查范围为 deploy/local/sdmai-tidal-verify.py、console/store.py、console/server.py。
- 实现独立心跳、夜验、覆盖率、卡时、探针剔除、成本与归档。新旧证据分级。
- [ ] 拒绝拼接人工事件；08:00:01 判迟到；基线零无百分比；含电价不重复；陈旧区间不冒充空闲。

### F02 首页与每日收益

- 分工为前端，依赖 B07。对应详细设计第 6、10 节。
- 检查范围为 console/index.html、console/monitoring.html、console/pod-resources.html。
- 展示物理卡时间轴、有效产量、成本分解、数据覆盖、基线种类和报告下载。
- [ ] 能从卡时追溯样本；无基线不显示节省金额；展示迟到与恢复并存；窄屏无内容遮挡。

### B08 修正达标吞吐与可比性

- 分工为后端，依赖 B00。对应详细设计第 5、7 节。
- 检查范围为 console/benchmark.py、console/capacity.py、console/server.py、operator/internal/tidal/capacity.go、tests/contract/。
- 拆分总吞吐、成功吞吐和达标吞吐，升级来源标记、历史隔离及 Go/Python 契约。
- [ ] 100/80/60 样例算出 6；缺 SLO 不推荐；真实零保留；相同得分并列；旧记录可查。

### B09 异构画像与容量推荐

- 分工为后端，依赖 B08 B01。对应详细设计第 7 节。
- 检查范围为 console/、contracts/、scripts/。
- 实现不可变实验清单、三类比较、证据过期、排除原因和推荐，按设备插件发现能力。
- [ ] 不同模型拒绝硬件排名；同质量业务可比；缺测无赢家；多副本估算有标签；真实实验另附清单。

### F03 异构实验与推荐页

- 分工为前端，依赖 B09。对应详细设计第 7、10 节。
- 检查范围为 console/benchmark.html、console/evaluation.html。
- 展示实验差异、引擎选择、重复样本、SLO 达标吞吐、成本及排除理由。
- [ ] 同硬件引擎对比与跨模型业务对比均有样例；缺证据禁止一键应用。

### B10 持久队列与截止时间准入

- 分工为后端，依赖 B05 B07。对应详细设计第 8 节。
- 检查范围为 operator/internal/tidal/、deploy/local/、contracts/。
- 实现预算事务、幂等队列、条件剩余时间、桶分位与样本不足回退。先只记录建议。
- [ ] 700 秒准入，701 秒延期；并发争末位只接受一项；控制器重启不丢单；无未来数据。

### B11 历史回放和影子决策

- 分工为后端，依赖 B07 B10。对应详细设计第 8 节。
- 检查范围为 operator/internal/tidal/、console/、tests/。
- 复用纯策略函数，构建确定性事件队列、快照与误差报告，隔离执行权限。
- [ ] 同输入同结果；打乱同时间事件仍稳定；未来样本不改变历史决策；变更客户端调用数为零。

### F04 策略实验和决策解释

- 分工为前端，依赖 B11。对应详细设计第 8、10 节。
- 检查范围为 console/tidal-scheduler.html、console/static/。
- 对比固定、负载、预测策略，展示拒绝原因、预计与实际、数据缺口。
- [ ] 回放与真实成本明确分栏；影子无执行按钮；失败保留输入摘要供复现。

### B12 真实训练暂停与续训

- 分工为后端，依赖 B05 B07。对应详细设计第 9.1 节。
- 检查范围为 worker/checkpoint/、worker/train/、operator/internal/tidal/、deploy/training-scripts/。
- 实现分片提交、恢复验证、设备释放、训练预算准入与损失步统计。
- [ ] 半写检查点拒绝；少一个 rank 不释放；从 k 恢复首批正确；无恢复能力拒绝抢占。

### B13 GRPO 轨迹与版本一致性

- 分工为后端，依赖 B00。对应详细设计第 9.2 节。
- 检查范围为 worker/、deploy/training-scripts/grpo_train.py、tests/e2e/test_grpo_proof.py。
- 正式模式校验标签，记录候选、奖励、优势、版本提交和逐步指标，隔离参考运行。
- [ ] 无标签不奖励；同分组无 NaN；分片失败不开放新采样；下一步版本一致；脱敏读取。

### F05 训练恢复与 GRPO 详情

- 分工为前端，依赖 B12 B13。对应详细设计第 9–10 节。
- 检查范围为 console/cluster.html、console/index.html、console/static/。
- 展示检查点、续训游标、重算量、分组候选和权重版本。
- [ ] 仅授权查看脱敏样本；明确真实与参考模式；混合版本显式报错。

### B14 显存与训推对照实验

- 分工为后端，依赖 B04 B13。对应详细设计第 9.3 节。
- 检查范围为 worker/、scripts/、docs/。
- 编写隔离实验驱动，采集冷启、缓存、休眠、同卡及分卡的真实时间线，设置停止条件。
- [ ] 无硬件明确 blocked；单卡不模拟双卡；实测报告包含 100 次漂移、失败样本、质量与卡秒。

### B15 上线演练与回退证据

- 分工为后端，依赖 B06 F01 B07 F02。对应详细设计第 3–6 节。
- 检查范围为 tests/e2e/、deploy/、docs/。
- 在一次性集群演练故障及反向交接，准备只读预检、切换与回退运行手册。正式环境另行安排。
- [ ] 验证旧新不重叠、失主恢复、审计连续；真机需独立运行记录及连续七夜清单。

## 4. 关键实现指引

### 4.1 建议文件组织和函数边界

下列是新增建议。先搜索同义实现，再确定命名。禁止另起第二套同职责服务。

|位置|接口职责|测试替身|
|---|---|---|
|operator/internal/tidal/handoff_fsm.go|Next(snapshot, observation, now) 返回新状态、最多一项动作和下次观察时间。纯函数不访问网络|固定时钟、表驱动阶段用例|
|operator/internal/tidal/handoff_store.go|Accept、Claim、CompareAndSwap、FlushEvent，显式区分冲突、超时与不存在|可注入冲突的内存存储及真实测试 API Server|
|operator/internal/tidal/workload_adapter.go|Inspect、Gate、DrainStatus、RequestRelease、Start、Probe、LookupAction|录制调用顺序、动作结果未知、设备残留|
|operator/internal/tidal/admission.go|在同一状态快照上计算预算，CAS 预留后才可派发|并发请求和失效预留|
|console/tidal_scheduler.py|只调用状态和意图 API，将旧字段转换为统一返回对象|伪 sidecar，遇直写 scale 或创建 Pod 立即报错|
|console/store.py 与独立投影模块|迁移、去重、补缺和只读查询|临时 SQLite，重放乱序和损坏输入|
|console/capacity.py 与 Go capacity.go|解析证据级别，比较前拒绝无资格记录|共享 JSON 金样|
|worker/checkpoint/、worker/sync/|提交清单、读取最近有效版本、分片确认|模拟缺 rank、晚到旧消息及半写文件|

控制循环建议顺序如下。一个循环不得长时间阻塞等待模型加载。调度状态持久化与业务检查点是两种对象。

```text
reconcile(pool):
    verify ownership and leadership
    read pool, current operation and policy revision
    flush pending event if present
    observe source, target, gates, device and active requests
    if observation incomplete: record reason and requeue
    choose an unexpired intent if no operation is active
    plan = Next(snapshot, observation, clock.now())
    persist plan and action key using compare-and-swap
    if plan has action and mode == active:
        recheck epoch, uid, resourceVersion and safety conditions
        look up any previous result before executing an uncertain action
        execute at most one action with bounded timeout
    requeue for observation
```

observe 与 shadow 实例不调用上述持久化执行路径，在隔离的只读模拟器输出诊断。正式协调器遇到依赖不可用时保留已知状态，持续重查并触发独立告警。任务记录必须有终态或可见的阻塞原因。

### 4.2 测试数据与离线命令

建议在 tests/fixtures/traininfer_v2/ 按契约、跨夜事件、设备、实验、训练分组。每个 fixture 记录 synthetic 或 redacted、时间单位、来源和预期。B00 先封锁外联并重定向文件路径。现有测试命令如下，无需 GPU 的测试仍需对应语言依赖。先核查测试配置与环境隔离，在独立开发环境执行，禁止使用生产 kubeconfig。

```powershell
git status --short
git rev-parse HEAD
git diff --stat
git ls-files --others --exclude-standard
python -m pytest tests/contract/test_capacity_go_contract.py tests/e2e/test_capacity.py tests/e2e/test_console_benchmark.py -q
python -m pytest tests/e2e/test_console_auth.py tests/e2e/test_console_frontend.py tests/e2e/test_grpo_proof.py -q
Push-Location operator
try {
    go test ./internal/tidal/... -count=1
    go test ./...
} finally {
    Pop-Location
}
git diff --check
```

在 CI 支持的平台补跑 go test -race ./internal/tidal/...、go build ./...、python -m pytest tests/ -v --tb=short，并记录每条退出码。新增测试文件应进入默认收集路径，不能只执行上述旧文件。Kind 使用现有 tests/e2e/test_kind_wiring.py 和 CI 中的一次性集群，独立 kubeconfig、独立 namespace，禁止把故障注入指向 sdmai。测试跳过应逐项说明。交接真实生成、设备回收和性能实验只在明确安排的真机窗口运行。

### 4.3 必须注入的故障

|用例|输入或注入|预期与证据|
|---|---|---|
|T01|同键重放、同键异参、不同键同池竞争|原 ID、409、单活动位；目标启动动作最多一次|
|T02|源缩容成功后客户端超时，控制器更换 leader|新任从 Pod 和设备事实恢复，旧 epoch 被拒绝|
|T03|动作执行后事件落盘前崩溃|未确认动作先查询，无重复视频；同 seq 只有一个哈希|
|T04|源 Pod 已删，显存或分配仍占用|保持 RELEASE 阻塞，目标启动次数为零|
|T05|视频还在跑，晨间排空超时|不杀任务，显示预计迟到、剩余数和告警|
|T06|文本 Ready 但正文为空，视频 history 为旧文件|均不通过，展示探针错误；夜间回滚后确认外部文本请求|
|T07|暂停旧 Cron，或新控制器无心跳|独立告警；计划内接管不误报；无触发不能算合格|
|T08|跨月、跨年、23:02:01、08:00:01 和手动混入|归属正确，两次越界均记录迟到，人工记录不能补齐自动链|
|T09|采样断档、设备切片重复、无电价|unknown、物理卡去重、费用为空，不能输出节省金额|
|T10|不同模型、无 goodput、旧镜像、相同分数|按模式拒绝、标缺证、标过期、显示并列|
|T11|两个任务争最后预算，动作提交后网络中断|只预留一次；未知投递查账后处理，无静默丢单|
|T12|回放加入未来样本，影子客户端尝试写集群|早期决策不变；权限及程序双重禁止写入|
|T13|训练断在分片提交前、发布版本缺 rank|只恢复已提交版本，未完成发布期间采样为零|
|T14|浏览器刷新、重复点击、接口 403/503、跨租户访问|恢复原操作、无重复写、错误可见、无越权数据|
|T15|审计中间缺一条、重复一条、末行截断|补读、幂等、隔离并标不完整，不能误判通过|
|T16|旧 Cron 正在执行或两个池映射同一物理卡|新控制器拒绝接管并提供冲突对象标识|

## 5. 上线与回退运行手册

### 5.1 上线前

1. 固化工作树差异和已审核镜像摘要。备份实际资源清单、RBAC、门禁、路由、旧 Cron 暂停值、控制器策略、审计游标和数据库。备份不进入 Git。记录当前工作负载、GPU 身份、在途任务和外部探针。若实际状态与设计不符，先保持只读。
2. 一次性测试池验证 T01–T16 中适用项，验证回退。生产先只读观察，确认控制台显示与集群一致。独立验证告警路径和时钟偏差。备份恢复试验必须可复现。
3. 在约定维护窗口禁用受管对象的新手动提交，暂停旧调度源，确认先前 Job 已结束、没有活动交接、工作负载仍提供服务。不得删除正在运行的 Job。隔离 HPA 和原控制器对这些对象的写权限，核对旧执行身份确实不可写。
4. 新控制器先接管归属再观察，核对池、UID 和实际目标。切至 active 后首次只核对当前服务，禁止补触发错过的交接。完成外部探测后再开放手动入口。记录变更主体、策略版本和切换时间。首个夜间由独立验证器取证。
5. 逐夜报告，不因重试抹去失败。连续七夜是建议观察期，报告应保留全部夜晚。未达到准入条件时不扩大范围。硬件数据不可用时交付软件证据并列出阻塞。

### 5.2 回退

出现双写、设备归属不明、业务丢失、持续探针失败或不可恢复状态时，冻结新意图，停止新控制器发出变更，记录活动动作。核对在途调用结果、源和目标，保护在跑任务。先恢复单一健康业务与路由，再撤销新控制器写权限并验证。还原原写入者权限和原调度状态，确认当前时间不会造成反向误切后恢复原入口。原定时器若此前暂停，不得假定应启用。对照回退前后操作、设备、实际请求与队列。保留 v2 事件和新增列，不做在线删表回滚。若无法确认单一健康业务，保持冻结并请求值守人员处置。

## 6. 证据级别与审核标准

|等级|最低证据|允许的结论|
|---|---|---|
|E0|设计、接口、代码阅读|已设计或已编码|
|E1|确定性单测、契约、无外联的模拟故障|离线逻辑通过|
|E2|独立 Kubernetes 集群，真实 API 冲突、选主与回退|集群控制链演练通过|
|E3|真机 UUID、环境摘要、实际请求、产物、控制器和资源时间线|该环境该场景实测通过|
|E4|多夜、多次对照、明确负载与基线、全部异常和误差|在指定范围内支持收益或性能结论|

审核结论分为阻塞合并、要求修改、可合并但禁止启用、可在指定范围启用。每个发现给文件和行、复现步骤、实际影响、最小修复及回归测试。生产写权限泄漏、双活、静默丢单、混用版本、虚报达标或以模拟冒充实测均阻塞相关功能。缺真机可合并已隔离的离线模块，默认开关保持关闭。出现存量失败先给基线与变更后对照，不能把全部失败都归为历史问题。

## 7. 每次交给审核 AI 的材料

```text
任务 ID / 涉及场景 / 需要的证据等级
基线提交 / 变更提交或当前工作树 / 本轮新增文件
变更目的与非目标
接口、状态、权限、存储迁移及兼容性差异
测试命令、退出码、通过/失败/跳过、失败复现与日志位置
故障用例编号与证据路径
页面截图和实际 API 返回（已脱敏）
真机型号与环境摘要、原始请求记录位置、对照条件
残余风险、开关默认值、回退步骤及已演练范围
未完成事项、需要的外部条件
```

审核提示词可直接复制。

> 按 docs/traininfer-v2/DEVELOPMENT.md 审核任务 ID 对应的实际 diff，包含新增未跟踪文件。先查数据丢失、错误成功、旧入口绕过、并发与回滚，再查契约、验收覆盖和页面。独立复跑可安全运行的离线测试，不操作生产。按严重度输出有文件行号的发现、缺失证据与合并结论。区分可合并与可上线。不要根据开发者自述打分。

## 8. 需业务输入的条件

离线阶段使用合成数据，下面条件不阻塞 B00。真机接管需确认授权窗口、物理设备与逻辑切片映射、客户端真实访问路径及可用审计目录。成本结论需真实计价、质量与 SLO 阈值。动态提前切换需明确白天能否停服、备用路由和超窗处置。训练恢复需已验证的持久存储与可接受重算量。异构对比需同权重清单或业务质量评测集。所有凭证通过现有安全配置注入，不写入文档、任务卡、日志或 PR。
