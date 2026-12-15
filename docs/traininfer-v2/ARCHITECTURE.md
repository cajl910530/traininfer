# ARCHITECTURE — 现行架构与收敛边界

> 状态：描述的是**仓库当前真实实现**，不是目标蓝图的完成声明。调度决策入口已统一（新入口与旧策略/影子/回放适配）；`tidal_orchestrator` 写端点已统一经授权执行器门禁；`HandoffDriver` 完成自动回写授权动作；M3 主动实验规划与画像回写逻辑已实现并本地测试；真实集群执行与硬件验证仍未完成。

## 1. 运行时拓扑

```mermaid
flowchart TB
    UI[统一控制台<br/>nav.js + route_map.py]
    API[console/server.py<br/>HTTP API + 页面路由]
    DC[decision_center.evaluate<br/>单一纯决策实现]
    RP[run_time_predictor<br/>任务耗时 P95]
    DA[deadline_admission / handoff_timing<br/>截止窗口 / 交接阶段 P99]
    RS[runtime_snapshot<br/>queue/handoff/device/GPU 实测源]
    PR[policy_registry<br/>draft / active / retired]
    AE[authorized_executor<br/>显式授权 + 门禁 + 单写锁 + 审计 + 恢复<br/>decision 动作 / 受门禁的显式动作]
    BP[benchmark_planner<br/>M3 证据评估 / 实验计划 / 校验 / 画像回写]
    TO[tidal_orchestrator<br/>K8s 执行原语（仅经 AE 调用）]
    QDB[(queue.db)]
    HDB[(handoff_executor.db<br/>操作/事件/池状态)]
    SDB[(device_sampler.db / profiling.db)]
    CDB[(decision_center.db<br/>决策审计)]
    PDB[(policy_registry.db)]
    EDB[(authorized_executor.db<br/>执行审计/租约)]
    HO[handoff_executor<br/>状态机]
    HD[handoff_driver<br/>QUIESCE/DRAIN/RELEASE/START/VERIFY/OPEN<br/>唯一改副本数执行器]
    LEG[PolicyEvaluator / ShadowScheduler / HistoricalReplay<br/>适配层：统一调用 evaluate]
    K8S[Kubernetes / GPU Agent]

    UI --> API
    API --> RS
    RS --> QDB
    RS --> HDB
    RS --> SDB
    API --> DC
    API --> PR
    API --> AE
    PR --> PDB
    AE --> PR
    AE --> EDB
    AE --> HO
    AE --> TO
    AE --> CDB
    API --> BP
    BP --> SDB
    BP --> BPDB[(benchmark_planner.db<br/>计划/实验状态/画像回写)]
    DC --> RP
    DC --> DA
    DC --> QDB
    DC --> HDB
    API --> CDB
    API --> LEG
    LEG --> DC
    HO --> HD
    HD --> K8S
    TO --> K8S
    HD -. 完成回写 .-> AE
```

### 关键事实

- **决策只有一份实现**：`decision_center.evaluate` 是唯一策略计算函数；它无网络/SQLite/K8s 副作用，输入是调用方组装的 `snapshot / workloads / objectives / history / now / mode / policy`。
- **旧策略类型已迁入统一评估器**：`fixed_window` / `load_watermark` / `history_prediction` / `deadline_driven` / `cost_aware` 以 `policy["strategy"]` 在 `decision_center` 内执行；`policy_evaluator.PolicyEvaluator` 只剩配置存取与结果适配（有状态防抖 `SwitchDebouncer` 保留在适配层，其 verdict 作为证据传入纯评估器）。
- **旧入口调用链**：
  - `ShadowScheduler.observe → PolicyEvaluator.evaluate_policy → decision_center.evaluate(mode=shadow)`，统一决策同时写入 `decision_center.db`；
  - `HistoricalReplay.evaluate_event → decision_center.evaluate(mode=replay)`，事件必须自带快照否则拒绝；
  - `POST /api/v2/scheduling/decision` 支持 `production / shadow / replay / simulation`。
- **运行时快照来自实测源**：`runtime_snapshot.build_runtime_snapshot` 读取 `queue.db`（等待/运行中作业）、`handoff_executor.db`（池状态与活动交接）、`device_sampler.db`（新鲜采样，默认 300s）、`profiling.db`（新鲜 `gpu_usage`）；无法测量的字段为 `None` 并列入 `missing_fields`。若仍缺当前业务，`evaluate` 会回退到时间窗推断并在 `reasons` 明示“执行前必须接入运行时快照”。
- **Active 策略与执行门禁**：`policy_registry` 保存版本化策略（`draft → active` 必须显式 `confirm=true` + `activatedBy`，旧版本退休；无自动激活路径）。`POST /scheduling/decision` 在 `mode=production` 时要求匹配 Active 策略（无 Active 或版本不符返回 409）。
- **授权执行器**：`authorized_executor` 是所有生产动作的唯一入口守卫：
  1. 显式授权（`confirm=true` + `authorizedBy`，否则 `rejected`）；
  2. Active 策略通过 `decision_center.validate_for_execution`（否则 `rejected`）；
  3. `TRAININFER_AUTHORIZED_EXECUTION=1` 才继续（否则 `authorized_pending_runtime`，不创建任何执行对象）；
  4. 同池 SQLite 租约锁唯一写入（冲突 `blocked / CONCURRENT_EXECUTOR`）；
  5. 当前唯一处理器为“创建 `handoff_executor` 交接意图”；真正的 K8s 变更仍由既有 `handoff_driver` 在 `TRAININFER_HANDOFF_EXECUTION=1` 时驱动；
  6. 全过程审计到 `authorized_executor.db`，并按阶段回写 `decision_records.execution`（拒绝/阻塞/仅授权未运行不改写 `pending_authorization`）；
  7. 重启时 `recover` 只把租约失效的 queued/running 动作标记 `interrupted` 并释放锁，不自动重放。
- **旧 tidal 写端点已统一到门禁**：`/api/tidal/orchestrate`、`/api/tidal/inference/deploy|stop`、`/api/tidal/training/start`、`/api/tidal/evaluate` 不再直接调用 `tidal_orchestrator`，而是经 `AuthorizedExecutor.submit_action(...)` 走同一套顺序（显式 `confirm` + `authorizedBy` → Active 策略 → `TRAININFER_AUTHORIZED_EXECUTION=1` → 同池单写租约 → 审计 → runner）；未确认返回 403 并审计 `rejected`，运行时开关关闭只记 `authorized_pending_runtime` 不执行。`tidal.html` / `evaluation.html` 已改为显式输入授权人并二次确认，授权人写入审计。`run_full_cycle` 异步线程完成后调用 `complete` 回写终态。
- **驱动完成自动回写**：`server._run_handoff_async` 在 `HandoffDriver.run` 返回（或崩溃）后调用 `AuthorizedExecutor.complete_by_operation(operation_id, ...)`，按 driver 结果映射 `succeeded` / `failed`（blocked/rolled_back/failed/not_found）/ `interrupted`（not_runnable 或未知），自动释放租约并回写决策执行块；无需人工调用 `executions/{id}/complete`。
- **M3 主动实验规划与画像回写**：`benchmark_planner.BenchmarkPlanner` 读取 `profiling.db` 的 `perf_runs`（经 `perf_profile` 评估），需求缺证据时生成明确的补跑实验（`perf_run.py` 命令、所需指标、关闭的缺口，不预测性能数字）；候选目标只来自需求 `targets` 或已有实测 pair，绝不猜测硬件；`reconcile` 只接受 `source='measured'` 且评估通过的运行，更新计划/实验状态，并把刷新后的 `perf_profile.recommend` 快照与覆盖运行号写入 `benchmark_planner.db`（`profiling.db` 仍是实测事实唯一来源）。
- **认证**：控制台当前仍以 `--auth-mode none` 运行，生产启用前必须切换。

## 2. 前端与路由层

```mermaid
flowchart LR
    RM[route_map.py<br/>GROUPS / PAGE_BY_PATH / LEGACY_TO_PAGE]
    ND[/static/nav-data.js<br/>window.TRAININFER_IA/]
    NJ[static/nav.js<br/>侧栏 / 面包屑 / 标签栏 / Ctrl+K]
    SRV[server.serve_page_route]
    OLDHTML[既有 HTML 页面主体]
    NEWHTML[新页面<br/>cockpit / simulation / workload-detail /<br/>video-jobs / memory-experiments / grpo-experiments]

    RM --> ND
    RM --> SRV
    ND --> NJ
    SRV --> OLDHTML
    SRV --> NEWHTML
    OLDHTML --> NJ
    NEWHTML --> NJ
```

- `route_map.py` 是 IA、标签页与旧路由映射的唯一事实来源；`server.py` 在页面响应前注入 `/static/nav-data.js` 与 `/static/nav.js`。
- 规范路径命中 `PAGE_BY_PATH` 时按 `?tab=` 选择主体 HTML；旧路径命中 `LEGACY_TO_PAGE` 时 302 到规范路径并保留查询参数，补默认 `tab`。
- 详情页 `/workloads/*/detail` 由 `workload-detail.html` 统一承载训练/推理对象；`nav.js` 将详情页高亮归属到父列表页且不重复渲染通用标签栏。
- 共享样式：`nav.css`（布局/导航/标签栏）、`cockpit.css`（驾驶舱、决策卡、详情标签、告警样式）。

## 3. 决策调用链

```mermaid
sequenceDiagram
    participant U as 驾驶舱/仿真页/旧入口/API 调用方
    participant S as server.py
    participant RS as runtime_snapshot
    participant D as decision_center.evaluate
    participant M as 既有预测/准入/交接测量模块
    participant DB as queue/handoff/device/profiling 库
    participant A as authorized_executor
    participant P as policy_registry
    participant H as handoff_executor → handoff_driver

    U->>S: POST /api/v2/scheduling/decision
    S->>RS: 未提供 snapshot 时读取实测运行时状态
    RS->>DB: queue / pool_states / device_samples / gpu_usage（仅新鲜）
    RS-->>S: snapshot（缺字段列入 missing_fields）
    S->>D: snapshot, workloads, objectives, history, now, mode, policy
    D->>M: P95 耗时 / P99 阶段 / 窗口与准入
    M-->>D: 预测值或缺失(null)
    D-->>S: 决策契约（含依据/被拒方案/证据引用/校验）
    S->>DB: 写入 decision_center.db
    S-->>U: JSON（production 仅 pending_authorization）

    U->>S: POST /api/v2/scheduling/execute {decisionId, confirm, authorizedBy}
    S->>A: submit(stored decision)
    A->>P: 查询 Active 策略版本
    A->>D: validate_for_execution(...)
    A->>A: 环境开关 + 同池租约锁
    A->>H: 仅授权且运行时开启时创建交接意图
    A-->>U: 审计状态（rejected / authorized_pending_runtime / queued / running / ...）
```

### 模式语义

| mode | execution.status（决策生成时） | 允许执行 | 作用 |
|---|---|---|---|
| `shadow` | `shadow_recorded` | 否 | 只记录，不写 K8s |
| `replay` | `simulated_replay` | 否 | 用历史输入回放同一策略 |
| `simulation` | `simulated` | 否 | 用户目标方案模拟 |
| `production` | `pending_authorization` | 仅经 `validate_for_execution` + Active 策略 + 授权执行器 | 等待授权执行 |

### 新增/变更 API（本轮）

| 方法 | 路径 | 作用 |
|---|---|---|
| GET | `/api/v2/scheduling/snapshot?poolId=&maxAge=` | 实测运行时快照（缺失字段显式返回） |
| GET | `/api/v2/scheduling/decisions?decisionId=` | 查询单条/最近决策记录 |
| POST | `/api/v2/scheduling/decision` | 无快照时用 runtime_snapshot；production 要求 Active 策略 |
| POST | `/api/v2/scheduling/execute` | 授权执行已存储的 production 决策（需 `confirm`/`authorizedBy`） |
| GET | `/api/v2/scheduling/executions?poolId=&limit=` | 执行尝试审计列表 |
| GET | `/api/v2/scheduling/executor/status` | 执行器开关、租约与计数 |
| POST | `/api/v2/scheduling/executor/recover` | 手动触发租约失效恢复 |
| POST | `/api/v2/scheduling/executions/{id}/complete` | 外部执行完成后回写终态并释放锁 |
| GET/POST | `/api/v2/policies/registry*` | 策略版本查询 / 注册（draft）/ 激活（显式 confirm） |
| POST | `/api/v2/replay/evaluate` | 用事件快照以 replay 模式调用统一评估器 |
| GET | `/api/v2/replay/decisions?sessionId=` | 回放决策列表 |
| POST/GET | `/api/v2/tidal/orchestrate` 等旧写端点 | 不再直连 K8s：统一经授权执行器门禁（显式授权 + Active 策略 + 运行时开关 + 单写锁 + 审计） |
| POST | `/api/v2/perf/plans` | 按业务需求评估实测证据并生成补跑实验计划（不预测性能） |
| GET | `/api/v2/perf/plans?limit=` / `/api/v2/perf/plans/{id}` | 计划列表与详情（含画像回写摘要） |
| POST | `/api/v2/perf/plans/{id}/reconcile` | 用新到的实测运行校验实验并回写画像推荐快照 |

## 4. 目标五引擎与现状差距

| 目标引擎 | 现状承载 | 状态 |
|---|---|---|
| Workload Engine | 现有推理/训练/视频作业 API 与页面 | 已有能力分散，未形成统一对象生命周期接口 |
| Scheduling Engine | `decision_center` + `runtime_snapshot` + `policy_registry` + 旧适配层 | 决策入口与 `tidal_orchestrator` 写端点均已统一 Implemented/Tested；真实集群执行未验证 |
| Experiment Engine | 既有压测/画像/显存/GRPO 实验模块与页面 + `benchmark_planner` | 主动实验规划/校验/画像回写 Implemented/Tested（本地，无真实 GPU 补跑）；完整闭环待真实测量 |
| Runtime Engine | `handoff_executor` → `handoff_driver`；`tidal_orchestrator` 经授权执行器调用 | 授权执行器守卫到交接意图与旧写端点；driver 完成自动回写；真实集群执行未验证 |
| Observability Engine | 成本收益、SLA、监控、审计接口与页面、决策/执行审计库 | 决策与执行审计已持久化；预测/实际误差闭环未完成 |

## 5. 部署与生命周期（M0）

控制面不能再是开发会话的后台子进程（历史上已因会话进程树回收导致控制台被杀）。仓库提供三种独立生命周期方式：

1. **Windows 计划任务（本机已验证）**：`scripts/service/traininfer-console.ps1 -Action install|start|stop|status|health|logs|uninstall`，已把 `TrainInferConsole` 安装并启动为计划任务进程，日志写 `logs/console-service.log`。服务启动时调用 `authorized_executor.recover()`，日志输出到 stderr（避免污染标准输出首行地址）。
2. **Linux systemd（模板已实现，未在本机验证）**：`deploy/systemd/traininfer-console.service` + `scripts/service/traininfer-console.sh install|...`。
3. **Kubernetes Deployment（清单已实现，未部署验证）**：`deploy/kubernetes/console-deployment.yaml`（含 `/healthz` 探针与 PVC 挂载）。

注意：控制台当前仍以 `--auth-mode none` 运行（启动日志有警告）；生产部署前必须启用认证，并确保调度执行器仅在授权后运行。
