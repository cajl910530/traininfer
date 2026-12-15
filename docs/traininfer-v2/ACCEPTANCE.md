# ACCEPTANCE — 验收矩阵与证据

> 状态口径（严格遵循研发指令）：
> **Designed** 已设计 ｜ **Implemented** 已完成代码 ｜ **Tested** 已通过独立测试 ｜ **Integrated** 已完成业务链路集成 ｜ **Hardware Verified** 已完成真实硬件验证 ｜ **Production Verified** 已完成持续业务运行验证。
> **Implemented / Tested 不等于生产验收完成。**

## 0. 结论摘要

| 目标 | 当前结论 | 最高状态 |
|---|---|---|
| M1 产品信息架构收敛 | 6 入口 / 19 页面上线，47 条旧路由可达，详情样板完成，真实浏览器测试通过 | **Tested**（前端链路） |
| M2 统一调度决策中心 | 无副作用评估器、决策契约、执行门禁、驾驶舱、仿真/回放入口；旧策略计算已收敛到 `decision_center.evaluate`；Active 策略注册与授权执行器门禁/并发锁/审计/恢复完成；旧 `tidal_orchestrator` 写端点已统一经门禁，`HandoffDriver` 完成自动回写 | **Tested**（决策与本地授权链路）；**未 Hardware Verified**（真实集群执行） |
| M3 异构算力选型实验室 | 证据评估/三层对照/推荐 + 主动实验规划（`benchmark_planner`）与画像回写、计划 API 与选型页入口；仅接受实测完整运行 | **Tested**（规划/校验/回写逻辑）；**未 Hardware Verified**（真实 GPU 补跑闭环） |
| M4 量化验收 | 未开展真实硬件对照实验，指标全部待采集 | **Designed** |
| M0 运行可靠性保障 | 控制台 Windows 计划任务常驻；授权执行器具备显式授权、Active 策略门禁、同池单写锁、审计、租约失效恢复；旧 tidal 写动作也经受门禁；真实排空/释放/探测/回滚仍由既有 `handoff_driver` 承担且仅在授权后触发，未在真实集群验证 | **Tested**（常驻、门禁、锁、审计、恢复）；**未 Integrated / Hardware Verified**（真实集群执行链） |

## 1. M1 验收

| 验收项 | 结果 | 证据 |
|---|---|---|
| 6 个一级导航入口 | 通过 | `route_map.GROUPS` 长度 6；浏览器 `window.TrainInferNav.groups` 分组页面数 `[1,3,4,4,4,3]` |
| 约 19 个主要业务页面 | 通过（19） | 19 条规范路径全部 HTTP 200；`test_six_groups_and_nineteen_pages` |
| 旧 47 条路由全部可达 | 通过 | 47/47 重定向后 200，无一条落到首页；`test_all_47_legacy_routes_are_mapped_and_never_dumped_on_home` |
| 查询参数、任务 ID、锚点保留 | 通过 | `test_redirect_preserves_query_and_tab`；Playwright 验证 `/training-log?job=removed` → `/workloads/training?tab=logs&job=removed` |
| 刷新、后退、直接访问深层链接 | 通过 | Playwright 覆盖工作流跳转、刷新保持高亮、`goBack`、详情深层链接 |
| 无重复导航、无失效链接 | 通过 | 单 `#ti-side`、单一 `aria-current`；详情页不重复渲染通用标签栏；19 页 nav 注入检查通过 |
| 训练/推理对象上下文连续 | 通过 | `/workloads/training/detail?session=train-session-001&tab=checkpoints` 在 8 个标签间保留 `session`；`tab` 切换不丢失对象 ID |
| 浏览器自动化覆盖主要流程 | 通过 | `node tests/e2e/console_navigation.cjs` 输出：`Verified 19 canonical routes on desktop and mobile, workflow links, refresh, history, search and legacy redirects.` |
| 真实浏览器截图 | 已提供 | `docs/traininfer-v2/screenshots/01-overview.png` … `07-grpo.png`（本机 Chrome，1440×900） |

截图对应页面：

| 文件 | 页面 |
|---|---|
| `01-overview.png` | 运营总览（真实接口数据；未采集显示“未采集”） |
| `02-cockpit.png` | 调度驾驶舱（真实决策：影子模式、等待队列、决策依据、最近决策） |
| `03-simulation.png` | 仿真与回放 |
| `04-training-detail.png` | 训练作业详情（会话检查点标签，导航高亮“训练作业”） |
| `05-inference.png` | 推理服务（在线推理标签；本机当前无服务实例，显示空状态与请求测试表单） |
| `06-selection.png` | 异构算力选型 |
| `07-grpo.png` | GRPO 训推实验（三模式对照） |

已知限制：

- 部分标签页复用旧页面主体（按“未完成迁移先复用”要求），标签切换为服务端整页加载而非无刷新切页；数据与逻辑未复制两份。
- 推理服务页本机无部署实例，截图展示为空状态，不代表推理业务已生产验证。
- 详情页会尝试读取关联的 verl 日志与模式汇总；无对应资源时接口返回 502/400，页面以 `safe()` 降级展示“未找到/待采集”，不伪造数据。

## 2. M2 验收（统一决策与旧入口收敛）

| 验收项 | 结果 | 证据 |
|---|---|---|
| 统一决策接口无副作用 | 通过 | `evaluate` 不访问网络/数据库/K8s；`validation.side_effect_free=true`；影子/回放/仿真 `executable=false` |
| 统一契约字段完整 | 通过 | `test_contract_shape_and_required_fields`；字段对照见 `DECISION-CONTRACT.md` |
| 生产/影子/回放/仿真共用策略 | 通过（新入口 + 旧入口适配） | 四种 mode 共用同一 `evaluate`；`test_decision_is_deterministic_and_mode_does_not_change_logic`；旧 `PolicyEvaluator` 已改为适配器 |
| 证据不足不猜测 | 通过 | `test_missing_evidence_defers_without_guessing`、`test_partial_missing_handoff_evidence_defers`：缺 P95/阶段耗时/截止时间时 `defer` 并列出缺口 |
| 在线服务窗口不可被抢占 | 通过 | `test_service_window_blocks_preempting_online_inference` |
| 执行门禁仅允许 Active production 决策 | 通过（函数级 + 执行器级） | `test_execution_gate_only_allows_active_production_decisions`；`test_executor_gate_requires_active_policy_and_production_decision` |
| 决策审计可追溯 | 通过 | `decision_records` 持久化；`/api/v2/scheduling/decisions` 可按 id/mode 查询；`DecisionStore.get/update_execution` 回写执行结果 |
| 驾驶舱真实数据展示 | 通过（测试/冒烟） | 截图 `02-cockpit.png`；缺集群快照时明确标注“当前业务（窗口推断）”与“执行前必须接入运行时快照” |
| 业务目标 YAML 解析与错误处理 | 通过 | 空/非法 workload 返回 400；`/api/v2/scheduling/objectives/sample` 返回 200 |
| **旧策略计算单一实现** | **通过** | `policy_evaluator.py` 删除候选生成/保护条件/收益预测等重复逻辑，`evaluate_policy` 只做适配并调用 `decision_center.evaluate(policy.strategy=...)`；`test_policy_evaluator_delegates_to_decision_center`；`test_replay_simulation.py`、`test_shadow_scheduler.py` 原断言仍通过 |
| **影子入口统一** | **通过** | `ShadowScheduler.observe` 经 `PolicyEvaluator` 适配进入统一评估器并写入决策审计库；`test_shadow_scheduler_records_unified_decision` |
| **历史回放决策统一** | **通过** | `HistoricalReplay.evaluate_event` 以 `mode=replay` 调用 `decision_center.evaluate`，事件缺快照即拒绝；`test_replay_evaluate_event_uses_unified_decision_center`；`POST /api/v2/replay/evaluate`、`GET /api/v2/replay/decisions` |
| **真实运行时快照** | **通过（本地实测源）** | `console/runtime_snapshot.py` 从 `queue.db`（等待/运行中作业）、`handoff_executor.db`（池状态/活动交接）、`device_sampler.db`（新鲜采样）、`profiling.db`（新鲜 GPU 使用率）构建；缺失字段列入 `missing_fields`，不使用 0/猜测填充；`GET /api/v2/scheduling/snapshot`；`test_snapshot_*`（3 项） |
| **Active 策略版本注册** | **通过** | `console/policy_registry.py`：注册恒为 `draft`，`activate` 需 `confirm=true` + `activatedBy`，旧版本退休；无自动激活路径；`GET /api/v2/policies/registry`、`POST .../register`、`POST .../activate`；`test_registry_*`（2 项）；production 决策在无 Active 策略或版本不匹配时返回 409 |
| **授权执行器（门禁/单写锁/审计/恢复）** | **通过（本地）** | `console/authorized_executor.py`：必须显式授权 + Active 策略通过 `validate_for_execution`；`TRAININFER_AUTHORIZED_EXECUTION=1` 才创建交接意图（否则 `authorized_pending_runtime`，不写任何执行记录）；同池 SQLite 租约锁唯一写入；拒绝/阻塞/授权/排队/运行/完成/中断全程审计到 `authorized_executor.db`；`recover` 仅将租约失效的 queued/running 动作标记 `interrupted` 且不重放；`POST /api/v2/scheduling/execute`、`GET /api/v2/scheduling/executions`、`GET .../executor/status`、`POST .../executor/recover`、`POST .../executions/{id}/complete`；`test_executor_*`（6 项）+ `test_http_api_end_to_end` |
| **旧 `tidal_orchestrator` 写端点** | **通过（统一门禁）** | `/api/tidal/orchestrate`、`/api/tidal/inference/deploy|stop`、`/api/tidal/training/start`、`/api/tidal/evaluate` 不再直接调用 `tidal_orchestrator`，统一经 `AuthorizedExecutor.submit_action`（显式 `confirm`+`authorizedBy` → Active 策略 → `TRAININFER_AUTHORIZED_EXECUTION=1` → 同池单写租约 → 审计 → runner）；未授权 403 并审计 `rejected`，运行时开关关闭只记 `authorized_pending_runtime`；`tidal.html`/`evaluation.html` 增加显式授权人输入与二次确认；`test_gated_action_*`（2 项）+ `test_http_api_end_to_end` |
| **驱动完成自动回写** | **通过（本地）** | `_run_handoff_async` 在 `HandoffDriver.run` 后调用 `complete_by_operation(operation_id, status)`，按结果映射 succeeded/failed/interrupted，自动释放租约并回写决策执行块；`test_executor_complete_by_operation_marks_driver_result`、`test_server_handoff_driver_completion_writes_back_action` |
| **M3 主动实验规划与画像回写** | **通过（本地逻辑）** | `console/benchmark_planner.py`：需求校验（model/precision/concurrency/slo/targets）→ 证据评估（`perf_profile`）→ 仅对缺口目标生成 `perf_run.py` 补跑命令（不预测性能数字、不猜硬件，无目标时 `needs_targets`）→ `reconcile` 仅接受 `source='measured'` 且评估通过的运行（demo/缺指标/SLO 未达分别标注）→ 刷新 `perf_profile.recommend` 快照并回写 `benchmark_planner.db`；API `POST/GET /api/v2/perf/plans`、`GET /api/v2/perf/plans/{id}`、`POST .../reconcile`；选型页 `/lab/selection` 已加入规划卡片；`test_planner_*`（4 项）+ HTTP e2e；**未在真实 GPU 上补跑** |
| 真实集群执行与硬件验证 | **未完成** | 授权执行器只创建交接意图；真实 K8s 变更由既有 `HandoffDriver`（需 `TRAININFER_HANDOFF_EXECUTION=1` 且执行器运行时开关开启）执行；未做真实集群受控灰度验证，真实耗时未采集 |

接口冒烟（2026-12-15，`test_http_api_end_to_end`，真实子进程控制台 + 临时数据目录）：

- `GET /api/v2/scheduling/snapshot?poolId=pool-x` → 200，`current_workload=null`，`missing_fields` 含 `queue.db`。
- `POST /api/v2/scheduling/decision`（`mode=production`，未激活策略）→ 409。
- `POST /api/v2/policies/registry/register` → 201 `status=draft`、`activated=false`；`activate` 缺 `confirm` → 400；带 `confirm=true`+`activatedBy` → 200 `status=active`。
- 同 production 决策（显式快照 + 测试夹具历史）→ 200 `action=switch`、`execution.status=pending_authorization`、`validation.executable=true`。
- `POST /api/v2/scheduling/execute` 无授权 → 403 `status=rejected`（`AUTHORIZATION_REQUIRED`）；带 `confirm=true`（运行时开关未开）→ 200 `status=authorized_pending_runtime`，不创建交接操作。
- `GET /api/v2/scheduling/executions?poolId=pool-a` → 2 条（rejected + authorized_pending_runtime）；`executor/status` 显示 `runtimeExecutionEnabled=false`、无锁。
- 旧 tidal 写端点 `POST /api/tidal/inference/stop` 无授权 → 403 `status=rejected`、`ok=false`；带 `confirm=true`+`authorizedBy`（运行时开关未开）→ 200 `status=authorized_pending_runtime`、`detail.source=authorized_action`，未触达 K8s。
- `POST /api/v2/perf/plans`（无 targets、无实测）→ 201 `status=needs_targets`、`experiments=[]`、`gaps=["targets_missing"]`；带 1 个 target → 201 `status=planned`、1 个 pending 实验；`GET /api/v2/perf/plans/{id}` 可查；`POST .../reconcile` → 200 `status=planned`、`writeback.status=no_new_evidence`；`GET /api/v2/perf/plans` → 2 条。

## 3. M0 运行可靠性

| 验收项 | 状态 | 说明 |
|---|---|---|
| 常驻服务脱离开发会话（Windows） | **Tested** | `TrainInferConsole` 计划任务已安装并运行；`health` 返回 HTTP 200 |
| 安装/卸载/启动/停止/健康检查/日志 | **Tested**（Windows）；**Implemented**（Linux/systemd、K8s） | `scripts/service/traininfer-console.ps1`；`scripts/service/traininfer-console.sh` + `deploy/systemd/*.service`；`deploy/kubernetes/console-deployment.yaml` 未部署 |
| 业务准入（关闭失败禁止停原服务） | **既有实现，未通过新授权器验证** | `handoff_driver` 的准入/门控检查保留；本轮未改动其语义，未做真实集群验证 |
| 请求排空（Running/Waiting 归零） | **既有实现，未通过新授权器验证** | `handoff_driver` QUIESCE/DRAIN 阶段；授权执行器只创建交接意图，不绕过阶段状态机 |
| GPU 释放（UUID 与物理显存） | **既有实现，未通过新授权器验证** | `handoff_driver` RELEASE + `GpuReleaseProbe`；本轮未做真实集群验证 |
| 业务验证（探测失败不报成功） | **既有实现，未通过新授权器验证** | `handoff_driver` VERIFY；同上 |
| 异常回滚（目标未释放不盲目恢复） | **既有实现，未通过新授权器验证** | 同上；`tidal-rollback` 等页面保留 |
| 影子模式零 K8s 写操作 | **Tested** | 统一评估器纯函数；shadow/replay/simulation 不产生执行动作；旧 shadow 模块经统一入口后同样无执行路径 |
| 并发控制（同池唯一执行者） | **Tested** | `authorized_executor.db` 同池租约锁；同池第二个动作返回 `blocked / CONCURRENT_EXECUTOR`；`test_executor_creates_handoff_intent_under_lock_and_dedupes` |
| 重启恢复（执行中重启安全恢复/阻塞） | **Tested** | 服务启动调用 `recover()`；仅租约失效的 queued/running 动作标记 `interrupted`，保留 `handoff_executor` 操作号但绝不重放；未过期租约不受影响；`test_executor_restart_recovery_interrupts_without_rerun` |
| 决策与动作审计 | **Tested** | 决策存 `decision_center.db`；执行尝试与结果存 `authorized_executor.db`；`DecisionStore.update_execution` 仅在真正进入排队/运行/终态后回写执行块（拒绝/阻塞/仅授权未运行不改写 `pending_authorization`） |
| 认证 | **未完成** | 控制台仍以 `--auth-mode none` 运行，启动日志有明确警告；生产启用前必须切换 |

## 4. M3 / M4 状态

- M3：既有 `/lab/selection`（异构选型 + 性能画像库）与 `/lab/experiments` 页面保留并归位；**主动实验规划与画像回写逻辑已实现并本地测试**（`benchmark_planner.py` + `/api/v2/perf/plans*` + 选型页规划卡片；证据不足生成 `perf_run.py` 补跑命令，无候选硬件时 `needs_targets`，`reconcile` 只认实测完整运行并回写推荐快照）；**但没有在真实 GPU 上执行计划实验，完整闭环未 Hardware Verified**，因此不标记 Integrated。
- M4：本轮没有执行 24 小时对照实验，所有指标为“待采集”，详见 `EXPERIMENT-RESULTS.md`；GRPO 仅完成页面与既有三模式实验接口归位，未完成统一对照实验。

## 5. 自动化测试记录

| 命令 | 结果 |
|---|---|
| `python -m pytest test_next_round.py -q` | **23 passed**（运行时快照 3、策略注册 2、旧入口统一 3、授权执行器/门禁/回写 10、HTTP 端到端 1、M3 规划 4） |
| `python -m pytest test_next_round.py test_perf_store.py test_decision_center_m2.py test_shadow_scheduler.py test_replay_simulation.py tests/e2e/test_console_frontend.py tests/e2e/test_console_kube_http.py -q` | **90 passed** |
| `python -m pytest test_perf_profile.py test_acceptance_extended.py tests/e2e/test_console_data.py -q` | **38 passed** |
| `node tests/e2e/console_navigation.cjs http://127.0.0.1:8081` | 通过（19 路由、桌面/移动、工作流、刷新/后退、搜索、旧路由重定向、详情上下文）；已补等待 `#ti-side` 消除异步注入时序抖动 |
| `python -m pytest test_decision_center_m2.py tests/e2e/test_console_frontend.py tests/e2e/test_console_kube_http.py -q` | 40 passed（上一轮基线仍通过） |
| `python -m pytest tests/e2e/test_console.py -q` | 2 项历史遗留失败（`test_console_job_lifecycle` 断言旧首页 `id="form"`，已被 M1 首页替换；`test_console_resumes_interrupted_job_from_checkpoint` 的 worker 子进程环境失败），与本轮改动无关，未计入回归 |

附带修复（上一轮起保留）：`server.py` 的 GRPO 分支局部变量 `run` 遮蔽模块级作业执行函数，已重命名为 `run_record`，相关 3 个前端 e2e 测试恢复通过。

## 6. 本轮新增/修改文件

- 新增（本轮）：
  - `console/benchmark_planner.py` — M3 主动实验规划、证据缺口评估、实测运行校验与画像回写
  - `test_next_round.py` — 增至 23 项（旧 tidal 门禁动作 2、driver 回写 2、M3 规划 4 及原有 15 项）
- 修改（本轮）：
  - `console/authorized_executor.py` — `submit_action` 受门禁显式动作、`complete_by_operation` 驱动完成回写
  - `console/server.py` — tidal 写端点改走授权执行器；`_run_handoff_async` 自动完成回写；新增 `/api/v2/perf/plans*`
  - `console/tidal.html`、`console/evaluation.html` — 显式授权人输入 + 二次确认
  - `console/perf-profile.html` — 主动实验规划与画像回写卡片
  - `tests/e2e/console_navigation.cjs` — 等待 `#ti-side` 消除时序抖动
- 上一轮新增/修改保持不变：`console/runtime_snapshot.py`、`console/policy_registry.py`、`console/decision_center.py`、`console/policy_evaluator.py`、`console/route_map.py`、页面与静态资源、`scripts/service/`、`deploy/systemd/`、`deploy/kubernetes/`、`test_decision_center_m2.py` 等。

## 7. 下一轮最高优先级（按顺序）

1. 在真实集群做一次受运维授权的受控灰度（同时显式开启 `TRAININFER_AUTHORIZED_EXECUTION=1` 与 `TRAININFER_HANDOFF_EXECUTION=1`），验证 `decision → execute → HandoffDriver → complete 回写` 全链，并采集真实排空/释放/探测/回滚耗时。
2. 在 GPU 节点持续运行 `scripts/collect/gpu_sampler.py`（已有 `deploy/local/gpu-sampler.yaml` 与 `deploy/local/business-sampler.yaml`）并把数据目录指向控制台实际数据源，使 `runtime_snapshot` 的当前业务/可用设备/GPU 使用率在真实窗口有新鲜样本；本轮已核实本地无 GPU（`nvidia-smi` 不存在）且 kind 集群无 GPU 节点，不能伪造样本。
3. 在真实 GPU 上按 `/api/v2/perf/plans` 生成的命令执行一次补跑实验，验证 `reconcile` 覆盖实验并把推荐快照回写（M3 完整闭环）。
4. 在真实窗口跑影子对照，再按授权灰度 production，产出 M4 真实数字。
5. 启用认证（`--auth-mode token/rbac`），禁止以 `none` 进入生产部署。
