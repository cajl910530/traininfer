# PRODUCT-CONVERGENCE — TrainInfer 产品收敛

> 文档状态：本轮 M1 / M2 的收敛设计与实现基线。各能力状态严格按 ACCEPTANCE.md 的六级定义标注；**本文件不把代码完成或单测通过表述为生产验证。**

## 1. 一句话定位

**TrainInfer — 异构 AI 算力智能调度与训推协同优化平台。**

在满足业务 SLA 与模型质量约束的前提下，用更少的算力完成更多的 AI 工作负载。平台要回答四个问题：

| 问题 | 平台能力 | 对应模块（复用既有实现） |
|---|---|---|
| 在哪里运行 | 异构算力画像、设备与引擎选型、证据缺口识别 | 性能画像、压测、兼容性页；M3 实验室 |
| 什么时候运行 | 任务耗时预测、截止时间准入、潮汐调度、防抖 | `run_time_predictor`、`deadline_admission`、`handoff_timing`、`decision_center` |
| 如何高效运行 | Sleep/Wake、显存复用、GRPO 训推布局 | 交接执行、显存实验、`grpo_mode_experiment` |
| 优化效果如何 | 卡时与成本核算、SLA、预测与实际对比 | 成本收益模块、调度决策记录、M4 量化验收 |

## 2. 核心产品与优先级

| 优先级 | 产品 | 说明 | 本轮状态 |
|---|---|---|---|
| ★★★★★ | 智能算力潮汐调度 | 由时间窗口驱动的固定潮汐，升级为基于真实画像、队列与 SLA 的决策；影子 / 回放 / 仿真 / 生产共用同一策略入口 | 统一决策入口、真实快照、Active 策略注册、授权执行器：Implemented / Tested；真实集群执行与生产验证：未完成 |
| ★★★★★ | 异构算力性能画像与智能选型 | 业务需求 → 查画像 → 证据是否充足 → 推荐或生成补跑实验计划 → 回写画像 | 证据评估/三层对照/推荐 + 主动实验规划与画像回写（`benchmark_planner`、`/api/v2/perf/plans`、选型页）：Implemented / Tested（本地逻辑）；真实 GPU 补跑闭环未验证 |
| ★★★★☆ | GRPO 训推协同与显存复用 | 只做资源协同与布局对比（落盘 / 同卡分时 / 分卡），不自研训练或推理引擎 | 既有实验与页面归入 `/lab/grpo`；端到端闭环未完成 |

## 3. 信息架构（M1）

6 个一级入口、19 个业务页面：

```
TrainInfer
├── 工作台        运营总览
├── 算力资源      集群与设备 / 资源池管理 / 异构兼容性
├── 工作负载      推理服务 / 训练作业 / 视频与批处理 / 模型与版本
├── 智能调度      调度驾驶舱 / 调度策略 / 资源交接 / 仿真与回放
├── 性能实验室    性能实验 / 异构算力选型 / 显存复用实验 / GRPO 训推实验
└── 运营与收益    成本与效率 / SLA 与质量 / 审计与故障
```

- 旧 47 条导航地址全部映射到对应业务页面及标签页，保留查询参数与锚点，详见 `ROUTE-MAPPING.md`。
- 未迁移的页面通过服务端按 `?tab=` 复用原页面主体，不复制业务逻辑；新页面统一引用 `nav.css` / `cockpit.css`，不再各自定义导航。
- 训练与推理详情页作为首个完整样板：`/workloads/training/detail` 与 `/workloads/inference/detail`，8 个标签页围绕同一对象标识切换，导航高亮归属其列表页。
- **不做**：通用 K8s 控制台、通用模型仓库/聊天页、无真实数据的新看板、为每个接口建独立页面。

## 4. 智能调度主线（M2）

目标流程：

```
业务目标（YAML / 表单）
  → 读取真实资源快照与历史画像（缺失就标缺失，不猜常量）
  → 统一决策接口 policy.evaluate(...)（无副作用）
  → 仿真对比 / 影子记录 / 回放
  → 推荐方案与决策依据
  → 人工授权（Active 策略 + production 决策）
  → 执行器执行并回写实际结果
  → 预测与实际对比，修正画像
```

本轮已落地：

- `console/decision_center.py`：单一纯函数 `evaluate(snapshot, workloads, objectives, history, now, ...)`，通过 `deadline_admission`、`handoff_timing`、`run_time_predictor` 复用既有预测与准入能力；缺失关键证据时返回 `defer` 并列出缺口。
- `POST /api/v2/scheduling/decision`、`GET /api/v2/scheduling/decisions`、`GET /api/v2/scheduling/objectives/sample`。
- 调度驾驶舱 `/scheduling/cockpit`：业务目标表单/YAML、当前决策卡、24 小时时间轴、等待队列、最近决策与预测/实际对照。
- 仿真与回放 `/scheduling/simulation`：同一入口以 `simulation` / `replay` 模式运行，无任何 Kubernetes 写操作。
- `validate_for_execution(decision, active_policy_id, active_policy_version)`：只接受当前启用策略的 production 决策，且 `execution.status == pending_authorization`、证据完整；影子 / 回放 / 仿真决策一律拒绝。
- **旧策略统一**：`fixed_window`、`load_watermark`、`history_prediction`、`deadline_driven`、`cost_aware` 五种旧策略迁入 `decision_center.evaluate`（`policy.strategy` 分支），`policy_evaluator` 降级为适配层；`shadow_scheduler`、`historical_replay.evaluate_event` 均经同一评估器并写入 `decision_center.db`。
- **真实运行时快照**：`console/runtime_snapshot.py` 从 `queue.db`、`handoff_executor.db`、`device_sampler.db`、`profiling.db` 读取实测值，按新鲜度（默认 300s）过滤，缺失字段显式列入 `missing_fields`；`POST /api/v2/scheduling/decision` 未传 `snapshot` 时自动构建。
- **Active 策略注册**：`console/policy_registry.py` 为唯一事实来源；注册恒为 `draft`，`activate` 需 `confirm=true` 与 `activatedBy`，旧 Active 退休为 `retired`，无自动激活路径。
- **授权执行器**：`console/authorized_executor.py` 在显式授权（`confirm` + `authorizedBy`）→ Active 策略门禁 → 环境开关 `TRAININFER_AUTHORIZED_EXECUTION=1` → 同池单写租约锁 → 创建 `handoff_executor` 交接意图（不直接写 K8s）→ 审计到 `authorized_executor.db` 的顺序下执行；重启恢复只将租约失效的 queued/running 标为 `interrupted`，不自动重放。拒绝/阻塞/仅授权待运行时不改写原决策记录。
- **旧 tidal 写端点统一门禁**：`/api/tidal/orchestrate` 等 5 个写端点改为经 `AuthorizedExecutor.submit_action`（显式授权 + Active 策略 + 运行时开关 + 单写租约 + 审计）；前端已改为显式授权人+二次确认，不再存在绕过门禁的直接执行路径。
- **驱动完成自动回写**：`HandoffDriver` 结束后 `complete_by_operation` 自动把授权动作/决策执行状态更新为 succeeded/failed/interrupted 并释放租约。
- **M3 主动实验规划与画像回写**：`console/benchmark_planner.py` 按业务需求核查 `perf_runs` 实测证据，缺证据时生成 `perf_run.py` 补跑实验（不预测性能数字、不猜候选硬件）；`reconcile` 只接受实测完整运行并回写推荐快照到 `benchmark_planner.db`；选型页 `/lab/selection` 可生成计划并校验回写。

**本轮明确未完成（不得对外表述为已实现）**：

1. **未在真实集群做受控灰度执行**：授权执行器只创建交接意图，且仅在显式开启 `TRAININFER_AUTHORIZED_EXECUTION=1` 与 `TRAININFER_HANDOFF_EXECUTION=1` 时驱动 driver；真实排空/释放/探测/回滚耗时尚未采集，M4 实测指标仍为「待采集」。
2. **真实运行时快照仍有数据缺口**：当前业务、可用设备、GPU 使用率依赖真实采集器持续写入；本地 `tmp/console` 中 `device_sampler.db` / `gpu_usage` 无新鲜样本（本机无 GPU、本地 kind 集群无 GPU 节点），快照如实显示 `missing_fields`，未伪造数据。
3. **M3 闭环未做真实补跑**：主动实验规划/校验/回写逻辑已本地测试，但没有在真实 GPU 上执行计划实验并验证完整「需求 → 补跑 → 校验 → 选型」闭环。
4. **控制台仍以 `--auth-mode none` 运行**（启动日志有警告），未启用认证。

## 5. 三条核心业务闭环与本轮边界

| 闭环 | 目标 | 本轮结论 |
|---|---|---|
| 闭环一：智能调度 | 配置目标 → 算方案 → 真实交接 → 验证服务质量 → 输出量化收益 | 统一决策、真实快照、Active 策略、授权执行器与恢复均已实现并本地/HTTP 测试；**真实集群受控执行与量化收益未验证（M4 待采集）** |
| 闭环二：异构选型 | 输入需求 → 判断证据 → 缺则补实验 → 更新画像 | 证据评估/三层对照/推荐 + 主动实验规划与画像回写已实现并本地测试；**真实 GPU 补跑与选型闭环未验证** |
| 闭环三：训推协同 | GRPO 三种布局实验对比训练性能、显存、单位成本 | 页面归位，复用既有 `grpo_mode_experiment`；**统一对照实验与真实硬件验证未完成** |

## 6. 研发纪律

- 复用优先：不重复建设调度器、预测器、执行器、画像系统。
- 真实数据优先：缺数据就显示“待采集”，不生成模拟数字冒充业务结果。
- 权限优先：策略仿真与生产执行隔离；生产动作必须经 Active 策略校验与人工授权。
- 文档可信：代码完成 ≠ 测试通过 ≠ 业务链路集成 ≠ 硬件验证 ≠ 持续生产验证。状态以 `ACCEPTANCE.md` 为准。
