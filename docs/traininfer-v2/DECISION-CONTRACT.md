# DECISION-CONTRACT — 统一调度决策契约（M2）

> 状态：**Implemented / Tested**（纯函数评估器、旧策略统一、运行时快照、Active 策略注册、执行门禁、授权执行器本地验证、受门禁的旧 tidal 写动作、driver 完成回写、M3 主动实验规划/画像回写均通过测试；**真实 Kubernetes 执行与真实 GPU 补跑未 Hardware Verified**）。
> 代码：`console/decision_center.py`、`console/runtime_snapshot.py`、`console/policy_registry.py`、`console/authorized_executor.py`；
> 接口：`POST /api/v2/scheduling/decision`、`GET /api/v2/scheduling/decisions`、`GET /api/v2/scheduling/objectives/sample`、`GET /api/v2/scheduling/snapshot`、`POST /api/v2/scheduling/execute`、`GET /api/v2/scheduling/executions`、`GET /api/v2/scheduling/executor/status`、`POST /api/v2/scheduling/executor/recover`、`POST /api/v2/scheduling/executions/{id}/complete`、`GET/POST /api/v2/policies/registry*`、`POST /api/v2/replay/evaluate`、`GET /api/v2/replay/decisions`。

## 1. 调用方式与无副作用约束

```python
decision = evaluate(
    snapshot=resource_snapshot,   # dict：资源池与运行时快照
    workloads=workloads,          # list[dict] 或 YAML 的 workloads
    objectives=objectives,        # dict：optimization 等
    history=history,              # dict：来自测量模块的历史画像
    now=current_time,             # datetime（带时区）；缺省为调用方传入
    mode=mode,                    # production | shadow | replay | simulation
    policy_id="smart-tide",
    policy_version="v1",
    policy={...},                 # safety_margin_seconds / billing_rate_per_gpu_hour / fallback_policy
)
val = validate_for_execution(decision, active_policy_id, active_policy_version)
```

不变量：

1. `evaluate` 不访问网络、不读写 SQLite、不调用 Kubernetes、不修改入参（调用方负责加载 `queue.db` / `handoff_executor.db` 并持久化记录）。
2. 模式不改变策略计算：同一 `snapshot/workloads/objectives/history/now/policy` 在四种 mode 下得到相同的 `decision` 与 `prediction`，仅 `execution.status`、`validation.executable` 与由此计算的 `decision_id` 不同。
3. 缺少关键证据时绝不使用常量补齐：任务耗时、交接阶段、截止时间/窗口等任一必需证据为 `None`，动作降级为 `defer`，`validation.missing_evidence` 与 `explanation.reasons` 列出缺口。
4. 相同输入、相同参数、相同 mode 得到相同 `decision_id`（SHA-256 前 20 位，前缀 `dec-`）。
5. 生产决策永不自动执行：`execution.status == "pending_authorization"`，必须再过 `validate_for_execution`。

## 2. 契约字段

| 字段 | 类型 | 含义 |
|---|---|---|
| `schema_version` | string | 契约版本，当前 `2026-12-01` |
| `decision_id` | string | `dec-` + 20 位哈希；由完整契约内容（含 mode）计算 |
| `policy_id` / `policy_version` | string | 策略标识与版本；执行门禁要求与 Active 策略一致 |
| `pool_id` | string | 资源池标识 |
| `mode` | string | `production` / `shadow` / `replay` / `simulation` |
| `timestamp` | ISO8601 UTC | 决策评估时刻 |
| `input` | object | 输入摘要，见下 |
| `prediction` | object | 预测分量与置信度，见下 |
| `decision` | object | 动作与时间约束，见下 |
| `explanation` | object | 理由、约束、被拒方案、证据引用 |
| `expected_effect` | object | 预期效果；缺实测输入时为 `null` |
| `execution` | object | 执行状态与（未来的）实际结果 |
| `validation` | object | 无副作用标记、可执行标记、缺失证据 |
| `objective` | string | 优化目标（如 `minimize_cost`） |

### input

| 字段 | 说明 |
|---|---|
| `snapshot_id` | 快照标识；缺省由 `pool_id` 与 `timestamp` 生成 |
| `workload_ids` | 目标中的业务列表 |
| `available_devices` | 可用设备列表；未提供为空数组（不推断数量） |
| `current_workload` | 当前业务；未显式提供时按业务时间窗推断 |
| `current_workload_inferred` | 上项是否为窗口推断；`true` 时 `reasons` 明示“执行前必须接入运行时快照” |
| `pending_jobs` | 等待任务数量（不是任务明细） |
| `service_sla` | 当前业务或目标声明的 SLA |
| `business_deadline` | 下一个业务约束时间（ISO8601） |

### prediction

`workload_duration_p95`、`release_duration_p99`、`startup_duration_p99`、`recovery_duration_p99`、`confidence`（0–1；无样本为 0）。

### decision

`action` ∈ `execute_job`、`hold`、`switch`、`defer`、`idle`；`source_workload`、`target_workload`、`execute_at`、`latest_start_at`、`safety_margin`（秒，默认 300，可由 policy 覆盖）、`fallback_policy`（默认 `fixed_window`）。

### explanation

- `reasons`：为什么这样决策（含窗口计算、防抖/服务占用约束）。
- `constraints`：结构化约束，如 `window`（`remaining_seconds`）、`time_budget`（`required_seconds`、`satisfied`）、`service_window`。
- `rejected_alternatives`：未选择的动作及原因。
- `evidence_refs`：证据引用，含 `type`、`source`（`measured` / `declared` / `unknown`）、`ref`、可选 `samples`、`bucket_level`。

### execution 与 validation

| mode | execution.status | validation.executable |
|---|---|---|
| `production` | `pending_authorization` | 仅 `action ∈ {execute_job, switch}` 时为 `true`，但仍需门禁校验 |
| `shadow` | `shadow_recorded` | `false` |
| `replay` | `simulated_replay` | `false` |
| `simulation` | `simulated` | `false` |

`validation` 字段：`side_effect_free` 恒为 `true`；`requires_active_executor` 恒为 `true`；`missing_evidence` 为缺口列表。

### 旧策略策略类型的统一入口（兼容字段）

`policy["strategy"] ∈ {fixed_window, load_watermark, history_prediction, deadline_driven, cost_aware}` 时，`evaluate` 走同一函数内的旧策略分支（原 `policy_evaluator` 中的候选生成/保护条件/收益预测已迁入，`policy_evaluator` 仅做适配）：

- 契约顶层字段保持不变；`decision.legacy_action` 给出旧动作词汇（`switch_to_video` / `emergency_release` / `remain_current` / `follow_schedule` / `insufficient_evidence`），统一动作映射为 `hold` / `switch` / `defer`。
- 额外附带 `legacy` 对象：`candidates`、`selected_action`、`selection_reason`、`protection_conditions_met/failed`、`predicted_benefit`、`predicted_risks`、`counterfactual_baseline`、`evidence_refs`（供旧接口投影为 `PolicyEvaluation`）。
- 有状态输入由调用方提供：负载水位的 `SwitchDebouncer` 判定放在 `history["debounce"]`；缺失时返回 `insufficient_evidence`（`missing_evidence: ["debounce"]`），不在评估器内做状态写操作。
- `PolicyEvaluator.evaluate_policy` 与 `ShadowScheduler.observe` 经该路径执行，并把统一决策记录写入 `decision_center.db`（`mode=shadow`）。
- `HistoricalReplay.evaluate_event` 将事件自带快照以 `mode=replay` 调用 `evaluate`；事件缺少快照字段直接拒绝，不补造输入。

## 3. 执行门禁与授权执行器（所有执行器必须调用）

```python
ok, errors = validate_for_execution(decision, active_policy_id, active_policy_version)
```

拒绝条件（任一命中即拒绝）：

1. `mode != "production"`；
2. `policy_id` 或 `policy_version` 与当前启用策略不一致；
3. `action` 不是 `execute_job` / `switch`；
4. `execution.status != "pending_authorization"`；
5. `validation.missing_evidence` 非空。

### Active 策略注册表

- `policy_registry.PolicyRegistry`（库 `policy_registry.db`）保存 `policy_versions(policy_id, version, status, config_json, ...)`。
- `register` 恒为 `draft`（不能覆盖 active 版本）；`activate` 必须显式 `confirm=true` + `activatedBy`，同 `policy_id` 旧的 active 自动退休为 `retired`；激活操作幂等；没有任何自动激活路径。
- `POST /api/v2/scheduling/decision` 在 `mode=production` 时必须匹配 Active 策略（缺 Active 或版本不符返回 409）；此时使用 Active 版本配置，不接受请求体覆盖配置。非生产模式默认使用 Active 版本配置（若存在），允许请求覆盖。

### 授权执行器状态机（`authorized_executor.py`，库 `authorized_executor.db`）

`POST /api/v2/scheduling/execute`（或直接调用 `AuthorizedExecutor.submit`）按顺序检查并审计：

| 阶段 | 结果状态 | 说明 |
|---|---|---|
| 缺少 `confirm=true` 或 `authorizedBy` | `rejected`（`AUTHORIZATION_REQUIRED`） | 不改变决策记录，可授权后重试 |
| 无 Active 策略 | `rejected`（`NO_ACTIVE_POLICY`） | 同上 |
| `validate_for_execution` 失败 | `rejected`（`EXECUTION_GATE_REJECTED`） | 同上 |
| 门禁与授权通过，但 `TRAININFER_AUTHORIZED_EXECUTION != 1` | `authorized_pending_runtime` | 不创建交接意图、不写 Kubernetes、不持锁 |
| 同池已有有效租约锁的其他动作 | `blocked`（`CONCURRENT_EXECUTOR`） | 单写者约束 |
| 目标业务无法映射到推理/视频 Deployment | `blocked`（`NO_HANDOFF_TARGET_MAPPING`） | 不猜测目标 |
| 运行时开启，成功创建交接意图 | `queued`（持锁，写入 `operation_id`） | 实际 K8s 变更由 `handoff_driver` 承担 |
| 注入 runner 同步成功 / 异步接受 | `succeeded` / `running` | 异步 runner 返回 `{"started": true}` 时保持持锁，等待 `complete` |
| `complete` 或 `recover` | `succeeded` / `failed` / `interrupted` | 释放锁；`interrupted` 只来自租约失效恢复，不自动重放 |

不变量：

- 只有真正进入 `queued / running / succeeded / failed / interrupted` 时才回写决策记录的 `execution.status`（映射 `execution_queued / executing / executed / execution_failed / execution_interrupted`）与 `operation_id / actual_result`；`rejected / blocked / authorized_pending_runtime` 仅写入执行审计表，不改写 `pending_authorization`（保证后续正确授权可重试，且决策契约在授权前不被污染）。
- 同一 `decision_id` 的已受理动作幂等返回（`duplicate=true`），不会创建第二个交接操作。
- `recover` 只处理租约缺失/过期的池锁与对应 `queued/running` 动作：标记 `interrupted`、记录 `previousStatus` 与仍由 `handoff_executor` 跟踪的 `operation_id`、释放锁，不创建新操作；未过期的其他执行者租约保持不变。服务启动时自动执行一次。
- 当前执行处理器是交接意图（`HandoffExecutor.create_operation`，幂等键 `decision:{decision_id}`），**不直接写 Kubernetes**。
- 驱动完成自动回写：`HandoffDriver.run` 返回后 `server._run_handoff_async` 调用 `complete_by_operation(operation_id, status, ...)`：`succeeded → succeeded`；`blocked / rolled_back / failed / not_found → failed`；`not_runnable` 按操作真实阶段映射（`succeeded` → succeeded，`failed/blocked/rolled_back` → failed，其余 → `interrupted`）；未知结果或驱动崩溃 → `failed`（崩溃另落状态机 FAILED）。回写只命中该 `operation_id` 上 `queued/running` 的动作，终态后幂等返回 `None`，并自动释放租约、回写决策执行块。

### 受门禁的显式动作（`AuthorizedExecutor.submit_action`，旧 tidal 写端点）

`/api/tidal/orchestrate`、`/api/tidal/inference/deploy|stop`、`/api/tidal/training/start`、`/api/tidal/evaluate` 不再直接调用 `tidal_orchestrator`，而是统一经 `submit_action(action, pool_id, authorized_by, confirm, runner)`：

| 阶段 | 结果状态 | 说明 |
|---|---|---|
| 缺少 `confirm=true` 或 `authorizedBy` | `rejected`（`AUTHORIZATION_REQUIRED`） | 审计后返回 403，不触达 K8s |
| 无 Active 策略 | `rejected`（`NO_ACTIVE_POLICY`） | 同上 |
| `TRAININFER_AUTHORIZED_EXECUTION != 1` | `authorized_pending_runtime` | 审计记录，不执行 runner、不持锁 |
| 同池已有有效租约 | `blocked`（`CONCURRENT_EXECUTOR`） | 返回 409 |
| runner 返回 `(ok, message)` / `{"ok": ...}` | `succeeded` / `failed` | 释放锁；错误写入审计 |
| runner 返回 `{"started": true}` | `running` | 后台线程完成后以 `complete(action_id, ...)` 回写终态并释放锁 |

动作审计行使用 `decision_id = action:<action>:<actionId>`（不修改任何决策记录），`detail.source="authorized_action"`，策略版本记录当前 Active 版本；`recover()` 同样把租约失效的 `queued/running` 显式动作标为 `interrupted`。前端 `tidal.html` / `evaluation.html` 已要求输入授权人并二次确认。

## 4. 目标输入示例（YAML，与 `SAMPLE_OBJECTIVES` 一致）

```yaml
objectives:
  optimization: minimize_cost

workloads:
  - name: qwen-online
    type: inference
    priority: critical
    availability:
      start: "08:00"
      end: "23:00"
    sla:
      ttft_p99_ms: 1000
      success_rate: 0.999

  - name: wan-video
    type: video
    priority: normal
    deadline: "07:30"
    target_jobs: 100

  - name: grpo-training
    type: training
    priority: low
    preemptible: true
```

## 5. 真实响应示例（影子模式，07:28，队列有 1 个视频任务）

```json
{
  "schema_version": "2026-12-01",
  "decision_id": "dec-7f16320cae317721c158",
  "policy_id": "smart-tide",
  "policy_version": "v1",
  "pool_id": "p1",
  "mode": "shadow",
  "timestamp": "2026-12-14T23:28:00Z",
  "input": {
    "snapshot_id": "snap-p1-2026-12-14T23:28:00Z",
    "workload_ids": ["qwen-online", "wan-video", "grpo-training"],
    "available_devices": ["gpu0", "gpu1"],
    "current_workload": "none",
    "current_workload_inferred": false,
    "pending_jobs": 1,
    "service_sla": {"ttft_p99_ms": 1000, "success_rate": 0.999},
    "business_deadline": "2026-12-14T23:30:00Z"
  },
  "prediction": {
    "workload_duration_p95": 840.0,
    "release_duration_p99": 120.0,
    "startup_duration_p99": 60.0,
    "recovery_duration_p99": 90.0,
    "confidence": 0.667
  },
  "decision": {
    "action": "switch",
    "source_workload": "none",
    "target_workload": "wan-video",
    "execute_at": "2026-12-14T23:28:00Z",
    "latest_start_at": "2026-12-14T23:06:30Z",
    "safety_margin": 300.0,
    "fallback_policy": "fixed_window"
  },
  "explanation": {
    "reasons": [
      "当前 07:28，下一约束：wan-video 截止(07:30)，剩余窗口 2.0 分钟",
      "无法再容纳 1 个完整任务（超出 1290s），应提前切回 wan-video"
    ],
    "constraints": [
      {"name": "window", "label": "wan-video 截止(07:30)", "at": "2026-12-14T23:30:00Z", "remaining_seconds": 120.0},
      {"name": "time_budget", "required_seconds": 1410.0, "remaining_seconds": 120.0, "satisfied": false}
    ],
    "rejected_alternatives": [
      {"action": "execute_job", "reason": "预计超出窗口 1290s（需要 1410s，剩余 120s）"}
    ],
    "evidence_refs": [
      {"type": "runtime_prediction", "source": "measured", "ref": "run_time_predictor.p95:j1", "samples": 20, "bucket_level": null},
      {"type": "handoff_stage", "source": "measured", "ref": "handoff_events.release.p99", "samples": 10},
      {"type": "handoff_stage", "source": "measured", "ref": "handoff_events.startup.p99", "samples": 10},
      {"type": "handoff_stage", "source": "measured", "ref": "handoff_events.recovery.p99", "samples": 10},
      {"type": "objective_window", "source": "declared", "ref": "objectives.business_deadline", "detail": "wan-video 截止(07:30)"}
    ]
  },
  "expected_effect": {
    "productive_gpu_hours": null,
    "qualified_requests": null,
    "completed_jobs": 0,
    "estimated_cost": null,
    "sla_risk": "medium"
  },
  "execution": {"operation_id": null, "status": "shadow_recorded", "actual_result": null},
  "validation": {"side_effect_free": true, "executable": false, "requires_active_executor": true, "missing_evidence": []},
  "objective": "minimize_cost"
}
```

说明：该验证实验里 `current_workload="none"` 是调用方显式声明的快照值，因此 `current_workload_inferred=false`；`latest_start_at` 早于 `now` 表示若仍要满足该截止时间，最晚开始时刻已经过去，决策据此选择立即切回截止业务。`expected_effect` 中缺少实测口径的指标保持 `null`。

## 6. 边界与后续

- **运行时快照**：`runtime_snapshot.build_runtime_snapshot(pool_id, data_dir, now, max_age)` 只读取本地实测存储：
  - `queue.db` 的 `work_queue`：`pending_jobs`（排除 running/started，避免重复计数）与 `running_jobs / running_work_types`；
  - `handoff_executor.db` 的 `pool_states / handoff_operations`：`observed_state / desired_state / 活动操作`；
  - `device_sampler.db` 的 `device_samples`：仅最新且未过期（默认 300s）的每设备采样进入 `available_devices`，过期设备列入 `missing_fields`；
  - `profiling.db` 的 `gpu_usage`：最新且未过期的时间戳聚合 `gpu_usage.utilization`。
  - 输出 `current_workload / available_devices / gpu_count / observed_owner / gpu_usage / missing_fields / sources`；`apply_workload_mapping` 将实测业务类型按 objectives 的 `type` 映射为业务名，歧义时不猜并记入 `missing_fields`。
  - 若调用方未提供 `snapshot`，`POST /api/v2/scheduling/decision` 使用上述快照；若当前业务仍无法测量，则仍由 `evaluate` 窗口推断并在 `reasons` 披露 `current_workload_inferred=true`。
- **预测来源**：`history` 可由调用方传入，或由服务端用 `run_time_predictor` 对 `snapshot.pending_jobs` 中的作业生成；无样本即 `defer`。
- **收益估算**：`estimated_cost` 依赖 policy 提供的单卡时费率与预测耗时；未提供时为 `null`。
- **回放**：`POST /api/v2/replay/evaluate` 从 `replay_events` 读取事件快照并以 `replay` 模式调用同一评估器，结果写入 `decision_center.db` 与 `replay_decisions`；缺快照拒绝。
- **M3 实验规划（不在决策契约内，消费画像实测）**：`benchmark_planner` 只读取 `profiling.db` 的 `perf_runs` 并用 `perf_profile` 证据规则判断缺口；生成补跑 `perf_run.py` 命令（不预测数值），候选目标仅来自需求 `targets` 或已有实测 pair；`reconcile` 仅接受 `source='measured'` 且评估通过的运行，并把刷新后的推荐快照回写到 `benchmark_planner.db`。真实 GPU 补跑与闭环验证仍待执行。
- **待完成**：真实集群受控灰度/执行（`TRAININFER_HANDOFF_EXECUTION=1` 与 `TRAININFER_AUTHORIZED_EXECUTION=1` 同时开启）与预测误差统计（驾驶舱“预测 / 实际”仍待采集）；真实采集器持续写入使快照在真实窗口有新鲜样本；认证启用（当前仍 `--auth-mode none`）。
