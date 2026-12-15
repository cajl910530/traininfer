# ROUTE-MAPPING — M1 信息架构与旧路由映射

> 状态：**Implemented / Tested**（路由表、重定向、页面渲染与浏览器导航测试均通过；未做真实硬件验证，本项不涉及硬件）。

唯一事实来源：`console/route_map.py`。`/static/nav-data.js` 在请求时由该模块生成，`console/static/nav.js` 不再硬编码第二份路由表。

## 1. 规范导航（6 个一级入口 / 19 个业务页面）

| 一级入口 | 页面 | 路径 | 标签页（`?tab=`） |
|---|---|---|---|
| 工作台 | 运营总览 | `/` | — |
| 算力资源 | 集群与设备 | `/resources/cluster-devices` | `access` 集群接入、`overview` 资源总览、`nodes` 节点与设备、`gpu` GPU 监控、`topology` GPU 拓扑 |
| 算力资源 | 资源池管理 | `/resources/pools` | `pods` Pod 资源 |
| 算力资源 | 异构兼容性 | `/resources/compatibility` | `matrix` 兼容性矩阵 |
| 工作负载 | 推理服务 | `/workloads/inference` | `online` 在线推理、`dispatch` 推理调度台、`nodepool` 推理节点池、`monitor` 服务监控、`chain` 模型链路、`trace` 流向追踪 |
| 工作负载 | 训练作业 | `/workloads/training` | `list` 任务列表、`monitor` 训练监控、`logs` 日志与检查点、`artifacts` 训练产物、`submit` 提交 GRPO、`evaluation` 训练评估 |
| 工作负载 | 视频与批处理 | `/workloads/video` | — |
| 工作负载 | 模型与版本 | `/workloads/models` | `list` 模型清单、`deploy` 集群部署、`rollout` 部署管理、`versions` 版本管理、`evaluation` 模型评估 |
| 智能调度 | 调度驾驶舱 | `/scheduling/cockpit` | — |
| 智能调度 | 调度策略 | `/scheduling/policies` | `handoff` 交接策略 |
| 智能调度 | 资源交接 | `/scheduling/handoff` | `timeline` 调度时间轴、`records` 交接记录、`monitor` 交接监控、`rollback` 回滚管理、`events` 潮汐事件、`orchestration` 潮汐编排 |
| 智能调度 | 仿真与回放 | `/scheduling/simulation` | — |
| 性能实验室 | 性能实验 | `/lab/experiments` | `benchmark` 推理压测、`config` 压测配置、`jobs` 压测任务、`results` 压测结果、`comparison` 跨设备对比、`engine` 引擎对比、`report` 压测报告 |
| 性能实验室 | 异构算力选型 | `/lab/selection` | `selection` 算力选型、`profiles` 性能画像库 |
| 性能实验室 | 显存复用实验 | `/lab/memory` | `experiments` 显存实验 |
| 性能实验室 | GRPO 训推实验 | `/lab/grpo` | `modes` 三模式对照、`cards` 同卡与分卡 |
| 运营与收益 | 成本与效率 | `/operations/cost` | `today` 今日收益、`overview` 收益概览、`trend` 收益趋势、`cost` 成本构成、`report` 成本报告 |
| 运营与收益 | SLA 与质量 | `/operations/sla` | `monitor` 全链路监控、`alerts` 告警管理 |
| 运营与收益 | 审计与故障 | `/operations/audit` | `audit` 审计日志、`rules` 告警规则、`system` 系统监控、`settings` 系统设置、`intents` 意图收件箱、`console` 接口控制台 |

页面内的 `?tab=` 决定服务端返回哪个既有页面主体；未迁移的页面先复用原实现，不同时维护两套业务逻辑。业务对象标识（`job`、`session`、`model` 等）随查询串在标签切换、刷新与后退时保留。

对象详情页（不属于 19 个导航页，归属其列表页高亮）：
- `/workloads/training/detail?job=<verlJob>` 或 `?session=<sessionId>`，可带 `&tab=overview|metrics|phases|logs|checkpoints|artifacts|resources|history`。
- `/workloads/inference/detail?service=<name>`（或所选服务标识），可带 `&tab=overview|instances|metrics|test|profile|resources|lifecycle|history`。

## 2. 旧路由映射（47 条）

规则：
1. 旧路由一律 302 到对应规范页面，**不会**统一跳到首页。
2. 旧路由的查询参数完整保留；若旧链接没有 `tab`，补上表中目标 `tab`；旧链接携带的 `tab` 优先保留（不覆盖调用方语义）。
3. 片段 `#anchor` 由浏览器在重定向后保留。

| 旧路由 | 目标页面 | 默认标签 |
|---|---|---|
| `/` | `/`（保持不变） | — |
| `/cluster-access` | `/resources/cluster-devices` | `access` |
| `/cluster-resources` | `/resources/cluster-devices` | `overview` |
| `/devices-nodes` | `/resources/cluster-devices` | `nodes` |
| `/gpu-monitor` | `/resources/cluster-devices` | `gpu` |
| `/gpu-topology` | `/resources/cluster-devices` | `topology` |
| `/pod-resources` | `/resources/pools` | `pods` |
| `/device-compatibility` | `/resources/compatibility` | `matrix` |
| `/model-list` | `/workloads/models` | `list` |
| `/models` | `/workloads/models` | `deploy` |
| `/model-deploy` | `/workloads/models` | `rollout` |
| `/model-versions` | `/workloads/models` | `versions` |
| `/model-inference` | `/workloads/inference` | `online` |
| `/inference` | `/workloads/inference` | `dispatch` |
| `/nodes` | `/workloads/inference` | `nodepool` |
| `/model-monitor` | `/workloads/inference` | `monitor` |
| `/trace` | `/workloads/inference` | `trace` |
| `/model-chain` | `/workloads/inference` | `chain` |
| `/evaluation` | `/workloads/models` | `evaluation` |
| `/cluster` | `/workloads/training` | `submit` |
| `/training-jobs` | `/workloads/training` | `list` |
| `/training-monitor` | `/workloads/training` | `monitor` |
| `/training-log` | `/workloads/training` | `logs` |
| `/training-models` | `/workloads/training` | `artifacts` |
| `/tidal-scheduler` | `/scheduling/handoff` | `timeline` |
| `/tidal-policies` | `/scheduling/policies` | `handoff` |
| `/tidal` | `/scheduling/handoff` | `orchestration` |
| `/tidal-handoff` | `/scheduling/handoff` | `records` |
| `/benchmark` | `/lab/experiments` | `benchmark` |
| `/benchmark-config` | `/lab/experiments` | `config` |
| `/benchmark-jobs` | `/lab/experiments` | `jobs` |
| `/benchmark-results` | `/lab/experiments` | `results` |
| `/benchmark-comparison` | `/lab/experiments` | `comparison` |
| `/benchmark-engine-comparison` | `/lab/experiments` | `engine` |
| `/benchmark-card-comparison` | `/lab/grpo` | `cards` |
| `/benchmark-report` | `/lab/experiments` | `report` |
| `/perf-profile` | `/lab/selection` | `selection` |
| `/performance-profiles` | `/lab/selection` | `profiles` |
| `/revenue` | `/operations/cost` | `today` |
| `/revenue-overview` | `/operations/cost` | `overview` |
| `/revenue-trend` | `/operations/cost` | `trend` |
| `/revenue-cost` | `/operations/cost` | `cost` |
| `/monitoring` | `/operations/sla` | `monitor` |
| `/alerts` | `/operations/sla` | `alerts` |
| `/audit-log` | `/operations/audit` | `audit` |
| `/intents` | `/operations/audit` | `intents` |
| `/v21` | `/operations/audit` | `console` |

## 3. 验收证据

- `python -m pytest test_decision_center_m2.py -q`：覆盖 6 组 / 19 页、47 条旧路由全部映射且不落首页、查询参数保留、每个标签页可解析到存在的 HTML。
- `node tests/e2e/console_navigation.cjs http://127.0.0.1:8081`（Playwright + 本机 Chrome）：19 条规范路由在桌面与移动视口可达、顶栏/侧栏高亮正确、12 个工作流链接均为规范路由、刷新后退、Ctrl+K 搜索、旧链接重定向及详情页上下文保持全部通过。
- 运行中的 8081 服务实测：19/19 页面 HTTP 200；47/47 旧路由重定向后 HTTP 200（脚本见 ACCEPTANCE.md）。
