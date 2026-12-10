# SLO 定义（Service Level Objectives）

> 参考 Google SRE Book 的 SLO 框架，为训推一体化平台定义服务级
> SLO、错误预算策略和监控指标映射。
>
> **SLO 三要素**：
> 1. **服务对象**：谁在使用这个服务（用户 / 内部系统）
> 2. **关键属性**：可用性、延迟、吞吐、正确性
> 3. **测量窗口**：通常按月（30 天滚动窗口）
>
> 相关文档：[runbook.md](runbook.md) 运维手册 · [prometheus-rules.yaml](prometheus-rules.yaml)
> 告警规则 · [alerts.md](alerts.md) 告警定义

---

## 目录

1. [服务级 SLO](#1-服务级-slo)
2. [错误预算策略](#2-错误预算策略)
3. [监控指标映射](#3-监控指标映射)
4. [SLO 评审与修订](#4-slo-评审与修订)

---

## 1. 服务级 SLO

### 1.1 推理服务

| SLO | 定义 | 目标 | 错误预算 | 测量窗口 |
|---|---|---|---|---|
| **推理可用性** | 请求成功率（非 5xx 响应比例） | 99.9% | 43.2 分钟/月 | 30 天滚动 |
| **TTFT P99** | 首 token 延迟 99 分位 < 500ms | 95% 请求达标 | 5% 请求 | 30 天滚动 |
| **持续吞吐** | 推理服务持续吞吐 ≥ 20 req/s | 90% 时间达标 | 10% 时间 | 30 天滚动 |
| **端到端延迟 P99** | 完整响应延迟 99 分位 < 5s | 95% 请求达标 | 5% 请求 | 30 天滚动 |

**可用性计算公式**：

```
可用性 = 1 - (5xx 请求数 / 总请求数) × 100%

目标：可用性 ≥ 99.9%
错误预算 = (1 - 0.999) × 30 × 24 × 60 = 43.2 分钟/月
```

**TTFT 达标率**：

```
TTFT 达标率 = (TTFT < 500ms 的请求数 / 总请求数) × 100%

目标：达标率 ≥ 95%
错误预算 = 5% 请求
```

**持续吞吐**：

```
达标时间占比 = (吞吐 ≥ 20 req/s 的时间 / 总时间) × 100%

目标：达标时间占比 ≥ 90%
错误预算 = 10% 时间
```

### 1.2 控制台

| SLO | 定义 | 目标 | 错误预算 | 测量窗口 |
|---|---|---|---|---|
| **控制台可用性** | API 响应时间 < 2s 的比例 | 99.95% | 21.6 分钟/月 | 30 天滚动 |
| **控制台存活** | `/healthz` 返回 200 的比例 | 99.99% | 4.3 分钟/月 | 30 天滚动 |

**API 响应时间达标率**：

```
达标率 = (响应时间 < 2s 的请求数 / 总请求数) × 100%

目标：达标率 ≥ 99.95%
错误预算 = (1 - 0.9995) × 30 × 24 × 60 = 21.6 分钟/月
```

### 1.3 训练服务

| SLO | 定义 | 目标 | 错误预算 | 测量窗口 |
|---|---|---|---|---|
| **检查点保存成功率** | 检查点保存成功次数 / 检查点保存总次数 | 100% | 0 容忍 | 每次保存 |
| **训练作业可恢复性** | 故障后从检查点恢复成功的比例 | 100% | 0 容忍 | 每次故障 |
| **训练作业完成率** | 成功完成的作业 / 提交的作业 | ≥ 95% | 5% 失败 | 30 天滚动 |

**检查点保存成功率**：

```
成功率 = 成功保存次数 / 总保存次数 × 100%

目标：100%（任何一次失败都需立即告警）
错误预算：0（无容忍）
```

### 1.4 潮汐交接

| SLO | 定义 | 目标 | 错误预算 | 测量窗口 |
|---|---|---|---|---|
| **端到端交接时间** | 从发起检查点请求到推理副本可用的总时间 | < 15s | 1 次/月超时 | 30 天滚动 |
| **交接成功率** | 交接成功次数 / 交接总次数 | ≥ 99% | 1% 失败 | 30 天滚动 |
| **TTFT 抖动** | 交接期间 TTFT P99 波动幅度 | ≤ 5% | 每次交接 | 每次交接 |

**端到端交接时间**：

```
交接时间 = 推理副本可用时间 - 检查点请求发起时间

目标：交接时间 < 15s（恢复预算）
错误预算：1 次/月超时
```

### 1.5 SLO 汇总

| 服务 | SLO | 目标 | 错误预算 | 严重度 |
|---|---|---|---|---|
| 推理服务 | 请求成功率（非 5xx） | 99.9% | 43.2 min/月 | P0 |
| 推理服务 | TTFT P99 < 500ms | 95% 请求 | 5% 请求 | P1 |
| 推理服务 | 持续吞吐 ≥ 20 req/s | 90% 时间 | 10% 时间 | P1 |
| 控制台 | API 响应 < 2s | 99.95% | 21.6 min/月 | P1 |
| 控制台 | /healthz 存活 | 99.99% | 4.3 min/月 | P0 |
| 训练服务 | 检查点保存成功率 | 100% | 0 容忍 | P0 |
| 训练服务 | 训练作业完成率 | ≥ 95% | 5% | P2 |
| 潮汐交接 | 端到端交接 < 15s | 99% 成功 | 1 次/月超时 | P1 |
| 潮汐交接 | TTFT 抖动 ≤ 5% | 每次交接 | — | P2 |

---

## 2. 错误预算策略

### 2.1 错误预算计算

错误预算 = 1 - SLO 目标，表示允许的服务不可靠程度。

| SLO | 目标 | 错误预算/月 | 换算 |
|---|---|---|---|
| 推理可用性 | 99.9% | 43.2 分钟 | ≈ 1.44 小时 |
| 控制台 API | 99.95% | 21.6 分钟 | ≈ 0.36 小时 |
| 控制台存活 | 99.99% | 4.3 分钟 | ≈ 43 秒 |
| 训练作业完成率 | 95% | 5% 失败 | — |

### 2.2 错误预算消耗监控

**消耗率计算**：

```
消耗率 = (已消耗错误预算 / 总错误预算) × 100%

已消耗错误预算 = 总请求时间 - 达标请求时间
总错误预算 = (1 - SLO 目标) × 月度总时间
```

**示例**（推理可用性）：

```
月度总时间 = 30 × 24 × 60 = 43200 分钟
总错误预算 = (1 - 0.999) × 43200 = 43.2 分钟

如果本月已发生 21.6 分钟的服务不可用：
消耗率 = 21.6 / 43.2 = 50%
```

### 2.3 错误预算阈值与行动

| 消耗率 | 状态 | 行动 |
|---|---|---|
| 0-50% | 正常 | 允许正常变更，按常规流程发布 |
| 50-80% | 预警 | **冻结非关键变更**（新 feature、实验性配置）；只允许 bug 修复和关键安全更新；启动可靠性审查 |
| 80-100% | 危险 | **冻结所有变更**（包括 bug 修复）；启动可靠性专项；安排 on-call 加强值守；准备回滚方案 |
| > 100% | 耗尽 | 进入 **SLO 违约状态**；全面复盘根因；暂停新功能开发；制定可靠性改进计划；修订 SLO（如需） |

**恢复条件**：

- 消耗率从 > 100% 回落到 < 80%：解除变更冻结，允许 bug 修复
- 消耗率从 < 80% 回落到 < 50%：恢复正常变更流程
- 连续 2 个窗口消耗率 < 50%：完成根因回顾，归档 SLO 事件

### 2.4 错误预算评审节奏

| 频率 | 内容 | 参与人 |
|---|---|---|
| 每日 | 检查错误预算消耗率（自动） | on-call |
| 每周 | SLO 周报：消耗率趋势、未关闭的可靠性 issue | 平台团队 |
| 每月 | SLO 月报：达标/未达标分析、错误预算消耗明细、根因回顾 | 平台团队 + 管理层 |
| 每季 | SLO 修订评审：目标是否合理、是否需要调整 | 平台团队 + 产品 + 管理层 |

### 2.5 SLO 违约处理流程

```
SLO 违约（错误预算耗尽）
│
├─ Step 1：确认违约
│  ├─ 核实测量数据（/metrics、审计日志）
│  ├─ 确认违约时间段和根因
│  └─ 记录违约报告（时间线、影响范围、根因、改进措施）
│
├─ Step 2：根因分析（RCA）
│  ├─ 5 Whys 分析
│  ├─ 时间线重建（精确到秒）
│  └─ 识别系统性问题 vs 偶发事件
│
├─ Step 3：改进计划
│  ├─ 短期：立即修复 + 监控加强
│  ├─ 中期：架构改进 + 容量扩容
│  └─ 长期：SLO 修订 + 流程优化
│
└─ Step 4：验证与关闭
   ├─ 改进措施上线后观察 2 个窗口
   ├─ 确认消耗率回到 < 50%
   └─ 归档 RCA 报告
```

---

## 3. 监控指标映射

### 3.1 Prometheus 指标清单

以下指标由 `console/server.py` 的 `/metrics` 端点暴露（Prometheus 0.0.4 文本格式）：

| 指标名 | 类型 | 标签 | 说明 | 用于 SLO |
|---|---|---|---|---|
| `platform_http_requests_total` | Counter | method, path, status | HTTP 请求总数 | 可用性、错误率 |
| `platform_http_request_duration_seconds` | Histogram | path | 请求延迟分布 | TTFT、API 响应时间 |
| `platform_jobs_active` | Gauge | — | 活跃训练作业数 | 训练负载 |
| `platform_jobs_total` | Gauge | status | 各状态作业数 | 训练完成率 |
| `platform_benchmarks_total` | Counter | — | 压测运行总次数 | 压测频率 |
| `platform_uptime_seconds` | Gauge | — | 进程运行时间（秒） | 控制台可用性 |
| `platform_build_info` | Gauge | version | 构建版本号 | 版本追踪 |

### 3.2 SLO 指标映射

#### 推理可用性

```promql
# 5xx 错误率（分钟级）
sum(rate(platform_http_requests_total{status=~"5.."}[1m]))
  /
sum(rate(platform_http_requests_total[1m]))

# 月度可用性
1 - (
  sum(increase(platform_http_requests_total{status=~"5.."}[30d]))
  /
  sum(increase(platform_http_requests_total[30d]))
)
```

**对应告警**：`HighErrorRate`（5xx 比例 > 5%，见 [prometheus-rules.yaml](prometheus-rules.yaml)）

#### TTFT P99

```promql
# 压测 API 的 P99 延迟（分钟级）
histogram_quantile(0.99,
  sum(rate(platform_http_request_duration_seconds_bucket{path="/api/benchmark"}[1m]))
  by (le)
)

# 月度 TTFT P99
histogram_quantile(0.99,
  sum(rate(platform_http_request_duration_seconds_bucket{path="/api/benchmark"}[30d]))
  by (le)
)
```

**注意**：`/api/benchmark` 的延迟包含网络开销和压测框架开销，
生产 TTFT 应以推理服务端的 `/v1/chat/completions` 指标为准。

#### 持续吞吐

```promql
# 推理请求吞吐（req/s，分钟级）
sum(rate(platform_http_requests_total{path=~"/api/benchmark"}[1m]))

# 吞吐达标时间占比
# 需要自定义 recording rule 标记吞吐是否 ≥ 20 req/s
```

**注意**：当前 `/metrics` 不直接暴露推理吞吐指标。
生产环境应通过 `inference-gateway` 的 `/metrics/load-window` 获取
每 5 秒的 QPS 和拒绝率，用于潮汐决策和容量监控。

#### 控制台 API 响应时间

```promql
# API 响应 P99（分钟级）
histogram_quantile(0.99,
  sum(rate(platform_http_request_duration_seconds_bucket[1m]))
  by (le)
)

# 响应 < 2s 的请求比例
sum(rate(platform_http_request_duration_seconds_bucket{le="2"}[1m]))
  /
sum(rate(platform_http_request_duration_seconds_count[1m]))
```

**对应告警**：`ConsoleSlow`（P99 延迟 > 2s 持续 5 分钟）

#### 控制台存活

```promql
# /healthz 检查（使用 up 指标或黑盒探测）
up{job="traininfer-console", target="http://<console>/healthz"} == 1

# 基于 uptime 的存活检查
rate(platform_uptime_seconds[5m]) == 1  # 正常运行时 uptime 持续增长
```

**对应告警**：`ConsoleDown`（/healthz 连续 3 次失败）

#### 训练负载

```promql
# 活跃训练作业数
platform_jobs_active

# 各状态作业分布
platform_jobs_total{status="运行中"}
platform_jobs_total{status="已中断"}
platform_jobs_total{status="失败"}
```

**对应告警**：`TrainingStuck`（Running 超 1 小时无新检查点）

#### 训练完成率

```promql
# 作业完成率（近似：成功 / (成功 + 失败)）
# 需要额外的成功/失败计数器（当前由 platform_jobs_total 近似）
```

**注意**：当前指标不直接暴露作业成功/失败计数。
建议后续在 worker 完成时增加 `platform_jobs_completed_total{status="succeeded|failed"}` 计数器。

### 3.3 指标采集配置

**Prometheus Scrape 配置**：

```yaml
# prometheus.yml
scrape_configs:
  - job_name: "traininfer-console"
    scrape_interval: 15s
    metrics_path: /metrics
    static_configs:
      - targets: ["<console-host>:8765"]

  - job_name: "traininfer-gateway"
    scrape_interval: 15s
    metrics_path: /metrics/load-window
    static_configs:
      - targets: ["<gateway-host>:8090"]
```

**Grafana Dashboard 建议面板**：

| 面板 | 查询 | 用途 |
|---|---|---|
| 推理 5xx 错误率 | `sum(rate(platform_http_requests_total{status=~"5.."}[5m])) / sum(rate(platform_http_requests_total[5m]))` | 可用性监控 |
| API P99 延迟 | `histogram_quantile(0.99, sum(rate(platform_http_request_duration_seconds_bucket[5m])) by (le))` | 延迟监控 |
| 活跃作业数 | `platform_jobs_active` | 训练负载 |
| 各状态作业 | `platform_jobs_total`（stacked bar） | 作业状态分布 |
| 压测次数 | `increase(platform_benchmarks_total[1h])` | 压测频率 |
| 控制台运行时间 | `platform_uptime_seconds` | 存活检查 |
| 错误预算消耗 | 自定义 recording rule | SLO 追踪 |

### 3.4 Recording Rules（预计算）

为降低查询延迟，建议定义以下 recording rules：

```yaml
# prometheus-rules-recording.yaml
groups:
  - name: traininfer-slo
    interval: 1m
    rules:
      - record: traininfer:inference_error_rate:1m
        expr: |
          sum(rate(platform_http_requests_total{status=~"5.."}[1m]))
            /
          sum(rate(platform_http_requests_total[1m]))

      - record: traininfer:api_p99_latency:5m
        expr: |
          histogram_quantile(0.99,
            sum(rate(platform_http_request_duration_seconds_bucket[5m])) by (le)
          )

      - record: traininfer:inference_throughput:1m
        expr: |
          sum(rate(platform_http_requests_total{path=~"/api/benchmark"}[1m]))

      - record: traininfer:training_jobs_active
        expr: platform_jobs_active
```

---

## 4. SLO 评审与修订

### 4.1 评审周期

| 周期 | 内容 | 产出 |
|---|---|---|
| 每周 | SLO 消耗率趋势检查 | 周报（消耗率、未关闭 issue） |
| 每月 | SLO 达标分析 | 月报（达标/未达标、根因、改进） |
| 每季 | SLO 目标修订 | 修订提案 + 审批记录 |

### 4.2 修订原则

1. **基于数据**：修订必须有 2 个以上窗口的数据支撑
2. **双向调整**：SLO 可以上调（更严格）或下调（更宽松），但下调需管理层审批
3. **业务对齐**：SLO 目标应与业务需求一致（如推理 TTFT 目标应与用户体验对齐）
4. **可测量**：修订后的 SLO 必须有对应的监控指标
5. **文档化**：修订记录存档，包含：修订原因、数据支撑、审批人

### 4.3 SLO 与告警的关系

- **SLO** 定义"可以接受的服务质量水平"（用户视角）
- **告警** 定义"需要人工介入的异常"（运维视角）
- **黄金法则**：告警不应基于 SLO 阈值（避免告警疲劳），而应基于**症状**（用户可感知的异常）
- 例：推理可用性 SLO 是 99.9%（月度），但告警应在 5 分钟内触发（5xx > 1%）

### 4.4 初始 SLO 基线

首次部署后，建议用 2 周时间收集基线数据，然后确定正式 SLO：

| 阶段 | 时间 | 内容 |
|---|---|---|
| 基线收集 | 第 1-2 周 | 收集 /metrics 数据，记录 P50/P95/P99 延迟、吞吐、错误率 |
| 目标设定 | 第 3 周 | 基于基线数据设定 SLO 目标（通常基线 P99 × 1.5） |
| 试运行 | 第 4-6 周 | 使用设定目标试运行，监控错误预算消耗 |
| 正式生效 | 第 7 周 | 确认目标合理后正式生效，开始错误预算管理 |
