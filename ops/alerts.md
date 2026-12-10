# 告警规则

规则面向 LLD 第 7 节的可观测面：阶段超时、同步失败、检查点时效、
内存水位、潮汐决策审计、租约回收。指标命名遵循
`traininfer_<对象>_<指标>_<单位>`。

## 作业与阶段

| 规则 | 表达式（示意） | 阈值 | 级别 |
|---|---|---|---|
| 阶段超时 | `time() - traininfer_phase_started_seconds` | > `defaultRoundTimeoutSeconds`（默认 300s） | critical |
| 通信超时 | `time() - traininfer_comm_started_seconds` | > `defaultCommTimeoutSeconds`（默认 30s） | critical |
| 阶段重复执行 | `increase(traininfer_phase_command_executed_total[5m]) > 1`（同一 opId） | > 1 | critical |
| 作业进入 Recovering | `traininfer_job_recovering == 1` | — | warning |
| 重试上限临近 | `traininfer_job_retries_total >= maxRetries - 1` | — | warning |
| epoch 失效 | `increase(traininfer_epoch_invalidated_total[10m]) > 0` | — | warning |

## 权重同步（CPU 交接）

| 规则 | 表达式（示意） | 阈值 | 级别 |
|---|---|---|---|
| 同步失败 | `increase(traininfer_sync_failed_total[10m]) > 0` | — | critical |
| 每张量校验失败 | `increase(traininfer_sync_tensor_mismatch_total[10m]) > 0` | — | critical |
| 同步时长回归 | `histogram_quantile(0.95, traininfer_sync_duration_seconds_bucket)` | > 基线 × 1.5 | warning |
| 在途峰值接近预算 | `traininfer_sync_peak_inflight_bytes / traininfer_sync_budget_bytes` | > 0.9 | warning |

## 检查点

| 规则 | 表达式（示意） | 阈值 | 级别 |
|---|---|---|---|
| 检查点不完整 | `increase(traininfer_checkpoint_incomplete_total[10m]) > 0` | — | critical |
| 检查点时效越限 | `time() - traininfer_checkpoint_last_committed_timestamp_seconds` | > `maxAgeSeconds` | critical（Silver 被抢占前必须新鲜） |
| 部分写入恢复 | `increase(traininfer_checkpoint_recovered_partial_total[1h]) > 0` | — | warning |

## 内存与设备

| 规则 | 表达式（示意） | 阈值 | 级别 |
|---|---|---|---|
| 内存水位越界 | `traininfer_rank_memory_used_bytes > traininfer_rank_memory_budget_bytes`（任一类别） | — | critical |
| 唤醒 OOM 风险 | 推理类别使用率（唤醒前预测） | > 0.95 | warning（见 troubleshooting.md 唤醒 OOM 清单） |
| 设备回收未确认 | `time() - traininfer_device_release_requested_seconds` | > 30s | critical |

## 潮汐控制

| 规则 | 表达式（示意） | 阈值 | 级别 |
|---|---|---|---|
| 抢占未按时完成 | 抢占命令发出到完成 | > 恢复预算（默认 15s）+ 宽限 | critical（早峰目标 15s） |
| 决策振荡 | `increase(traininfer_tidal_decisions_total{action=~"scale-*"}[10m])` | > 2 | warning |
| 监控缺失冻结 | `traininfer_tidal_frozen{reason="monitoring_missing"} == 1` | 持续 > 5m | warning |
| 人工冻结生效 | `traininfer_tidal_frozen{reason="manual"} == 1` | — | info（审计事件必须同时落盘） |

## Bubble 率（RL 闭环）

| 规则 | 表达式（示意） | 阈值 | 级别 |
|---|---|---|---|
| Bubble 率越限 | `sum(rate(traininfer_phase_overhead_seconds_total[15m])) / sum(rate(traininfer_step_duration_seconds_total[15m]))` | > 0.15 | warning（LLD 切换开销验收线） |
