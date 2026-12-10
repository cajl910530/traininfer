# 故障排查手册

对应 LLD 第 7 节（唤醒 OOM 清单、慢节点诊断）与规格验收指标
（bubble 率 15%、同步/检查点失败处置）。

## 1. 唤醒 OOM（推理侧 wake_kv / warmup 期间）

现象：`WARMUP_COMMIT` 阶段某 rank 报 GPU_OOM / 进程被 OOM killer 终止。

排查顺序（按 LLD §7 清单）：

1. **确认预算账目**：对照 `RankBudget` 四类（resident/train/inference/sync）
   与实际分配；推理类别是否小于权重 + KV 池预留。
   启动准入（`validate_startup`）应已拒绝越界配置——若未拒绝，
   检查 `safety_margin`（2%）与 `sync = max(sync_peak, 2×weights)` 是否被绕过。
2. **KV 池是否超配**：`wake_kv` 前记录的 KV 预留 vs 实际分配；
   单序列块数 × 批大小 × 层数是否越出预算。
3. **预热探针显存**：warmup 的 batch 尺寸是否按"最小可行探针"配置；
   探针 batch 翻倍会成倍放大瞬态占用。
4. **同步类别残余**：`sync` 类别应在 `finalize_weights` 后归零；
   若唤醒时仍有在途桶（inflight > 0），说明同步未完成就进入唤醒——
   检查 `sync_complete` 证明是否被正确要求（4 证明缺一不可）。
5. **unmanaged 碎片**：CUDA 碎片导致的越界不在预算内；
   查看 `unmanaged` 观测值，必要时调大安全边际或固定分配器。

处置：回滚到最近 committed 权重版本（版本门控保证旧版本采样仍合法），
按上述顺序修正预算后重新 `WARMUP_COMMIT`；不要带病进入下一轮 ROLLOUT。

## 2. 慢节点诊断

现象：某 rank 的回执持续慢于同组（阶段超时、SYNC_TIMEOUT）。

1. **区分通信慢与计算慢**：对照 `PhaseTimings`——
   `drain_sleep/train/sync/warmup_commit` 中哪一段在该 rank 上偏离中位数。
2. **NCCL/网络**（GPU 环境）：检查该节点 NIC 错误计数、
   `NCCL_DEBUG=INFO` 日志中的重传/降速；CPU 交接路径检查
   pinned memory 注册与带宽（`peak_inflight_bytes` 是否远低于能力上限）。
3. **设备健康**：`nvidia-smi -q -d ECC,ROW_REMAPPER,TEMPERATURE`
   （GPU 环境）；CPU 环境检查 NUMA 绑定与 `torch.set_num_threads` 一致性。
4. **处理**：连续 2 个阶段越限 → 将节点标记为不健康（GPU_UNHEALTHY），
   作业进入 Recovering 从最近检查点恢复；节点维修后需重跑基准标定
   才能重新进入 GPU 类别池。

## 3. Bubble 率越限（>15%）

`overhead_ratio = switch_overhead_ms / step_duration_ms`
（switch_overhead = drain_sleep + max(0, train − train_compute) + sync + warmup_commit）。

1. 拉取近 15m 的 per-phase 分位数（p50/p95），定位是哪一段切换在回归。
2. drain_sleep 回归 → 检查在途请求排空逻辑与网关摘流延迟。
3. sync 回归 → 对照 plan_hash 是否变化（并行拓扑变化导致分桶变化）、
   每桶字节是否贴近 `bucketMaxBytes`（默认 512 MiB 上限）。
4. warmup_commit 回归 → 见第 1 节探针配置。
5. 修正后以 `python -m worker.run_loop --device cpu --steps N`
   复测 p95，确认回到 <15% 再放量。

## 4. 检查点不完整 / 部分写入

- `CHECKPOINT_INCOMPLETE`：查看存储上 `step-N/shards/` 残留，
  `recover_partial` 会清退无 committed 标记的半成品；确认共享存储
  配额未耗尽（`latest.json` 指针与 retention 保留策略）。
- 恢复拒绝（sha256 不匹配）：不要强制加载；从上一 committed step 恢复，
  并检查存储介质/网络传输链路。

## 5. 抢占与潮汐

- 抢占超时（>15s 恢复预算）：优先检查设备回收观察是否完成
  （租约到期必须走回收流程，不可直接易主）；再查推理就绪探针耗时。
- 潮汐决策异常：核对 `DecisionId` 审计事件与 `TidalPolicy.status.scaleState`；
  人工冻结/离线抢占开关变更必须有审计事件，缺失则视为配置事故。
- Silver 抢占后无法恢复：确认被抢占作业在抢占前是否有新鲜 committed
  检查点（`maxAgeSeconds` 内）；无检查点的 Silver 不应进入可抢占池——
  检查 gang 的 `preemptPolicy=checkpoint` 标记。
