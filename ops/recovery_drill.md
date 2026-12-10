# 恢复演练手册

按 LLD 第 7 节与规格验收要求，定义三类恢复演练。每次演练记录
DecisionId/CommandId、起止时间与结果，作为 M5 生产化证据。

## 演练 1：检查点恢复（Silver 被抢占后）

前置：Silver 作业有 `maxAgeSeconds` 内的 committed 检查点。

步骤：
1. 对目标 Silver 作业发带截止时间的抢占命令（deadline ≥ 恢复预算 15s）。
2. 确认作业在 deadline 内完成当前可检查点边界并落盘 committed 检查点
   （`latest.json` 指针前进）。
3. 回收 GPU（设备回收观察完成前不得重新分配给 Platinum 副本）。
4. Platinum 副本启动 + 权重加载 + warmup + probe，验证 15s 目标
   （记录 `traininfer_tidal_restore_seconds`）。
5. Silver 作业从 committed 检查点恢复：新 epoch、数据游标重放；
   确认旧 epoch 的采样/回执全部被拒（STALE_EPOCH 计数 > 0 属预期）。
6. 验收：恢复后 `weights_changed` 继续单调推进；检查点 sha256 校验通过。

故障分支：deadline 未达成 → 抢占失败，保留原容量，记录 critical 告警；
不得静默丢弃 Silver 作业。

## 演练 2：控制器租约接管（控制器故障）

步骤：
1. 停止持有 leader lease 的控制器进程（模拟崩溃，不主动释放）。
2. 等待 lease 过期：新控制器必须进入**回收流程**（旧进程退出 +
   设备回收观察），禁止直接易主（`Reclaiming` 状态可观察）。
3. 回收完成后新控制器取得 lease，读取 CRD 恢复活动操作。
4. 验收：
   - 同一 opId 不重复执行（去重表含成功与失败回执）；
   - 旧 epoch 回执被拒；
   - 审计事件序列完整（acquire/expire/reclaim/acquire）。

## 演练 3：唤醒 OOM 回滚

前置：推理侧内存预算已知（见 troubleshooting.md 第 1 节）。

步骤：
1. 注入唤醒 OOM（或等待真实发生）：`WARMUP_COMMIT` 报 GPU_OOM。
2. 控制器将作业置为 Recovering，失效 epoch。
3. 回滚到最近 committed 权重版本（版本门控保证旧版本仍可采样）。
4. 修正预算（KV 预留/探针 batch/sync 残余）后重新走
   WARMUP_COMMIT 的 4 证明（sync_complete/kv_initialized/warmup_done/probe）。
5. 验收：回滚期间无新采样进入损坏版本；恢复后版本门控重新闭合；
   bubble 率回到 <15% 基线。

## 演练 4：潮汐缩容中断后的训练准入恢复

在目标命名空间为执行身份绑定 `deploy/tidal/tidal-executor-role.yaml` 中的 Role。
该 Role 覆盖检查点注解和重启恢复。启用直接检查点投递需另行配置 Pod exec 权限。

使用隔离命名空间和测试设备池。先记录 Deployment UID、代次、原始副本数，
以及目标池门禁 ConfigMap 的 UID 和冻结时间。

1. 输入低谷样本，为当前决策和 Deployment 写入网关排空确认。
2. 发起缩容。在 Kubernetes 已接受目标副本数、训练门禁仍冻结时，终止潮汐执行器。
3. 用原集群、命名空间、设备池和 Deployment 参数重新运行执行器，并传入
   `--recover-inference-release=30s`。确认剩余副本就绪、待回收 Pod 已退出后，检查目标池门禁已打开。
4. 重放同一恢复动作。副本数必须保持在原目标，其他设备池的门禁保持原状。
5. 分别演练目标池重新冻结和 Deployment 被替换。旧操作不得打开门禁。
6. 在等待释放期间为同一设备池再次发出冻结信号，确认原低谷操作不能解冻。

保留中断前后的 Deployment、Pod 和门禁状态。模拟排空确认的演练记录为控制面证据。
生产验收还需记录真实网关排空和 GPU 释放。

## 演练 5：高峰抢占后推理扩容接续

记录原决策 ID、训练作业 UID、推理 Deployment UID、副本基线和冻结时间。
使用隔离命名空间，确保目标训练作业可以在检查点处暂停。

1. 发起高峰交接，确认训练作业报告与原请求 ID 一致的检查点回执。
2. 在训练 Pod 已退出、推理扩容尚未提交时结束执行器进程。
3. 使用原集群、命名空间、设备池和 Deployment 参数运行
   `--recover-training-handoff=45s`。核对扩容目标与原决策相符，且没有重新请求训练检查点。
4. 在扩容已提交后再次重启，确认最终只扩容一次。
5. 对比更换 Deployment 或重新冻结设备池的场景，确认旧操作被拒绝。
6. 在门禁持续冻结时重复发出高峰冻结信号，确认原高峰操作仍可接续。
   再演练门禁打开后重新冻结，确认原高峰操作失效。

记录回执、Pod 退出、扩容提交和推理首个有效响应的时间，用于核算恢复预算。
恢复命令 JSON 中的 `recoveryElapsedMs` 从本次接续执行开始计时，端到端预算以原抢占请求和网关响应时间计算。

## 演练频率与记录

- M3 完成后：演练 1、2 各一次（kind 环境）。
- M5 前：三类演练各一次（GPU 环境），记录归档至 ops/drill-records/。
- 任何演练失败：按 troubleshooting.md 对应章节定位，修复后重演。
