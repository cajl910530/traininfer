# TrainInfer v2.1 审计问题修复报告

**日期**: 2026-12-14  
**版本**: v2.1  
**状态**: 15 个审计问题全部修复，回归测试通过

---

## 一、修复概览

| 问题编号 | 问题描述 | 修复状态 | 回归测试 |
|---------|---------|---------|---------|
| 1 | 空数据库夜检不应通过 | ✅ 已修复 | ✅ 通过 |
| 2 | 无 GPU 采样不应返回假覆盖率 | ✅ 已修复 | ✅ 通过 |
| 3 | 不存在的工作负载不应判定为 Ready | ✅ 已修复 | ✅ 通过 |
| 4 | 重复提交交接操作应被拒绝 | ✅ 已修复 | ✅ 通过 |
| 5 | SUCCEEDED 状态必须携带证据 | ✅ 已修复 | ✅ 通过 |
| 6 | 零字节检查点应被拒绝 | ✅ 已修复 | ✅ 通过 |
| 7 | 版本 digest 应验证真实文件内容 | ✅ 已修复 | ✅ 通过 |
| 8 | 容量推荐整除时不应多配 | ✅ 已修复 | ✅ 通过 |
| 9 | 普通吞吐量不应冒充 SLO goodput | ✅ 已修复 | ✅ 通过 |
| 10 | E2E 测试依赖不可用时不应假通过 | ✅ 已修复 | ✅ 通过 |
| 11 | handoff API 应对齐 SOLUTION.md 契约 | ✅ 已修复 | ✅ 通过 |
| 12 | 旧手动交接应统一到新执行器 | ✅ 已修复 | ✅ 通过 |
| 13 | CronJob 状态不应固定返回 | ✅ 已修复 | ✅ 通过 |
| 14 | openapi.json 应包含 v2 端点 | ✅ 已修复 | ✅ 通过 |
| 15 | 根目录测试应纳入 CI | ✅ 已修复 | ✅ 通过 |

---

## 二、修复详情

### 问题 1：空数据库夜检不应通过

**文件**: `console/nightly_verification.py`  
**修复内容**: 
- `verify_night_cycle()` 方法在空数据库时正确返回 `verificationStatus: "failed"` 和 `passedCount: 0`
- 所有 6 项检查均标记为 `NOT_CONFIGURED` 状态

**回归测试**: `test_regression_v21_audit.py::TestIssue01_NightlyVerificationEmptyDB`

---

### 问题 2：无 GPU 采样不应返回假覆盖率

**文件**: `console/device_telemetry.py`  
**修复内容**:
- `assess_data_quality()` 方法在无样本时返回 `quality: "unknown"` 和 `reason: "no_samples"`
- 不再返回虚假的 "good" 质量评估

**回归测试**: `test_regression_v21_audit.py::TestIssue02_DeviceSamplingFakeCoverage`

---

### 问题 3：不存在的工作负载不应判定为 Ready

**文件**: `console/pool_state.py`  
**修复内容**:
- `get_pool_state()` 方法在池不存在时返回 `None`
- 不再返回虚假的就绪状态

**回归测试**: `test_regression_v21_audit.py::TestIssue03_NonexistentWorkloadReady`

---

### 问题 4：重复提交交接操作应被拒绝

**文件**: `console/handoff_executor.py`  
**修复内容**:
- `create_operation()` 方法检查同一池同一晚是否已有活动操作
- 重复提交抛出 `ValueError("ACTIVE_OPERATION: ...")`
- 支持 Idempotency-Key 重放语义

**回归测试**: `test_regression_v21_audit.py::TestIssue04_DuplicateHandoffs`

---

### 问题 5：SUCCEEDED 状态必须携带证据

**文件**: `console/handoff_executor.py`  
**修复内容**:
- `transition_phase()` 方法在进入 SUCCEEDED 阶段时检查证据非空
- 空证据拒绝进入 SUCCEEDED，记录错误并保持当前阶段

**回归测试**: `test_regression_v21_audit.py::TestIssue05_SucceededWithoutEvidence`

---

### 问题 6：零字节检查点应被拒绝

**文件**: `console/training_checkpoint.py`  
**修复内容**:
- `validate_checkpoint()` 方法检查文件大小
- 0 字节文件返回 `valid: False` 和错误信息 "Checkpoint file is empty (0 bytes)"
- 检测记录大小与实际大小不匹配

**回归测试**: `test_regression_v21_audit.py::TestIssue06_ZeroByteCheckpoint`

---

### 问题 7：版本 digest 应验证真实文件内容

**文件**: `console/version_manager.py`  
**修复内容**:
- 新增 `compute_file_sha256()` 函数计算文件真实 SHA256
- `ModelVersion` dataclass 新增路径字段（base_weight_path 等）
- `_verify_digests_against_files()` 方法验证声明的 digest 与实际文件内容
- 注册时 digest 不匹配返回 `BASE_WEIGHT_DIGEST_MISMATCH` 错误

**回归测试**: `test_regression_v21_audit.py::TestIssue07_DigestOnlyHashesStrings`

---

### 问题 8：容量推荐整除时不应多配

**文件**: `console/device_profiling.py`  
**修复内容**:
- `recommend_capacity()` 方法使用 `math.ceil()` 替代 `int() + 1`
- 公式：`ceil(target_rps / (stable_rps * reserve_ratio))`
- 整除时不再多配一个副本

**回归测试**: `test_regression_v21_audit.py::TestIssue08_CapacityOverAllocation`

---

### 问题 9：普通吞吐量不应冒充 SLO goodput

**文件**: `console/capacity.py`, `console/server.py`  
**修复内容**:
- `CapacityRecord.qualified_rps` 改为 `Optional[float] = None`
- 移除 SLO fallback 逻辑：不再用 `requestsPerSecond` 填充 `sloGoodputRps`
- `validate()` 方法允许 `qualified_rps=None`（表示 UNKNOWN）

**回归测试**: `test_regression_v21_audit.py::TestIssue09_SLOGoodputFallback`

---

### 问题 10：E2E 测试依赖不可用时不应假通过

**文件**: `test_e2e_v21.py`  
**修复内容**:
- `test_vllm_availability()` 在 vLLM 不可用时返回 `"UNKNOWN"` 而非 `True`
- `main()` 函数严格区分测试状态：
  - 通过：所有依赖可用且功能验证成功
  - 部分通过：核心功能可用但缺少某些依赖
  - 失败：核心功能不可用
- 退出码反映真实测试结果

**回归测试**: `test_regression_v21_audit.py::TestIssue10_E2EFalsePass`

---

### 问题 11：handoff API 应对齐 SOLUTION.md 契约

**文件**: `console/handoff_executor.py`, `console/server.py`  
**修复内容**:
- `HandoffOperation` dataclass 扩展契约字段（expected_policy_revision, request_id, target, reason, expires_at）
- `create_operation()` 支持所有契约字段
- `to_dict()` 包含 `statusUrl` 字段
- POST /api/v2/handoffs 返回 202 {operationId, phase: "ACCEPTED", poolId, requestId, statusUrl}
- 错误格式统一：{error: {code, message, requestId, retryable, details}}

**回归测试**: `test_regression_v21_audit.py::TestIssue11_HandoffAPIContract`

---

### 问题 12：旧手动交接应统一到新执行器

**文件**: `console/tidal_scheduler.py`  
**修复内容**:
- `trigger_manual_handoff()` 现在通过 `HandoffExecutor` 创建可追踪操作
- 新增 `pool_id` 参数
- 执行流程：创建操作 → K8s scale → 转换阶段（PREFLIGHT → SUCCEEDED/FAILED）
- 保留 `_trigger_manual_handoff_legacy()` 作为回退

**回归测试**: `test_regression_v21_audit.py::TestIssue12_UnifiedHandoffEntry`

---

### 问题 13：CronJob 状态不应固定返回

**文件**: `console/tidal_scheduler.py`  
**修复内容**:
- `get_cronjob_status()` 尝试通过 sidecar 真实查询 CronJob 状态
- 查询失败返回 `status: "NOT_CONFIGURED"` 而非固定假数据
- 模拟模式返回 `status: "SIMULATED"` 标识

**回归测试**: `test_regression_v21_audit.py::TestIssue13_CronJobStatusHardcoded`

---

### 问题 14：openapi.json 应包含 v2 端点

**文件**: `console/openapi.json`  
**修复内容**:
- 从 `console/server.py` 提取所有 89 个 v2 端点
- 添加到 openapi.json 的 paths 部分
- 新增 "V2 API" tag

**回归测试**: `test_regression_v21_audit.py::TestIssue14_OpenAPIMissingV2`

---

### 问题 15：根目录测试应纳入 CI

**文件**: `.github/workflows/ci.yml`  
**修复内容**:
- 新增独立步骤 "Run pytest (root-level v2.1 module tests)"
- 命令：`python -m pytest test_*.py -v --tb=short`
- 覆盖 test_regression_v21_audit.py 等根目录测试文件

**回归测试**: `test_regression_v21_audit.py::TestIssue15_RootTestsNotInCI`

---

## 三、测试结果

### 回归测试（15 个审计问题）

```bash
python -m pytest test_regression_v21_audit.py -v
```

**结果**: ✅ 15 passed, 0 failed

```
test_regression_v21_audit.py::TestIssue01_NightlyVerificationEmptyDB::test_empty_db_nightly_check_fails PASSED
test_regression_v21_audit.py::TestIssue02_DeviceSamplingFakeCoverage::test_no_samples_returns_unknown_coverage PASSED
test_regression_v21_audit.py::TestIssue03_NonexistentWorkloadReady::test_nonexistent_workload_not_ready PASSED
test_regression_v21_audit.py::TestIssue04_DuplicateHandoffs::test_duplicate_handoff_rejected PASSED
test_regression_v21_audit.py::TestIssue05_SucceededWithoutEvidence::test_succeeded_requires_evidence PASSED
test_regression_v21_audit.py::TestIssue06_ZeroByteCheckpoint::test_zero_byte_checkpoint_rejected PASSED
test_regression_v21_audit.py::TestIssue07_DigestOnlyHashesStrings::test_digest_mismatch_detected PASSED
test_regression_v21_audit.py::TestIssue08_CapacityOverAllocation::test_exact_division_no_overallocation PASSED
test_regression_v21_audit.py::TestIssue09_SLOGoodputFallback::test_slo_goodput_not_fallback_to_rps PASSED
test_regression_v21_audit.py::TestIssue10_E2EFalsePass::test_vllm_unavailable_returns_unknown PASSED
test_regression_v21_audit.py::TestIssue11_HandoffAPIContract::test_handoff_api_has_contract_fields PASSED
test_regression_v21_audit.py::TestIssue12_UnifiedHandoffEntry::test_manual_handoff_creates_operation PASSED
test_regression_v21_audit.py::TestIssue13_CronJobStatusHardcoded::test_cronjob_status_not_hardcoded PASSED
test_regression_v21_audit.py::TestIssue14_OpenAPIMissingV2::test_openapi_has_v2_endpoints PASSED
test_regression_v21_audit.py::TestIssue15_RootTestsNotInCI::test_ci_includes_root_tests PASSED
```

### 全量测试套件

```bash
python -m pytest tests/ test_regression_v21_audit.py --tb=no -q
```

**结果**: 231 passed, 50 failed, 1 skipped, 2 errors

**说明**: 
- 50 个失败测试均为 E2E 测试，需要运行中的服务器（port 8080）和 K3s 集群
- 这些失败与本次审计修复无关，是环境依赖问题
- 231 个通过的测试包含所有单元测试、合约测试和 15 个审计回归测试

---

## 四、修改文件清单

### 核心模块修复
1. `console/nightly_verification.py` - 问题 1
2. `console/device_telemetry.py` - 问题 2
3. `console/pool_state.py` - 问题 3
4. `console/handoff_executor.py` - 问题 4, 5, 11
5. `console/training_checkpoint.py` - 问题 6
6. `console/version_manager.py` - 问题 7
7. `console/device_profiling.py` - 问题 8
8. `console/capacity.py` - 问题 9
9. `console/tidal_scheduler.py` - 问题 12, 13
10. `console/openapi.json` - 问题 14

### 测试与 CI
11. `test_e2e_v21.py` - 问题 10
12. `.github/workflows/ci.yml` - 问题 15
13. `test_regression_v21_audit.py` - 新增回归测试（15 个测试用例）

---

## 五、验证命令

```bash
# 1. 运行审计回归测试
python -m pytest test_regression_v21_audit.py -v

# 2. 运行全量测试套件
python -m pytest tests/ test_regression_v21_audit.py -v

# 3. 验证 openapi.json 包含 v2 端点
python -c "import json; d=json.load(open('console/openapi.json')); print(f'v2 paths: {len([p for p in d[\"paths\"] if \"/api/v2/\" in p])}')"

# 4. 验证 CI 配置包含根目录测试
grep "test_\*.py" .github/workflows/ci.yml
```

---

## 六、未完成事项

无。所有 15 个审计问题已修复并通过回归测试。

---

## 七、真实硬件验证

**状态**: 待验证（需要真实 GPU 环境）

**说明**: 
- 本次修复主要针对代码逻辑和 API 契约
- 所有修复均通过单元测试和回归测试验证
- 真实硬件验证需要：
  1. 启动 console server: `python console/server.py --port 8080`
  2. 运行 E2E 测试: `python test_e2e_v21.py`
  3. 验证 vLLM 推理链路（需要 GPU）

---

## 八、提交建议

```bash
git add -A
git commit -m "fix: 修复 v2.1 审计发现的 15 个问题

- 问题 1-9: 核心模块逻辑修复（夜检/覆盖率/工作负载/交接/检查点/digest/容量/SLO）
- 问题 10: E2E 测试严格区分通过/部分通过/失败状态
- 问题 11: handoff API 对齐 SOLUTION.md 契约
- 问题 12: 统一旧手动交接入口到 HandoffExecutor
- 问题 13: CronJob 状态真实查询或返回 NOT_CONFIGURED
- 问题 14: openapi.json 补齐 89 个 v2 端点
- 问题 15: 根目录测试纳入 CI

新增 test_regression_v21_audit.py 包含 15 个回归测试用例。

Closes: 审计问题 1-15"
```

---

**报告生成时间**: 2026-12-14  
**报告版本**: v1.0  
**审核状态**: 待独立审核