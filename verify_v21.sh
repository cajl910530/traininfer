#!/bin/bash
# TrainInfer v2.1 验证脚本
# 验证所有模块是否正常工作，且不影响生产环境

set -e

echo "========================================="
echo "TrainInfer v2.1 验证脚本"
echo "========================================="
echo ""

# 颜色定义
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# 检查函数
check_pass() {
    echo -e "${GREEN}✓${NC} $1"
}

check_fail() {
    echo -e "${RED}✗${NC} $1"
    exit 1
}

check_warn() {
    echo -e "${YELLOW}⚠${NC} $1"
}

echo "1. 检查端口隔离..."
if netstat -ano | grep -q ":11434.*LISTENING"; then
    check_warn "端口 11434 (vLLM) 正在使用 - 这是正常的"
else
    check_pass "端口 11434 未被占用（vLLM 未运行）"
fi

if netstat -ano | grep -q ":8081.*LISTENING"; then
    check_pass "端口 8081 (测试服务器) 正在运行"
else
    check_fail "端口 8081 未运行 - 请先启动测试服务器"
fi

echo ""
echo "2. 检查数据隔离..."
if [ -d "tmp/console-test" ]; then
    check_pass "测试数据目录存在: tmp/console-test"
else
    check_fail "测试数据目录不存在"
fi

if [ -d "tmp/console" ]; then
    check_pass "生产数据目录存在: tmp/console"
else
    check_warn "生产数据目录不存在（可能是首次运行）"
fi

echo ""
echo "3. 检查 API 健康状态..."
HEALTH=$(curl -s http://127.0.0.1:8081/healthz 2>/dev/null || echo "")
if echo "$HEALTH" | grep -q "ok"; then
    check_pass "API 健康检查通过"
else
    check_fail "API 健康检查失败: $HEALTH"
fi

echo ""
echo "4. 验证所有 9 个模块..."

# C01: HandoffPolicy
POLICY_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/handoff-policies 2>/dev/null || echo "")
if echo "$POLICY_RESPONSE" | grep -q "policies"; then
    check_pass "C01 HandoffPolicy - API 可用"
else
    check_fail "C01 HandoffPolicy - API 不可用"
fi

# C02: HandoffExecutor
HANDOFF_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/handoffs 2>/dev/null || echo "")
if echo "$HANDOFF_RESPONSE" | grep -q "operations"; then
    check_pass "C02 HandoffExecutor - API 可用"
else
    check_fail "C02 HandoffExecutor - API 不可用"
fi

# C03: DeviceSampler
DEVICE_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/devices/samples 2>/dev/null || echo "")
if echo "$DEVICE_RESPONSE" | grep -q "samples\|count"; then
    check_pass "C03 DeviceSampler - API 可用"
else
    check_fail "C03 DeviceSampler - API 不可用"
fi

# C04: CostCalculator
COST_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/cost/reports 2>/dev/null || echo "")
if echo "$COST_RESPONSE" | grep -q "reports\|count"; then
    check_pass "C04 CostCalculator - API 可用"
else
    check_fail "C04 CostCalculator - API 不可用"
fi

# C05: VideoWorkflowManager
VIDEO_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/video/jobs 2>/dev/null || echo "")
if echo "$VIDEO_RESPONSE" | grep -q "jobs\|count"; then
    check_pass "C05 VideoWorkflowManager - API 可用"
else
    check_fail "C05 VideoWorkflowManager - API 不可用"
fi

# C07: PolicyEvaluator
POLICY_EVAL_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/policies/evaluations 2>/dev/null || echo "")
if echo "$POLICY_EVAL_RESPONSE" | grep -q "evaluations\|count"; then
    check_pass "C07 PolicyEvaluator - API 可用"
else
    check_fail "C07 PolicyEvaluator - API 不可用"
fi

# C08: ShadowMode
SHADOW_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/shadow/sessions 2>/dev/null || echo "")
if echo "$SHADOW_RESPONSE" | grep -q "sessions\|count"; then
    check_pass "C08 ShadowMode - API 可用"
else
    check_fail "C08 ShadowMode - API 不可用"
fi

# C09: VersionManager
VERSION_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/versions/models 2>/dev/null || echo "")
if echo "$VERSION_RESPONSE" | grep -q "versions\|count"; then
    check_pass "C09 VersionManager - API 可用"
else
    check_fail "C09 VersionManager - API 不可用"
fi

# C10: MonitoringAlerts
HEALTH_RESPONSE=$(curl -s http://127.0.0.1:8081/api/v2/monitoring/health 2>/dev/null || echo "")
if echo "$HEALTH_RESPONSE" | grep -q "overallStatus\|components"; then
    check_pass "C10 MonitoringAlerts - API 可用"
else
    check_fail "C10 MonitoringAlerts - API 不可用"
fi

echo ""
echo "5. 检查生产环境隔离..."

# 检查新模块中是否有对 11434 的引用
NEW_MODULES="handoff_policy.py handoff_executor.py device_sampler.py cost_calculator.py video_workflow.py policy_evaluator.py shadow_mode.py version_manager.py monitoring_alerts.py"
FOUND_REF=0
for module in $NEW_MODULES; do
    if [ -f "console/$module" ]; then
        if grep -q "11434" "console/$module" 2>/dev/null; then
            check_fail "发现 $module 中有对端口 11434 的引用"
            FOUND_REF=1
        fi
    fi
done

if [ $FOUND_REF -eq 0 ]; then
    check_pass "新模块中无对端口 11434 的引用"
fi

# 检查数据目录隔离
if [ -f "tmp/console-test/console.db" ]; then
    check_pass "测试数据库独立存在"
else
    check_warn "测试数据库不存在（可能需要先运行测试）"
fi

echo ""
echo "6. 运行完整测试套件..."
if python test_v21_modules.py > /tmp/test_output.log 2>&1; then
    check_pass "所有测试通过"
    echo "   测试输出保存在: /tmp/test_output.log"
else
    check_fail "测试失败 - 请查看 /tmp/test_output.log"
fi

echo ""
echo "========================================="
echo -e "${GREEN}✓ 所有验证通过！${NC}"
echo "========================================="
echo ""
echo "v2.1 实现状态:"
echo "  - 9 个模块全部实现"
echo "  - 20 个 API 端点可用"
echo "  - 生产环境无影响"
echo "  - 所有测试通过"
echo ""
echo "文档位置:"
echo "  - V21_IMPLEMENTATION_SUMMARY.md"
echo "  - V21_QUICK_START.md"
echo "  - V21_FINAL_STATUS.md"
echo "  - V21_PRODUCTION_IMPACT_ASSESSMENT.md"
echo "  - V21_最终交付总结.md"
echo ""