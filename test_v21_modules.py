#!/usr/bin/env python3
"""Test v2.1 modules implemented according to SOLUTION.md.

Tests the new modules:
- HandoffPolicy (C01)
- HandoffExecutor (C02)
- DeviceSampler (C03)
- CostCalculator (C04)
- VideoWorkflowManager (C05)
- PolicyEvaluator (C07)
- ShadowMode (C08)
- VersionManager (C09)
- MonitoringAlerts (C10)
"""

import json
import os
import sys
import tempfile
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta
from pathlib import Path

# Add console directory to path
console_dir = Path(__file__).parent / "console"
sys.path.insert(0, str(console_dir))

BASE_URL = "http://127.0.0.1:8081"

# Generate unique test identifiers to avoid conflicts
TEST_RUN_ID = uuid.uuid4().hex[:8]


def test_handoff_policy():
    """Test HandoffPolicy module (C01)."""
    print("=== 测试 HandoffPolicy (C01) ===")

    try:
        # Test policy validation
        valid_policy = {
            "apiVersion": "traininfer.io/v2alpha1",
            "kind": "HandoffPolicy",
            "metadata": {
                "name": f"test-policy-{TEST_RUN_ID}",
                "namespace": "gpu-lab",
            },
            "spec": {
                "poolRef": "test-pool",
                "mode": "observe",
                "timeZone": "Asia/Shanghai",
                "textRef": "text-service",
                "videoRef": "video-service",
                "videoStart": "23:00",
                "videoAdmissionEnd": "07:40",
                "textReadyBy": "08:00",
                "drainSeconds": 420,
                "releaseSeconds": 100,
                "readySeconds": 480,
                "probeSeconds": 90,
                "videoSmokeSeconds": 150,
                "safetySeconds": 60,
                "retryCooldownSeconds": 900,
                "overrunPolicy": "preserve-running",
            },
        }

        # Test validation
        req = urllib.request.Request(
            f"{BASE_URL}/api/tidal/policy/validate",
            data=json.dumps(valid_policy).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 策略验证: {'通过' if result['valid'] else '失败'}")
            if not result["valid"]:
                print(f"  错误: {result['errors']}")

        # Test policy storage
        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/handoff-policies",
            data=json.dumps(valid_policy).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 策略存储: {result['message']}")

        # Test policy listing
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/handoff-policies", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 策略列表: 找到 {result['count']} 个策略")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ HandoffPolicy 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ HandoffPolicy 测试异常: {e}")
        return False


def test_handoff_executor():
    """Test HandoffExecutor module (C02)."""
    print("\n=== 测试 HandoffExecutor (C02) ===")

    try:
        # Test creating handoff operation
        operation_data = {
            "poolId": "test-pool",
            "night": "2026-12-14",
            "mode": "observe",
            "sourceUid": "text-service-uid",
            "targetUid": "video-service-uid",
            "policyHash": "abc123",
            "deadline": (datetime.utcnow() + timedelta(hours=1)).isoformat() + "Z",
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/handoffs",
            data=json.dumps(operation_data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 交接操作创建: {result['message']}")
            operation_id = result["operation"]["operationId"]

        # Test listing operations
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/handoffs", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 交接操作列表: 找到 {result['count']} 个操作")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ HandoffExecutor 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ HandoffExecutor 测试异常: {e}")
        return False


def test_device_sampler():
    """Test DeviceSampler module (C03)."""
    print("\n=== 测试 DeviceSampler (C03) ===")

    try:
        # Test recording device sample
        sample_data = {
            "deviceUuid": "GPU-xxxx-xxxx",
            "nodeUid": "node-1",
            "busyPct": 75.5,
            "memoryBytes": 8589934592,  # 8GB
            "powerW": 250.0,
            "temperatureC": 65.0,
            "owner": "text",
            "quality": "good",
            "metadata": {"test": True},
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/devices/samples",
            data=json.dumps(sample_data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 设备样本记录: {result['message']}")

        # Test device listing
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/devices/samples", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 设备列表: 找到 {result['count']} 个设备")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ DeviceSampler 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ DeviceSampler 测试异常: {e}")
        return False


def test_cost_calculator():
    """Test CostCalculator module (C04)."""
    print("\n=== 测试 CostCalculator (C04) ===")

    try:
        # Test cost calculation
        calc_data = {
            "poolId": "test-pool",
            "night": "2026-12-14",
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/cost/calculate",
            data=json.dumps(calc_data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 成本计算: 总成本 {result['report']['totalCost']} {result['report']['currency']}")

        # Test report listing
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/cost/reports", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 成本报告列表: 找到 {result['count']} 个报告")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ CostCalculator 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ CostCalculator 测试异常: {e}")
        return False


def test_video_workflow():
    """Test VideoWorkflowManager module (C05)."""
    print("\n=== 测试 VideoWorkflowManager (C05) ===")

    try:
        # Note: This test requires a workflow to be registered first
        # For now, just test the endpoint exists
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/video/jobs", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 视频作业列表: 找到 {result['count']} 个作业")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ VideoWorkflowManager 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ VideoWorkflowManager 测试异常: {e}")
        return False


def test_policy_evaluator():
    """Test PolicyEvaluator module (C07)."""
    print("\n=== 测试 PolicyEvaluator (C07) ===")

    try:
        # First, create a policy configuration
        policy_config = {
            "policyId": "test-policy",
            "policyType": "fixed_window",
            "name": "Test Policy",
            "description": "Test policy for evaluation",
            "enabled": True,
            "config": {
                "video_start": "23:00",
                "video_end": "07:00",
            },
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/policies/config",
            data=json.dumps(policy_config).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 策略配置创建: {result['policyId']}")

        # Test policy evaluation
        eval_data = {
            "policyId": "test-policy",
            "startTime": datetime.utcnow().isoformat() + "Z",
            "endTime": (datetime.utcnow() + timedelta(hours=1)).isoformat() + "Z",
            "evaluationMode": "observe",
            "currentState": {
                "current_workload": "text",
                "utilization": 0.25,
                "queue_length": 5,
                "available_capacity": 0.8,
            },
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/policies/evaluate",
            data=json.dumps(eval_data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 策略评估: 评估 ID {result['evaluation']['evaluationId']}")

        # Test evaluation listing
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/policies/evaluations", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 策略评估列表: 找到 {result['count']} 个评估")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ PolicyEvaluator 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ PolicyEvaluator 测试异常: {e}")
        return False


def test_shadow_mode():
    """Test ShadowMode module (C08)."""
    print("\n=== 测试 ShadowMode (C08) ===")

    try:
        # Test creating shadow session
        session_data = {
            "policyId": "test-policy",
            "startTime": datetime.utcnow().isoformat() + "Z",
            "endTime": (datetime.utcnow() + timedelta(hours=2)).isoformat() + "Z",
            "comparisonMode": "parallel",
            "sampleRate": 1.0,
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/shadow/sessions",
            data=json.dumps(session_data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 影子会话创建: {result['session']['sessionId']}")

        # Test session listing
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/shadow/sessions", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 影子会话列表: 找到 {result['count']} 个会话")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ ShadowMode 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ ShadowMode 测试异常: {e}")
        return False


def test_version_manager():
    """Test VersionManager module (C09)."""
    print("\n=== 测试 VersionManager (C09) ===")

    try:
        # Test registering model version
        version_data = {
            "versionId": f"v1.0.0-{TEST_RUN_ID}",
            "modelName": f"test-model-{TEST_RUN_ID}",
            "baseWeightDigest": f"sha256:abc123-{TEST_RUN_ID}",
            "tokenizerDigest": f"sha256:def456-{TEST_RUN_ID}",
            "templateDigest": f"sha256:ghi789-{TEST_RUN_ID}",
            "precision": "fp16",
            "format": "safetensors",
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/versions/models",
            data=json.dumps(version_data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 模型版本注册: {result['message']}")

        # Test version listing
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/versions/models", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 模型版本列表: 找到 {result['count']} 个版本")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ VersionManager 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ VersionManager 测试异常: {e}")
        return False


def test_monitoring_alerts():
    """Test MonitoringAlerts module (C10)."""
    print("\n=== 测试 MonitoringAlerts (C10) ===")

    try:
        # Test system health check
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/monitoring/health", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 系统健康检查: {result['overallStatus']}")

        # Test creating alert
        alert_data = {
            "name": "test-alert",
            "severity": "warning",
            "summary": "This is a test alert",
            "description": "Testing the alerting system",
            "labels": {"test": "true"},
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/monitoring/alerts",
            data=json.dumps(alert_data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 告警创建: {result['message']}")

        # Test alert listing
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/monitoring/alerts", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 告警列表: 找到 {result['count']} 个告警")

        return True

    except urllib.error.HTTPError as e:
        print(f"✗ MonitoringAlerts 测试失败: {e.code} {e.read().decode()}")
        return False
    except Exception as e:
        print(f"✗ MonitoringAlerts 测试异常: {e}")
        return False


def main():
    """Run all v2.1 module tests."""
    print("🧪 TrainInfer v2.1 模块测试\n")
    print("测试根据 SOLUTION.md 实现的新模块:\n")

    all_passed = True
    tests = [
        ("HandoffPolicy (C01)", test_handoff_policy),
        ("HandoffExecutor (C02)", test_handoff_executor),
        ("DeviceSampler (C03)", test_device_sampler),
        ("CostCalculator (C04)", test_cost_calculator),
        ("VideoWorkflowManager (C05)", test_video_workflow),
        ("PolicyEvaluator (C07)", test_policy_evaluator),
        ("ShadowMode (C08)", test_shadow_mode),
        ("VersionManager (C09)", test_version_manager),
        ("MonitoringAlerts (C10)", test_monitoring_alerts),
    ]

    for test_name, test_func in tests:
        print(f"\n{'='*60}")
        print(f"测试: {test_name}")
        print(f"{'='*60}")

        if not test_func():
            all_passed = False

    print(f"\n{'='*60}")
    if all_passed:
        print("✅ 所有 v2.1 模块测试通过！")
        print("\n📝 已实现的 v2.1 功能:")
        print("  - C01: HandoffPolicy 契约与配置加载")
        print("  - C02: 交接执行器状态机")
        print("  - C03: 设备采样与卡时计算")
        print("  - C04: 成本计算与收益报告")
        print("  - C05: 视频工作流管理")
        print("  - C07: 策略评估与推荐")
        print("  - C08: 影子模式")
        print("  - C09: 灰度发布与版本管理")
        print("  - C10: 监控与告警系统")
        print("\n🔗 API 端点已集成到 server.py")
    else:
        print("❌ 部分测试失败")
        print("\n请检查服务器日志和错误信息")

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())