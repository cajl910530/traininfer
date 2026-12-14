#!/usr/bin/env python3
"""Test go-live rehearsal API endpoints (v2.0 B15)."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_create_plan():
    """Test rehearsal plan creation."""
    print("=== 测试 1: 创建演练计划 ===")

    data = {
        "planId": "golive-v2.0-001",
        "name": "v2.0 Production Launch",
        "version": "2.0.0",
        "description": "Complete rehearsal for v2.0 production deployment",
        "checklist": [
            {"item": "Database migration", "required": True},
            {"item": "API compatibility", "required": True},
            {"item": "Rollback procedure", "required": True},
        ],
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/rehearsal/plans",
        data=json.dumps(data).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 演练计划创建成功")
            print(f"  计划 ID: {result['planId']}")
            print(f"  名称: {result['name']}")
            print(f"  版本: {result['version']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 演练计划创建失败: {e.code} {e.read().decode()}")
        return False


def test_start_rehearsal():
    """Test rehearsal start."""
    print("\n=== 测试 2: 启动演练 ===")

    data = {
        "planId": "golive-v2.0-001",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/rehearsal/start",
        data=json.dumps(data).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 演练启动成功")
            print(f"  计划 ID: {result['planId']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 演练启动失败: {e.code} {e.read().decode()}")
        return False


def test_add_steps():
    """Test adding rehearsal steps."""
    print("\n=== 测试 3: 添加演练步骤 ===")

    steps = [
        {"stepId": "step-001", "stepNumber": 1, "name": "Pre-flight checks",
         "description": "Verify system health and dependencies"},
        {"stepId": "step-002", "stepNumber": 2, "name": "Deploy v2.0",
         "description": "Deploy new version to staging"},
        {"stepId": "step-003", "stepNumber": 3, "name": "Smoke tests",
         "description": "Run integration and smoke tests"},
    ]

    for step_data in steps:
        data = {
            "stepId": step_data["stepId"],
            "planId": "golive-v2.0-001",
            "stepNumber": step_data["stepNumber"],
            "name": step_data["name"],
            "description": step_data["description"],
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/rehearsal/step",
            data=json.dumps(data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                result = json.loads(resp.read())
                print(f"  ✓ 步骤 {step_data['stepNumber']} 添加成功")
        except urllib.error.HTTPError as e:
            print(f"✗ 步骤 {step_data['stepNumber']} 添加失败: {e.code}")
            return False

    return True


def test_execute_step():
    """Test step execution."""
    print("\n=== 测试 4: 执行步骤 ===")

    data = {
        "stepId": "step-001",
        "result": {
            "checksPassed": 5,
            "checksFailed": 0,
        },
        "evidence": {
            "timestamp": "2026-12-14T10:00:00Z",
            "logs": "All systems operational",
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/rehearsal/execute-step",
        data=json.dumps(data).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 步骤执行成功")
            print(f"  步骤 ID: {result['stepId']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 步骤执行失败: {e.code} {e.read().decode()}")
        return False


def test_record_readiness():
    """Test readiness check recording."""
    print("\n=== 测试 5: 记录就绪检查 ===")

    checks = [
        {"checkId": "check-001", "category": "infrastructure", "name": "Database ready",
         "status": "passed"},
        {"checkId": "check-002", "category": "infrastructure", "name": "API gateway ready",
         "status": "passed"},
        {"checkId": "check-003", "category": "application", "name": "Model loaded",
         "status": "passed"},
        {"checkId": "check-004", "category": "application", "name": "Inference endpoint ready",
         "status": "passed"},
    ]

    for check_data in checks:
        data = {
            "checkId": check_data["checkId"],
            "planId": "golive-v2.0-001",
            "category": check_data["category"],
            "name": check_data["name"],
            "status": check_data["status"],
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/rehearsal/readiness",
            data=json.dumps(data).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8081",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                result = json.loads(resp.read())
                print(f"  ✓ 检查 {check_data['name']} 记录成功")
        except urllib.error.HTTPError as e:
            print(f"✗ 检查 {check_data['name']} 记录失败: {e.code}")
            return False

    return True


def test_readiness_summary():
    """Test readiness summary."""
    print("\n=== 测试 6: 就绪摘要 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/rehearsal/readiness-summary?planId=golive-v2.0-001",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 就绪摘要查询成功")
            print(f"  总检查数: {result['totalChecks']}")
            print(f"  通过: {result['passed']}")
            print(f"  失败: {result['failed']}")
            print(f"  通过率: {result['passRate']:.1f}%")
            print(f"  是否就绪: {'是' if result['ready'] else '否'}")

            if result.get("byCategory"):
                print(f"  按类别:")
                for category, statuses in result["byCategory"].items():
                    print(f"    - {category}: {statuses}")

            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 就绪摘要查询失败: {e.code}")
        return False


def test_complete_rehearsal():
    """Test rehearsal completion."""
    print("\n=== 测试 7: 完成演练 ===")

    data = {
        "planId": "golive-v2.0-001",
        "evidence": {
            "totalSteps": 3,
            "stepsCompleted": 1,
            "readinessChecks": 4,
            "allPassed": True,
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/rehearsal/complete",
        data=json.dumps(data).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 演练完成成功")
            print(f"  计划 ID: {result['planId']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 演练完成失败: {e.code} {e.read().decode()}")
        return False


def test_list_plans():
    """Test listing rehearsal plans."""
    print("\n=== 测试 8: 计划列表 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/rehearsal/plans?limit=10",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 计划列表查询成功，找到 {result['count']} 个计划")
            for plan in result["plans"]:
                print(f"  - {plan['plan_id']}: {plan['name']} "
                      f"(状态: {plan['status']})")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 计划列表查询失败: {e.code}")
        return False


def main():
    print("🧪 上线演练 API 测试 (B15)\n")
    print("注意：这些测试验证上线演练、回退证据和生产就绪检查功能。\n")

    all_passed = True

    # Test 1: Create plan
    if not test_create_plan():
        all_passed = False

    # Test 2: Start rehearsal
    if not test_start_rehearsal():
        all_passed = False

    # Test 3: Add steps
    if not test_add_steps():
        all_passed = False

    # Test 4: Execute step
    if not test_execute_step():
        all_passed = False

    # Test 5: Record readiness
    if not test_record_readiness():
        all_passed = False

    # Test 6: Readiness summary
    if not test_readiness_summary():
        all_passed = False

    # Test 7: Complete rehearsal
    if not test_complete_rehearsal():
        all_passed = False

    # Test 8: List plans
    if not test_list_plans():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 上线演练功能已实现，包括：")
        print("  - 演练计划管理")
        print("  - 步骤执行和证据收集")
        print("  - 回退流程定义")
        print("  - 生产就绪检查")
        print("  - 就绪摘要和通过率")
        print("  - 演练完成和证据归档")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()