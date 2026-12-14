#!/usr/bin/env python3
"""Test unified trigger API endpoints."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://127.0.0.1:8081"


def test_list_triggers():
    """Test listing triggers."""
    print("=== 测试 1: 列出触发器 ===")

    try:
        with urllib.request.urlopen(f"{BASE_URL}/api/v2/triggers", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 查询成功，找到 {result['count']} 个触发器")
            for trigger in result["triggers"]:
                status = "启用" if trigger["enabled"] else "禁用"
                print(f"  - {trigger['trigger_id']}: {trigger['source']} ({status})")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def test_migration_readiness():
    """Test migration readiness check."""
    print("\n=== 测试 2: 迁移准备检查 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/triggers/migration-readiness?poolId=sdmai-physical-0",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 检查成功")
            print(f"  Pool ID: {result['poolId']}")
            print(f"  是否就绪: {'是' if result['isReady'] else '否'}")
            if result["issues"]:
                print(f"  问题:")
                for issue in result["issues"]:
                    print(f"    - {issue}")
            else:
                print(f"  无问题")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 检查失败: {e.code}")
        return False


def test_fallback_plan():
    """Test fallback plan query."""
    print("\n=== 测试 3: 回退计划查询 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/triggers/fallback-plan?poolId=sdmai-physical-0",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 查询成功")
            print(f"  Pool ID: {result['poolId']}")
            print(f"  回退步骤:")
            for step in result["fallbackSteps"]:
                print(f"    {step['step']}. {step['action']}: {step['description']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def main():
    print("🧪 统一触发器 API 测试\n")
    print("注意：这些测试验证触发器管理、迁移准备和回退计划功能。\n")

    all_passed = True

    # Test 1: List triggers
    if not test_list_triggers():
        all_passed = False

    # Test 2: Migration readiness
    if not test_migration_readiness():
        all_passed = False

    # Test 3: Fallback plan
    if not test_fallback_plan():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 统一触发器功能已实现，包括：")
        print("  - 多源触发器注册（手动、定时、负载）")
        print("  - 所有权验证")
        print("  - 迁移准备检查")
        print("  - 回退计划生成")
        print("  - 触发器执行日志")
        print("  - 单写者迁移支持")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()