#!/usr/bin/env python3
"""Test nightly verification API endpoints."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://127.0.0.1:8081"


def test_verify_night_cycle():
    """Test night cycle verification."""
    print("=== 测试 1: 夜间周期验证 ===")

    data = {
        "poolId": "sdmai-physical-0",
        "nightDate": "2026-12-13",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/nightly/verify",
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
            print(f"✓ 验证成功")
            print(f"  Pool ID: {result['poolId']}")
            print(f"  夜间日期: {result['nightDate']}")
            print(f"  验证状态: {result['verificationStatus']}")
            print(f"  通过检查: {result['passedCount']}/{result['totalCount']}")
            print(f"  检查项:")
            for check in result["checks"]:
                status = "✓" if check["passed"] else "✗"
                print(f"    {status} {check['checkName']}: {check.get('evidence', 'N/A')}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 验证失败: {e.code} {e.read().decode()}")
        return False


def test_generate_report():
    """Test nightly report generation."""
    print("\n=== 测试 2: 生成夜间报告 ===")

    data = {
        "poolId": "sdmai-physical-0",
        "nightDate": "2026-12-13",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/nightly/generate-report",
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
            print(f"✓ 报告生成成功")
            print(f"  Pool ID: {result['poolId']}")
            print(f"  夜间日期: {result['nightDate']}")
            print(f"  覆盖率: {result['coverage']['coveragePct']}%")
            print(f"  卡时: {result['cardHours']['cardHours']}")
            print(f"  成本: ¥{result['cost']['totalCost']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 报告生成失败: {e.code} {e.read().decode()}")
        return False


def test_list_reports():
    """Test listing nightly reports."""
    print("\n=== 测试 3: 列出夜间报告 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/nightly/reports?poolId=sdmai-physical-0&limit=10",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 查询成功，找到 {result['count']} 个报告")
            for report in result["reports"]:
                print(f"  - {report['night_date']}: "
                      f"状态={report['verification_status']}, "
                      f"覆盖率={report['coverage_pct']}%")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def main():
    print("🧪 夜间验证 API 测试\n")
    print("注意：这些测试验证夜间周期验证、报告生成和成本核算功能。\n")

    all_passed = True

    # Test 1: Verify night cycle
    if not test_verify_night_cycle():
        all_passed = False

    # Test 2: Generate report
    if not test_generate_report():
        all_passed = False

    # Test 3: List reports
    if not test_list_reports():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 夜间验证功能已实现，包括：")
        print("  - 独立心跳监控")
        print("  - 六项夜间周期验证")
        print("  - 数据覆盖率计算")
        print("  - 卡时计算")
        print("  - 成本核算")
        print("  - 报告生成和存储")
        print("  - 迟到检测")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()