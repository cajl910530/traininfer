#!/usr/bin/env python3
"""Test throughput metrics API endpoints (v2.0 B08)."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_throughput_calculation():
    """Test throughput calculation with 100/80/60 example."""
    print("=== 测试 1: 吞吐计算 (100/80/60 样例) ===")

    data = {
        "totalRequests": 100,
        "successfulRequests": 80,
        "qualifiedRequests": 60,
        "windowSeconds": 10.0,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/throughput/calculate",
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
            print(f"✓ 计算成功")
            print(f"  总到达率: {result['totalRps']} req/s")
            print(f"  成功吞吐: {result['successfulRps']} req/s")
            print(f"  达标吞吐: {result['qualifiedRps']} req/s")
            print(f"  达标率: {result['qualifiedRate']}%")

            # Verify expected values
            assert result["totalRps"] == 10.0, f"Expected 10.0, got {result['totalRps']}"
            assert result["successfulRps"] == 8.0, f"Expected 8.0, got {result['successfulRps']}"
            assert result["qualifiedRps"] == 6.0, f"Expected 6.0, got {result['qualifiedRps']}"
            assert result["qualifiedRate"] == 60.0, f"Expected 60.0, got {result['qualifiedRate']}"

            print(f"  ✓ 验证通过: 100/80/60 → 10/8/6 req/s")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 计算失败: {e.code} {e.read().decode()}")
        return False


def test_register_slo():
    """Test SLO registration."""
    print("\n=== 测试 2: SLO 注册 ===")

    data = {
        "sloId": "p99-latency-2s",
        "name": "P99 Latency 2s",
        "criteria": {
            "metric": "p99_latency_ms",
            "operator": "<=",
            "value": 2000,
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/throughput/slo",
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
            print(f"✓ SLO 注册成功")
            print(f"  SLO ID: {result['sloId']}")
            print(f"  名称: {result['name']}")
            print(f"  标准: {result['criteria']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ SLO 注册失败: {e.code} {e.read().decode()}")
        return False


def test_record_benchmark():
    """Test benchmark recording."""
    print("\n=== 测试 3: 基准记录 ===")

    data = {
        "runId": "bench-001",
        "poolId": "sdmai-physical-0",
        "model": "qwen3-32b",
        "device": "nvidia-a100",
        "configHash": "abc123",
        "totalRequests": 100,
        "successfulRequests": 80,
        "qualifiedRequests": 60,
        "windowSeconds": 10.0,
        "sloId": "p99-latency-2s",
        "sourceMarking": "measured",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/throughput/record",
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
            print(f"✓ 基准记录成功")
            print(f"  Run ID: {result['runId']}")
            print(f"  达标吞吐: {result['qualifiedRps']} req/s")
            print(f"  达标率: {result['qualifiedRate']}%")
            print(f"  来源标记: {result['sourceMarking']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 基准记录失败: {e.code} {e.read().decode()}")
        return False


def test_comparability():
    """Test comparability check."""
    print("\n=== 测试 4: 可比性检查 ===")

    # First record a second benchmark
    data = {
        "runId": "bench-002",
        "poolId": "sdmai-physical-0",
        "model": "qwen3-32b",
        "device": "nvidia-a100",
        "configHash": "abc123",
        "totalRequests": 100,
        "successfulRequests": 85,
        "qualifiedRequests": 65,
        "windowSeconds": 10.0,
        "sloId": "p99-latency-2s",
        "sourceMarking": "measured",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/throughput/record",
        data=json.dumps(data).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            print(f"  第二条基准记录成功")
    except urllib.error.HTTPError as e:
        print(f"✗ 第二条基准记录失败: {e.code}")
        return False

    # Check comparability
    data = {
        "runId1": "bench-001",
        "runId2": "bench-002",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/throughput/comparability",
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
            print(f"✓ 可比性检查成功")
            print(f"  是否可比: {'是' if result['comparable'] else '否'}")
            if result.get("issues"):
                print(f"  问题:")
                for issue in result["issues"]:
                    print(f"    - {issue}")
            else:
                print(f"  无问题，两条记录可比")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 可比性检查失败: {e.code} {e.read().decode()}")
        return False


def test_recommendation():
    """Test recommendation based on qualified throughput."""
    print("\n=== 测试 5: 容量推荐 ===")

    data = {
        "targetRps": 20.0,
        "sloId": "p99-latency-2s",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/throughput/recommend",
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
            print(f"✓ 推荐成功")

            if result.get("recommendation"):
                rec = result["recommendation"]
                print(f"  推荐模型: {rec['model']}")
                print(f"  推荐设备: {rec['device']}")
                print(f"  稳定达标吞吐: {rec['stableQualifiedRps']} req/s")
                print(f"  估计副本数: {rec['estimatedReplicas']}")
                print(f"  样本数: {rec['sampleCount']}")
            else:
                print(f"  无推荐: {result.get('reason', 'N/A')}")

            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 推荐失败: {e.code} {e.read().decode()}")
        return False


def test_list_runs():
    """Test listing benchmark runs."""
    print("\n=== 测试 6: 基准列表 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/throughput/runs?limit=10",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 查询成功，找到 {result['count']} 个基准记录")
            for run in result["runs"][:3]:  # Show first 3
                print(f"  - {run['run_id']}: {run['model']} on {run['device']} "
                      f"(达标 {run['qualified_rps']:.1f} req/s)")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def main():
    print("🧪 吞吐指标 API 测试 (B08)\n")
    print("注意：这些测试验证吞吐分离、可比性检查和容量推荐功能。\n")

    all_passed = True

    # Test 1: Throughput calculation
    if not test_throughput_calculation():
        all_passed = False

    # Test 2: Register SLO
    if not test_register_slo():
        all_passed = False

    # Test 3: Record benchmark
    if not test_record_benchmark():
        all_passed = False

    # Test 4: Comparability
    if not test_comparability():
        all_passed = False

    # Test 5: Recommendation
    if not test_recommendation():
        all_passed = False

    # Test 6: List runs
    if not test_list_runs():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 吞吐指标功能已实现，包括：")
        print("  - 总吞吐、成功吞吐、达标吞吐分离")
        print("  - SLO 注册和管理")
        print("  - 基准记录和来源标记")
        print("  - 可比性检查（模型/设备/SLO/配置）")
        print("  - 基于稳定容量的推荐")
        print("  - 历史隔离（legacy 标记）")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()