#!/usr/bin/env python3
"""Test device profiling API endpoints (v2.0 B09)."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://127.0.0.1:8081"


def test_register_device_profile():
    """Test device profile registration."""
    print("=== 测试 1: 设备画像注册 ===")

    # Register NVIDIA device
    data_nvidia = {
        "profileId": "a100-80gb",
        "deviceModel": "A100",
        "vendor": "NVIDIA",
        "vramGb": 80.0,
        "computeCapability": "8.0",
        "peakRps": 15.0,
        "qualifiedRps": 12.0,
        "latencyP50Ms": 150.0,
        "latencyP99Ms": 500.0,
        "powerWatts": 400.0,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/profiling/register",
        data=json.dumps(data_nvidia).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ NVIDIA 设备注册成功")
            print(f"  画像 ID: {result['profileId']}")
            print(f"  设备型号: {result['deviceModel']}")
            print(f"  归一化评分: {result['normalizedScore']:.1f}/10")
    except urllib.error.HTTPError as e:
        print(f"✗ NVIDIA 设备注册失败: {e.code} {e.read().decode()}")
        return False

    # Register Hygon device
    data_hygon = {
        "profileId": "hygon-z100",
        "deviceModel": "Z100",
        "vendor": "Hygon",
        "vramGb": 32.0,
        "peakRps": 8.0,
        "qualifiedRps": 6.0,
        "latencyP50Ms": 200.0,
        "latencyP99Ms": 800.0,
        "powerWatts": 300.0,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/profiling/register",
        data=json.dumps(data_hygon).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ Hygon 设备注册成功")
            print(f"  画像 ID: {result['profileId']}")
            print(f"  设备型号: {result['deviceModel']}")
            print(f"  归一化评分: {result['normalizedScore']:.1f}/10")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ Hygon 设备注册失败: {e.code} {e.read().decode()}")
        return False


def test_record_baseline():
    """Test performance baseline recording."""
    print("\n=== 测试 2: 性能基线记录 ===")

    data = {
        "baselineId": "baseline-qwen3-a100",
        "model": "qwen3-32b",
        "deviceModel": "A100",
        "configHash": "config-v1",
        "qualifiedRps": 12.0,
        "sampleCount": 5,
        "confidenceInterval": 0.8,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/profiling/baseline",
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
            print(f"✓ 基线记录成功")
            print(f"  基线 ID: {result['baselineId']}")
            print(f"  模型: {result['model']}")
            print(f"  设备: {result['deviceModel']}")
            print(f"  达标吞吐: {result['qualifiedRps']} req/s")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 基线记录失败: {e.code} {e.read().decode()}")
        return False


def test_capacity_recommendation():
    """Test capacity recommendation."""
    print("\n=== 测试 3: 容量推荐 ===")

    data = {
        "targetRps": 30.0,
        "model": "qwen3-32b",
        "devicePool": ["A100", "Z100"],
        "reserveRatio": 0.7,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/profiling/recommend",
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
            print(f"✓ 容量推荐成功")

            if result.get("recommendedDevices"):
                print(f"  推荐设备: {', '.join(result['recommendedDevices'])}")
                print(f"  估计副本数: {result['estimatedReplicas']}")
                print(f"  置信度: {result['confidence']*100:.0f}%")
                print(f"  推理: {result['reasoning']}")

                if result.get("alternatives"):
                    print(f"  备选方案: {len(result['alternatives'])} 个")
            else:
                print(f"  无推荐: {result.get('reason', 'N/A')}")

            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 容量推荐失败: {e.code} {e.read().decode()}")
        return False


def test_device_comparison():
    """Test device comparison."""
    print("\n=== 测试 4: 设备对比 ===")

    data = {
        "model": "qwen3-32b",
        "deviceModels": ["A100", "Z100"],
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/profiling/compare",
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
            print(f"✓ 设备对比成功")
            print(f"  模型: {result['model']}")
            print(f"  对比设备数: {result['count']}")

            for comp in result["comparisons"]:
                print(f"    - {comp['deviceModel']} ({comp['vendor']}): "
                      f"评分 {comp['normalizedScore']:.1f}/10, "
                      f"达标 {comp['qualifiedRps']} req/s")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 设备对比失败: {e.code} {e.read().decode()}")
        return False


def test_list_profiles():
    """Test listing device profiles."""
    print("\n=== 测试 5: 设备画像列表 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/profiling/devices?limit=10",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 查询成功，找到 {result['count']} 个设备画像")
            for profile in result["profiles"]:
                print(f"  - {profile['profile_id']}: {profile['device_model']} "
                      f"({profile['vendor']}) 评分 {profile['normalized_score']:.1f}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def main():
    print("🧪 设备画像 API 测试 (B09)\n")
    print("注意：这些测试验证异构设备画像、性能基线和容量推荐功能。\n")

    all_passed = True

    # Test 1: Register device profiles
    if not test_register_device_profile():
        all_passed = False

    # Test 2: Record baseline
    if not test_record_baseline():
        all_passed = False

    # Test 3: Capacity recommendation
    if not test_capacity_recommendation():
        all_passed = False

    # Test 4: Device comparison
    if not test_device_comparison():
        all_passed = False

    # Test 5: List profiles
    if not test_list_profiles():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 设备画像功能已实现，包括：")
        print("  - 异构设备画像（NVIDIA/Hygon）")
        print("  - 归一化性能评分")
        print("  - 性能基线记录")
        print("  - 容量推荐（带置信度）")
        print("  - 设备对比分析")
        print("  - 混合设备池支持")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()