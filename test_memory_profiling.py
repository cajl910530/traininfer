#!/usr/bin/env python3
"""Test memory profiling API endpoints (v2.0 B14)."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://127.0.0.1:8081"


def test_create_experiment():
    """Test experiment creation."""
    print("=== 测试 1: 创建对照实验 ===")

    data = {
        "experimentId": "memory-compare-001",
        "name": "Qwen3-32B Training vs Inference",
        "description": "Compare VRAM usage between GRPO training and vLLM inference",
        "config": {
            "model": "qwen3-32b",
            "device": "A100-80GB",
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/memory/experiments",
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
            print(f"✓ 实验创建成功")
            print(f"  实验 ID: {result['experimentId']}")
            print(f"  名称: {result['name']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 实验创建失败: {e.code} {e.read().decode()}")
        return False


def test_record_training_profile():
    """Test training memory profile recording."""
    print("\n=== 测试 2: 记录训练内存画像 ===")

    data = {
        "profileId": "profile-training-001",
        "experimentId": "memory-compare-001",
        "workloadType": "training",
        "modelName": "qwen3-32b",
        "deviceModel": "A100",
        "vramAllocatedMb": 65536.0,
        "vramReservedMb": 72000.0,
        "vramPeakMb": 75000.0,
        "cpuMemoryMb": 32768.0,
        "gpuUtilization": 0.85,
        "batchSize": 4,
        "sequenceLength": 2048,
        "metadata": {
            "optimizer": "adamw",
            "precision": "bf16",
            "gradientCheckpointing": True,
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/memory/profile",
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
            print(f"✓ 训练内存画像记录成功")
            print(f"  画像 ID: {result['profileId']}")
            print(f"  负载类型: {result['workloadType']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 训练内存画像记录失败: {e.code} {e.read().decode()}")
        return False


def test_record_inference_profile():
    """Test inference memory profile recording."""
    print("\n=== 测试 3: 记录推理内存画像 ===")

    data = {
        "profileId": "profile-inference-001",
        "experimentId": "memory-compare-001",
        "workloadType": "inference",
        "modelName": "qwen3-32b",
        "deviceModel": "A100",
        "vramAllocatedMb": 35000.0,
        "vramReservedMb": 40000.0,
        "vramPeakMb": 42000.0,
        "cpuMemoryMb": 16384.0,
        "gpuUtilization": 0.65,
        "batchSize": 16,
        "sequenceLength": 4096,
        "metadata": {
            "engine": "vLLM",
            "precision": "fp8",
            "tensorParallel": 1,
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/memory/profile",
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
            print(f"✓ 推理内存画像记录成功")
            print(f"  画像 ID: {result['profileId']}")
            print(f"  负载类型: {result['workloadType']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 推理内存画像记录失败: {e.code} {e.read().decode()}")
        return False


def test_record_memory_sample():
    """Test memory time series sample recording."""
    print("\n=== 测试 4: 记录内存样本 ===")

    # Record multiple samples
    samples = [
        {"sampleId": "sample-001", "vramMb": 70000.0, "gpuUtil": 0.80},
        {"sampleId": "sample-002", "vramMb": 72000.0, "gpuUtil": 0.85},
        {"sampleId": "sample-003", "vramMb": 75000.0, "gpuUtil": 0.90},
    ]

    for sample_data in samples:
        data = {
            "sampleId": sample_data["sampleId"],
            "profileId": "profile-training-001",
            "vramMb": sample_data["vramMb"],
            "gpuUtil": sample_data["gpuUtil"],
            "cpuMb": 32000.0,
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/memory/sample",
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
                print(f"  ✓ 样本 {sample_data['sampleId']} 记录成功")
        except urllib.error.HTTPError as e:
            print(f"✗ 样本 {sample_data['sampleId']} 记录失败: {e.code}")
            return False

    return True


def test_compare_workloads():
    """Test workload comparison."""
    print("\n=== 测试 5: 负载对比 ===")

    data = {
        "experimentId": "memory-compare-001",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/memory/compare",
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
            print(f"✓ 负载对比成功")

            if result.get("training") and result.get("inference"):
                print(f"  训练 VRAM 峰值: {result['training']['vramPeakMb']:.0f} MB")
                print(f"  推理 VRAM 峰值: {result['inference']['vramPeakMb']:.0f} MB")

                if result.get("differences"):
                    diff = result["differences"]
                    print(f"  VRAM 差异: {diff['vramPeakDiffMb']:.0f} MB")
                    print(f"  VRAM 比例: {diff['vramPeakRatio']:.2f}x")
                    print(f"  训练使用更多: {'是' if diff['trainingUsesMoreVram'] else '否'}")

                if result.get("recommendations"):
                    print(f"  优化建议: {len(result['recommendations'])} 条")
                    for rec in result["recommendations"][:2]:
                        print(f"    - [{rec['priority']}] {rec['title']}")

            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 负载对比失败: {e.code} {e.read().decode()}")
        return False


def test_get_time_series():
    """Test memory time series retrieval."""
    print("\n=== 测试 6: 时间序列查询 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/memory/time-series?profileId=profile-training-001&limit=10",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 时间序列查询成功，找到 {result['count']} 个样本")
            for sample in result["samples"][:3]:
                print(f"  - VRAM: {sample['vram_mb']:.0f} MB, "
                      f"GPU: {sample['gpu_util']*100:.0f}%")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 时间序列查询失败: {e.code}")
        return False


def test_complete_experiment():
    """Test experiment completion."""
    print("\n=== 测试 7: 完成实验 ===")

    data = {
        "experimentId": "memory-compare-001",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/memory/complete",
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
            print(f"✓ 实验完成成功")
            print(f"  实验 ID: {result['experimentId']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 实验完成失败: {e.code} {e.read().decode()}")
        return False


def main():
    print("🧪 内存画像 API 测试 (B14)\n")
    print("注意：这些测试验证显存画像、训推对比和优化建议功能。\n")

    all_passed = True

    # Test 1: Create experiment
    if not test_create_experiment():
        all_passed = False

    # Test 2: Record training profile
    if not test_record_training_profile():
        all_passed = False

    # Test 3: Record inference profile
    if not test_record_inference_profile():
        all_passed = False

    # Test 4: Record memory samples
    if not test_record_memory_sample():
        all_passed = False

    # Test 5: Compare workloads
    if not test_compare_workloads():
        all_passed = False

    # Test 6: Get time series
    if not test_get_time_series():
        all_passed = False

    # Test 7: Complete experiment
    if not test_complete_experiment():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 内存画像功能已实现，包括：")
        print("  - 对照实验管理")
        print("  - 训练/推理内存画像")
        print("  - 显存时间序列")
        print("  - 负载对比分析")
        print("  - 优化建议生成")
        print("  - GPU 利用率追踪")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()