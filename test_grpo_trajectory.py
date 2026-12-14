#!/usr/bin/env python3
"""Test GRPO trajectory API endpoints (v2.0 B13)."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_create_run():
    """Test GRPO run creation."""
    print("=== 测试 1: 创建 GRPO 运行 ===")

    data = {
        "runId": "grpo-run-001",
        "sessionId": "train-session-001",
        "modelName": "qwen3-32b",
        "baseModelVersion": "qwen3-32b-base-v1",
        "trainingVersion": "grpo-v1",
        "totalSteps": 1000,
        "config": {
            "learningRate": 2e-5,
            "batchSize": 4,
            "klCoef": 0.1,
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/grpo/runs",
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
            print(f"✓ GRPO 运行创建成功")
            print(f"  运行 ID: {result['runId']}")
            print(f"  会话 ID: {result['sessionId']}")
            print(f"  模型: {result['modelName']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ GRPO 运行创建失败: {e.code} {e.read().decode()}")
        return False


def test_record_step():
    """Test trajectory step recording."""
    print("\n=== 测试 2: 记录训练步骤 ===")

    # Record multiple steps
    steps = [
        {"step": 1, "loss": 0.65, "reward": 0.45, "entropy": 1.2},
        {"step": 2, "loss": 0.58, "reward": 0.52, "entropy": 1.1},
        {"step": 3, "loss": 0.52, "reward": 0.58, "entropy": 1.0},
    ]

    for step_data in steps:
        data = {
            "runId": "grpo-run-001",
            "step": step_data["step"],
            "loss": step_data["loss"],
            "reward": step_data["reward"],
            "entropy": step_data["entropy"],
            "klDivergence": 0.05,
            "gradientNorm": 1.5,
            "learningRate": 2e-5,
            "batchSize": 4,
        }

        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/grpo/step",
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
                print(f"  ✓ 步骤 {step_data['step']} 记录成功")
        except urllib.error.HTTPError as e:
            print(f"✗ 步骤 {step_data['step']} 记录失败: {e.code}")
            return False

    return True


def test_record_version():
    """Test model version recording."""
    print("\n=== 测试 3: 记录模型版本 ===")

    data = {
        "versionId": "model-v1-step100",
        "runId": "grpo-run-001",
        "step": 100,
        "modelPath": "/tmp/models/grpo-step100",
        "baseModelVersion": "qwen3-32b-base-v1",
        "trainingVersion": "grpo-v1",
        "loraConfig": {
            "r": 8,
            "alpha": 16,
            "targetModules": ["q_proj", "v_proj"],
        },
        "merged": False,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/grpo/version",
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
            print(f"✓ 模型版本记录成功")
            print(f"  版本 ID: {result['versionId']}")
            print(f"  模型哈希: {result['modelHash']}")
            print(f"  已合并: {'是' if result['merged'] else '否'}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 模型版本记录失败: {e.code} {e.read().decode()}")
        return False


def test_check_consistency():
    """Test version consistency check."""
    print("\n=== 测试 4: 版本一致性检查 ===")

    data = {
        "versionId": "model-v1-step100",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/grpo/check-consistency",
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
            print(f"✓ 一致性检查完成")
            print(f"  版本 ID: {result['versionId']}")
            print(f"  是否一致: {'是' if result['consistent'] else '否'}")
            if result.get("issues"):
                print(f"  问题:")
                for issue in result["issues"]:
                    print(f"    - {issue}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 一致性检查失败: {e.code} {e.read().decode()}")
        return False


def test_check_alignment():
    """Test inference-training alignment check."""
    print("\n=== 测试 5: 训推对齐检查 ===")

    data = {
        "inferenceVersion": "model-v1-step100",
        "trainingVersion": "model-v1-step100",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/grpo/check-alignment",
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
            print(f"✓ 对齐检查完成")
            print(f"  推理版本: {result['inferenceVersion']}")
            print(f"  训练版本: {result['trainingVersion']}")
            print(f"  是否对齐: {'是' if result['aligned'] else '否'}")
            print(f"  漂移分数: {result['driftScore']:.2f}")
            if result.get("issues"):
                print(f"  问题:")
                for issue in result["issues"]:
                    print(f"    - {issue}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 对齐检查失败: {e.code} {e.read().decode()}")
        return False


def test_get_trajectory():
    """Test trajectory retrieval."""
    print("\n=== 测试 6: 轨迹查询 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/grpo/trajectory?runId=grpo-run-001",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 轨迹查询成功，找到 {result['count']} 个步骤")
            for step in result["trajectory"][:3]:  # Show first 3
                print(f"  - Step {step['step']}: loss={step['loss']:.3f}, "
                      f"reward={step['reward']:.3f}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 轨迹查询失败: {e.code}")
        return False


def test_list_runs():
    """Test listing GRPO runs."""
    print("\n=== 测试 7: 运行列表 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/grpo/runs?limit=10",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 运行列表查询成功，找到 {result['count']} 个运行")
            for run in result["runs"]:
                print(f"  - {run['run_id']}: {run['model_name']} "
                      f"(状态: {run['status']})")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 运行列表查询失败: {e.code}")
        return False


def main():
    print("🧪 GRPO 轨迹 API 测试 (B13)\n")
    print("注意：这些测试验证 GRPO 训练轨迹、版本一致性和训推对齐功能。\n")

    all_passed = True

    # Test 1: Create run
    if not test_create_run():
        all_passed = False

    # Test 2: Record steps
    if not test_record_step():
        all_passed = False

    # Test 3: Record version
    if not test_record_version():
        all_passed = False

    # Test 4: Check consistency
    if not test_check_consistency():
        all_passed = False

    # Test 5: Check alignment
    if not test_check_alignment():
        all_passed = False

    # Test 6: Get trajectory
    if not test_get_trajectory():
        all_passed = False

    # Test 7: List runs
    if not test_list_runs():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 GRPO 轨迹功能已实现，包括：")
        print("  - GRPO 训练运行管理")
        print("  - 轨迹步骤记录（loss/reward/entropy）")
        print("  - 模型版本跟踪")
        print("  - 版本一致性检查")
        print("  - 训推对齐验证")
        print("  - 漂移检测")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()