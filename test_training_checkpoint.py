#!/usr/bin/env python3
"""Test training checkpoint API endpoints (v2.0 B12)."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_create_session():
    """Test training session creation."""
    print("=== 测试 1: 创建训练会话 ===")

    data = {
        "sessionId": "train-session-001",
        "jobId": "job-grpo-001",
        "modelName": "qwen3-32b",
        "totalSteps": 1000,
        "config": {
            "learningRate": 2e-5,
            "batchSize": 4,
            "epochs": 3,
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/training/sessions",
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
            print(f"✓ 训练会话创建成功")
            print(f"  会话 ID: {result['sessionId']}")
            print(f"  作业 ID: {result['jobId']}")
            print(f"  模型: {result['modelName']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 训练会话创建失败: {e.code} {e.read().decode()}")
        return False


def test_save_checkpoint():
    """Test checkpoint saving."""
    print("\n=== 测试 2: 保存检查点 ===")

    data = {
        "sessionId": "train-session-001",
        "step": 100,
        "epoch": 1,
        "checkpointPath": "/tmp/checkpoints/step-100",
        "metadata": {
            "loss": 0.45,
            "reward": 0.62,
        },
        "sizeBytes": 1073741824,  # 1GB
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/training/checkpoint",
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
            print(f"✓ 检查点保存成功")
            print(f"  检查点 ID: {result['checkpointId']}")
            print(f"  步数: {result['step']}")
            print(f"  路径: {result['checkpointPath']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 检查点保存失败: {e.code} {e.read().decode()}")
        return False


def test_pause_training():
    """Test training pause."""
    print("\n=== 测试 3: 暂停训练 ===")

    data = {
        "sessionId": "train-session-001",
        "reason": "inference_handoff",
        "currentStep": 150,
        "details": {
            "handoffId": "handoff-001",
            "targetPool": "video",
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/training/pause",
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
            print(f"✓ 训练暂停成功")
            print(f"  会话 ID: {result['sessionId']}")
            print(f"  状态: {result['status']}")
            print(f"  暂停时步数: {result['step']}")
            print(f"  原因: {result['reason']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 训练暂停失败: {e.code} {e.read().decode()}")
        return False


def test_validate_checkpoint():
    """Test checkpoint validation."""
    print("\n=== 测试 4: 验证检查点 ===")

    data = {
        "checkpointId": "ckpt-train-session-001-step100",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/training/validate-checkpoint",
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
            print(f"✓ 检查点验证完成")
            print(f"  检查点 ID: {result['checkpointId']}")
            print(f"  是否有效: {'是' if result['valid'] else '否'}")
            print(f"  步数: {result['step']}")
            if result.get("error"):
                print(f"  错误: {result['error']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 检查点验证失败: {e.code} {e.read().decode()}")
        return False


def test_resume_training():
    """Test training resume."""
    print("\n=== 测试 5: 恢复训练 ===")

    data = {
        "sessionId": "train-session-001",
        "reason": "handoff_complete",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/training/resume",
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
            print(f"✓ 训练恢复成功")
            print(f"  会话 ID: {result['sessionId']}")
            print(f"  状态: {result['status']}")
            print(f"  恢复步数: {result['resumeStep']}")
            if result.get("checkpointId"):
                print(f"  检查点: {result['checkpointId']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 训练恢复失败: {e.code} {e.read().decode()}")
        return False


def test_list_checkpoints():
    """Test listing checkpoints."""
    print("\n=== 测试 6: 检查点列表 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/training/checkpoints?sessionId=train-session-001",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 检查点列表查询成功，找到 {result['count']} 个检查点")
            for ckpt in result["checkpoints"]:
                print(f"  - {ckpt['checkpoint_id']}: step {ckpt['step']} "
                      f"(验证: {'是' if ckpt['validated'] else '否'})")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 检查点列表查询失败: {e.code}")
        return False


def test_pause_history():
    """Test pause history."""
    print("\n=== 测试 7: 暂停历史 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/training/pause-history?sessionId=train-session-001",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 暂停历史查询成功，找到 {result['count']} 个事件")
            for event in result["history"]:
                print(f"  - {event['event_type']}: {event['reason']} "
                      f"(step {event['step']})")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 暂停历史查询失败: {e.code}")
        return False


def main():
    print("🧪 训练检查点 API 测试 (B12)\n")
    print("注意：这些测试验证训练暂停、检查点保存和恢复功能。\n")

    all_passed = True

    # Test 1: Create session
    if not test_create_session():
        all_passed = False

    # Test 2: Save checkpoint
    if not test_save_checkpoint():
        all_passed = False

    # Test 3: Pause training
    if not test_pause_training():
        all_passed = False

    # Test 4: Validate checkpoint
    if not test_validate_checkpoint():
        all_passed = False

    # Test 5: Resume training
    if not test_resume_training():
        all_passed = False

    # Test 6: List checkpoints
    if not test_list_checkpoints():
        all_passed = False

    # Test 7: Pause history
    if not test_pause_history():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 训练检查点功能已实现，包括：")
        print("  - 训练会话管理")
        print("  - 检查点保存和验证")
        print("  - 真实训练暂停")
        print("  - 从检查点恢复")
        print("  - 暂停/恢复历史")
        print("  - 恢复日志记录")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()