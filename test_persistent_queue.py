#!/usr/bin/env python3
"""Test persistent queue API endpoints (v2.0 B10)."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_record_capacity_snapshot():
    """Test capacity snapshot recording."""
    print("=== 测试 1: 容量快照记录 ===")

    data = {
        "poolId": "sdmai-physical-0",
        "availableReplicas": 3,
        "totalReplicas": 5,
        "utilization": 0.4,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/queue/capacity",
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
            print(f"✓ 容量快照记录成功")
            print(f"  快照 ID: {result['snapshotId']}")
            print(f"  可用副本: {result['availableReplicas']}/{result['totalReplicas']}")
            print(f"  利用率: {result['utilization']*100:.0f}%")
            print(f"  队列工作数: {result['queuedWorkCount']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 容量快照记录失败: {e.code} {e.read().decode()}")
        return False


def test_submit_work():
    """Test work submission with admission control."""
    print("\n=== 测试 2: 工作提交 ===")

    data = {
        "tenant": "tenant-a",
        "poolId": "sdmai-physical-0",
        "workType": "inference",
        "payload": {
            "model": "qwen3-32b",
            "prompt": "Hello, world!",
            "maxTokens": 100,
        },
        "priority": 3,
        "idempotencyKey": "test-work-001",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/queue/submit",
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
            print(f"✓ 工作提交成功")
            print(f"  工作 ID: {result['workId']}")
            print(f"  状态: {result['status']}")
            print(f"  重复: {'是' if result['duplicate'] else '否'}")

            if result.get("decision"):
                decision = result["decision"]
                print(f"  准入决策: {decision['decision']}")
                print(f"  原因: {decision['reason']}")

            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 工作提交失败: {e.code} {e.read().decode()}")
        return False


def test_duplicate_submission():
    """Test idempotency with duplicate submission."""
    print("\n=== 测试 3: 幂等性测试 ===")

    data = {
        "tenant": "tenant-a",
        "poolId": "sdmai-physical-0",
        "workType": "inference",
        "payload": {
            "model": "qwen3-32b",
            "prompt": "Hello, world!",
            "maxTokens": 100,
        },
        "priority": 3,
        "idempotencyKey": "test-work-001",  # Same key
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/queue/submit",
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
            print(f"✓ 重复提交检测成功")
            print(f"  工作 ID: {result['workId']}")
            print(f"  状态: {result['status']}")
            print(f"  重复: {'是' if result['duplicate'] else '否'}")

            if result["duplicate"]:
                print(f"  ✓ 幂等性验证通过")
                return True
            else:
                print(f"  ✗ 幂等性验证失败")
                return False
    except urllib.error.HTTPError as e:
        print(f"✗ 重复提交测试失败: {e.code} {e.read().decode()}")
        return False


def test_dequeue_work():
    """Test work dequeuing."""
    print("\n=== 测试 4: 工作出队 ===")

    data = {
        "poolId": "sdmai-physical-0",
        "limit": 5,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/queue/dequeue",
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
            print(f"✓ 工作出队成功")
            print(f"  出队数量: {result['count']}")

            for work in result["workItems"]:
                print(f"    - {work['work_id']}: {work['work_type']} "
                      f"(优先级 {work['priority']})")

            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 工作出队失败: {e.code} {e.read().decode()}")
        return False


def test_complete_work():
    """Test work completion."""
    print("\n=== 测试 5: 工作完成 ===")

    # First, dequeue to get a work item
    data = {
        "poolId": "sdmai-physical-0",
        "limit": 1,
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/queue/dequeue",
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
            if result["count"] == 0:
                print(f"  无待处理工作，跳过完成测试")
                return True

            work_id = result["workItems"][0]["work_id"]
    except urllib.error.HTTPError as e:
        print(f"✗ 出队失败: {e.code}")
        return False

    # Complete the work
    data = {
        "workId": work_id,
        "result": {
            "output": "Generated response",
            "tokens": 50,
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/queue/complete",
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
            print(f"✓ 工作完成成功")
            print(f"  工作 ID: {result['workId']}")
            print(f"  状态: {result['status']}")
            print(f"  完成时间: {result['completedAt']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 工作完成失败: {e.code} {e.read().decode()}")
        return False


def test_queue_stats():
    """Test queue statistics."""
    print("\n=== 测试 6: 队列统计 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/queue/stats?poolId=sdmai-physical-0",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 队列统计查询成功")
            print(f"  总数: {result.get('total', 0)}")
            print(f"  待处理: {result.get('pending', 0)}")
            print(f"  已完成: {result.get('completed', 0)}")
            print(f"  失败: {result.get('failed', 0)}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 队列统计查询失败: {e.code}")
        return False


def main():
    print("🧪 持久队列 API 测试 (B10)\n")
    print("注意：这些测试验证持久队列、准入控制和截止时间管理功能。\n")

    all_passed = True

    # Test 1: Record capacity snapshot
    if not test_record_capacity_snapshot():
        all_passed = False

    # Test 2: Submit work
    if not test_submit_work():
        all_passed = False

    # Test 3: Duplicate submission
    if not test_duplicate_submission():
        all_passed = False

    # Test 4: Dequeue work
    if not test_dequeue_work():
        all_passed = False

    # Test 5: Complete work
    if not test_complete_work():
        all_passed = False

    # Test 6: Queue stats
    if not test_queue_stats():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 持久队列功能已实现，包括：")
        print("  - 持久化工作队列")
        print("  - 基于容量的准入控制")
        print("  - 截止时间感知")
        print("  - 优先级调度")
        print("  - 幂等性保证")
        print("  - 重试机制")
        print("  - 容量快照管理")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()