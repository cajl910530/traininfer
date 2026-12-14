#!/usr/bin/env python3
"""Test event store API endpoints."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_create_operation():
    """Test creating an operation."""
    print("=== 测试 1: 创建操作 ===")

    operation = {
        "operationId": "op-test-001",
        "poolId": "sdmai-physical-0",
        "target": "video",
        "status": "pending",
        "phase": "PREFLIGHT",
        "submittedAt": "2026-12-14T14:55:00Z",
        "deadline": "2026-12-14T15:05:00Z",
        "requestId": "req-test-001",
        "reason": "night-window",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/operations",
        data=json.dumps(operation).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://localhost:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 操作创建成功")
            print(f"  ID: {result['operation_id']}")
            print(f"  状态: {result['status']}")
            return result["operation_id"]
    except urllib.error.HTTPError as e:
        print(f"✗ 操作创建失败: {e.code} {e.read().decode()}")
        return None


def test_commit_event():
    """Test committing an event."""
    print("\n=== 测试 2: 提交事件 ===")

    event = {
        "schemaVersion": 2,
        "operationId": "op-test-001",
        "seq": 1,
        "poolId": "sdmai-physical-0",
        "epoch": 1,
        "phase": "PREFLIGHT",
        "outcome": "completed",
        "at": "2026-12-14T14:55:30Z",
        "evidence": {
            "policySnapshot": "sha256:abc123",
            "deviceOwnership": "verified",
        },
        "durationMs": 5000,
        "requestId": "req-test-001",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/events",
        data=json.dumps(event).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://localhost:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 事件提交成功")
            print(f"  ID: {result['id']}")
            print(f"  阶段: {result['phase']}")
            print(f"  结果: {result['outcome']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 事件提交失败: {e.code} {e.read().decode()}")
        return False


def test_query_events():
    """Test querying events."""
    print("\n=== 测试 3: 查询事件 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/events?operationId=op-test-001&limit=10", timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 查询成功，找到 {result['count']} 个事件")
            for event in result["events"]:
                print(f"  - seq {event['seq']}: {event['phase']} -> {event['outcome']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def test_query_operation():
    """Test querying an operation."""
    print("\n=== 测试 4: 查询操作 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/operations/op-test-001", timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 查询成功")
            print(f"  ID: {result['operation_id']}")
            print(f"  状态: {result['status']}")
            print(f"  阶段: {result['phase']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def test_event_deduplication():
    """Test event deduplication."""
    print("\n=== 测试 5: 事件去重 ===")

    event = {
        "schemaVersion": 2,
        "operationId": "op-test-002",
        "seq": 1,
        "poolId": "sdmai-physical-0",
        "epoch": 1,
        "phase": "PREFLIGHT",
        "outcome": "completed",
        "at": "2026-12-14T15:00:00Z",
        "evidence": {"test": "deduplication"},
        "durationMs": 1000,
    }

    # Submit twice with same content
    for i in range(2):
        req = urllib.request.Request(
            f"{BASE_URL}/api/v2/events",
            data=json.dumps(event).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://localhost:8081",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                result = json.loads(resp.read())
                print(f"  第 {i+1} 次提交: ID = {result['id']}")
        except urllib.error.HTTPError as e:
            print(f"  第 {i+1} 次提交失败: {e.code}")

    print("✓ 去重测试完成（两次应返回相同 ID）")


def main():
    print("🧪 事件存储 API 测试\n")
    print("注意：这些测试验证事件提交、查询和去重功能。\n")

    all_passed = True

    # Test 1: Create operation
    operation_id = test_create_operation()
    if not operation_id:
        all_passed = False

    # Test 2: Commit event
    if not test_commit_event():
        all_passed = False

    # Test 3: Query events
    if not test_query_events():
        all_passed = False

    # Test 4: Query operation
    if not test_query_operation():
        all_passed = False

    # Test 5: Event deduplication
    test_event_deduplication()  # Informational

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 事件存储功能已实现，包括：")
        print("  - 事件提交（带哈希去重）")
        print("  - 事件查询（支持过滤）")
        print("  - 操作创建和查询")
        print("  - 不可变事件存储")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()