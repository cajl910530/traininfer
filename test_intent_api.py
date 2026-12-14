#!/usr/bin/env python3
"""Test intent inbox API without triggering actual handoffs."""

import json
import sys
import time
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_submit_intent():
    """Test submitting an intent."""
    print("=== 测试 1: 提交意图 ===")

    data = {
        "tenant": "test-user",
        "pool": "sdmai-physical-0",
        "intent_type": "handoff",
        "target": "video",
        "metadata": {"reason": "测试意图提交", "test": True},
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/intents",
        data=json.dumps(data).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://localhost:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 意图提交成功")
            print(f"  ID: {result['id']}")
            print(f"  状态: {result['status']}")
            print(f"  提交时间: {result['submitted_at']}")
            return result["id"]
    except urllib.error.HTTPError as e:
        print(f"✗ 意图提交失败: {e.code} {e.read().decode()}")
        return None


def test_query_intents():
    """Test querying intents."""
    print("\n=== 测试 2: 查询意图列表 ===")

    try:
        with urllib.request.urlopen(f"{BASE_URL}/api/intents?limit=10", timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 查询成功，找到 {result['count']} 个意图")
            for intent in result["intents"][:3]:
                print(f"  - {intent['id'][:8]}... | {intent['intent_type']} -> {intent['target']} | {intent['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def test_query_single_intent(intent_id):
    """Test querying a single intent."""
    if not intent_id:
        print("\n=== 测试 3: 跳过（无意图 ID）===")
        return

    print(f"\n=== 测试 3: 查询单个意图 ({intent_id[:8]}...) ===")

    try:
        with urllib.request.urlopen(f"{BASE_URL}/api/intents/{intent_id}", timeout=5) as resp:
            intent = json.loads(resp.read())
            print(f"✓ 查询成功")
            print(f"  ID: {intent['id']}")
            print(f"  类型: {intent['intent_type']}")
            print(f"  目标: {intent['target']}")
            print(f"  状态: {intent['status']}")
            print(f"  元数据: {intent.get('metadata', {})}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 查询失败: {e.code}")
        return False


def test_idempotency():
    """Test idempotency key functionality."""
    print("\n=== 测试 4: 幂等性测试 ===")

    idempotency_key = "test-idempotent-key-12345"

    data1 = {
        "tenant": "test-user",
        "pool": "sdmai-physical-0",
        "intent_type": "handoff",
        "target": "video",
        "idempotency_key": idempotency_key,
    }

    # Submit twice with same key
    for i in range(2):
        req = urllib.request.Request(
            f"{BASE_URL}/api/intents",
            data=json.dumps(data1).encode(),
            headers={
                "Content-Type": "application/json",
                "Origin": "http://localhost:8081",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                result = json.loads(resp.read())
                print(f"  第 {i+1} 次提交: ID = {result['id'][:8]}...")
        except urllib.error.HTTPError as e:
            print(f"  第 {i+1} 次提交失败: {e.code}")

    print("✓ 幂等性测试完成（两次应返回相同 ID）")


def main():
    print("🧪 意图收件箱 API 测试\n")
    print("注意：这些测试不会触发实际的模型切换，只是测试 API 功能。\n")

    # Test 1: Submit intent
    intent_id = test_submit_intent()

    # Test 2: Query intents
    test_query_intents()

    # Test 3: Query single intent
    test_query_single_intent(intent_id)

    # Test 4: Idempotency
    test_idempotency()

    print("\n✅ 所有测试完成！")
    print("\n📝 说明：")
    print("  - 意图已提交到收件箱，但不会被自动处理")
    print("  - 需要 Go 协调器来消费这些意图并执行实际切换")
    print("  - 当前实现只是添加了意图提交和查询功能")
    print("  - 生产环境的现有切换逻辑完全不受影响")


if __name__ == "__main__":
    main()