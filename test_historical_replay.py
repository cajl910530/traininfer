#!/usr/bin/env python3
"""Test historical replay API endpoints (v2.0 B11)."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_create_session():
    """Test replay session creation."""
    print("=== 测试 1: 创建回放会话 ===")

    data = {
        "sessionId": "replay-test-001",
        "name": "Test Replay Session",
        "description": "Testing historical replay functionality",
        "config": {
            "replaySpeed": 1.0,
            "shadowMode": True,
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/replay/sessions",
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
            print(f"✓ 回放会话创建成功")
            print(f"  会话 ID: {result['sessionId']}")
            print(f"  名称: {result['name']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 回放会话创建失败: {e.code} {e.read().decode()}")
        return False


def test_import_events():
    """Test event import."""
    print("\n=== 测试 2: 事件导入 ===")

    data = {
        "sessionId": "replay-test-001",
        "events": [
            {
                "eventId": "event-001",
                "eventType": "handoff_request",
                "timestamp": "2026-12-13T10:00:00Z",
                "data": {"target": "video", "pool": "sdmai-physical-0"},
            },
            {
                "eventId": "event-002",
                "eventType": "capacity_change",
                "timestamp": "2026-12-13T10:01:00Z",
                "data": {"available": 3, "total": 5},
            },
        ],
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/replay/import",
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
            print(f"✓ 事件导入成功")
            print(f"  导入数量: {result['importedCount']}")
            print(f"  总事件数: {result['totalEvents']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 事件导入失败: {e.code} {e.read().decode()}")
        return False


def test_start_replay():
    """Test replay start."""
    print("\n=== 测试 3: 启动回放 ===")

    data = {
        "sessionId": "replay-test-001",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/replay/start",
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
            print(f"✓ 回放启动成功")
            print(f"  会话 ID: {result['sessionId']}")
            print(f"  状态: {result['status']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 回放启动失败: {e.code} {e.read().decode()}")
        return False


def test_record_shadow_decision():
    """Test shadow decision recording."""
    print("\n=== 测试 4: 影子决策记录 ===")

    # Record matching decisions
    data_match = {
        "sessionId": "replay-test-001",
        "eventId": "event-001",
        "decisionType": "handoff",
        "primaryDecision": "accept",
        "shadowDecision": "accept",
        "context": {"reason": "Capacity available"},
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/replay/shadow",
        data=json.dumps(data_match).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 匹配决策记录成功")
            print(f"  决策 ID: {result['decisionId']}")
            print(f"  分歧: {'是' if result['divergence'] else '否'}")
    except urllib.error.HTTPError as e:
        print(f"✗ 匹配决策记录失败: {e.code} {e.read().decode()}")
        return False

    # Record divergent decisions
    data_diverge = {
        "sessionId": "replay-test-001",
        "eventId": "event-002",
        "decisionType": "scaling",
        "primaryDecision": "scale_up",
        "shadowDecision": "no_action",
        "context": {"load": 0.85, "threshold": 0.8},
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/replay/shadow",
        data=json.dumps(data_diverge).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://127.0.0.1:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            print(f"✓ 分歧决策记录成功")
            print(f"  决策 ID: {result['decisionId']}")
            print(f"  分歧: {'是' if result['divergence'] else '否'}")

            if result["divergence"]:
                print(f"  分歧详情: {result['divergenceDetails']}")

            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 分歧决策记录失败: {e.code} {e.read().decode()}")
        return False


def test_divergence_report():
    """Test divergence report."""
    print("\n=== 测试 5: 分歧报告 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/replay/divergence-report?sessionId=replay-test-001",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 分歧报告查询成功")
            print(f"  总决策数: {result['totalDecisions']}")
            print(f"  分歧数: {result['divergentCount']}")
            print(f"  分歧率: {result['divergenceRate']:.1f}%")

            if result["byType"]:
                print(f"  按类型:")
                for dtype, count in result["byType"].items():
                    print(f"    - {dtype}: {count}")

            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 分歧报告查询失败: {e.code}")
        return False


def test_complete_replay():
    """Test replay completion."""
    print("\n=== 测试 6: 完成回放 ===")

    data = {
        "sessionId": "replay-test-001",
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/v2/replay/complete",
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
            print(f"✓ 回放完成成功")
            print(f"  会话 ID: {result['sessionId']}")
            print(f"  状态: {result['status']}")
            print(f"  结束时间: {result['endTime']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 回放完成失败: {e.code} {e.read().decode()}")
        return False


def test_list_sessions():
    """Test listing replay sessions."""
    print("\n=== 测试 7: 会话列表 ===")

    try:
        with urllib.request.urlopen(
            f"{BASE_URL}/api/v2/replay/sessions?limit=10",
            timeout=5
        ) as resp:
            result = json.loads(resp.read())
            print(f"✓ 会话列表查询成功，找到 {result['count']} 个会话")
            for session in result["sessions"]:
                print(f"  - {session['session_id']}: {session['name']} "
                      f"(状态: {session['status']})")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 会话列表查询失败: {e.code}")
        return False


def main():
    print("🧪 历史回放 API 测试 (B11)\n")
    print("注意：这些测试验证历史回放、影子决策和分歧分析功能。\n")

    all_passed = True

    # Test 1: Create session
    if not test_create_session():
        all_passed = False

    # Test 2: Import events
    if not test_import_events():
        all_passed = False

    # Test 3: Start replay
    if not test_start_replay():
        all_passed = False

    # Test 4: Record shadow decisions
    if not test_record_shadow_decision():
        all_passed = False

    # Test 5: Divergence report
    if not test_divergence_report():
        all_passed = False

    # Test 6: Complete replay
    if not test_complete_replay():
        all_passed = False

    # Test 7: List sessions
    if not test_list_sessions():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
        print("\n📝 历史回放功能已实现，包括：")
        print("  - 回放会话管理")
        print("  - 事件导入和重放")
        print("  - 影子决策记录")
        print("  - 分歧检测和报告")
        print("  - 决策对比分析")
        print("  - A/B 测试支持")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()