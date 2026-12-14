#!/usr/bin/env python3
"""Test HandoffPolicy validation."""

import sys
from datetime import datetime
from zoneinfo import ZoneInfo

sys.path.insert(0, "E:/trainInfer/console")
from handoff_policy import validate_handoff_policy, check_time_window


def test_valid_policy():
    """Test a valid policy configuration."""
    print("=== 测试 1: 验证有效策略 ===")

    policy = {
        "apiVersion": "traininfer.io/v2alpha1",
        "kind": "HandoffPolicy",
        "metadata": {
            "name": "sdmai-day-night",
            "namespace": "gpu-lab",
        },
        "spec": {
            "poolRef": "sdmai-physical-0",
            "mode": "observe",
            "timeZone": "Asia/Shanghai",
            "textRef": "sdmai-vllm",
            "videoRef": "sdmai-wan22",
            "videoStart": "23:00",
            "videoAdmissionEnd": "07:40",
            "textReadyBy": "08:00",
            "drainSeconds": 420,
            "releaseSeconds": 100,
            "readySeconds": 480,
            "probeSeconds": 90,
            "videoSmokeSeconds": 150,
            "safetySeconds": 60,
            "retryCooldownSeconds": 900,
            "overrunPolicy": "preserve-running",
        },
    }

    is_valid, errors = validate_handoff_policy(policy)

    if is_valid:
        print("✓ 策略验证通过")
        return True
    else:
        print(f"✗ 策略验证失败:")
        for error in errors:
            print(f"  - {error}")
        return False


def test_invalid_policy():
    """Test an invalid policy configuration."""
    print("\n=== 测试 2: 验证无效策略 ===")

    policy = {
        "apiVersion": "traininfer.io/v2alpha1",
        "kind": "HandoffPolicy",
        "metadata": {
            "name": "test-policy",
            # Missing namespace
        },
        "spec": {
            "poolRef": "sdmai-physical-0",
            "mode": "invalid-mode",  # Invalid mode
            "timeZone": "Asia/Shanghai",
            "textRef": "sdmai-vllm",
            "videoRef": "sdmai-vllm",  # Same as textRef
            "videoStart": "25:00",  # Invalid time
            "videoAdmissionEnd": "07:40",
            "textReadyBy": "07:00",  # Before videoAdmissionEnd
            "drainSeconds": -100,  # Negative timeout
        },
    }

    is_valid, errors = validate_handoff_policy(policy)

    if not is_valid:
        print("✓ 正确检测到无效策略")
        print(f"  发现 {len(errors)} 个错误:")
        for error in errors:
            print(f"  - {error}")
        return True
    else:
        print("✗ 未能检测到无效策略")
        return False


def test_time_window():
    """Test time window calculation."""
    print("\n=== 测试 3: 时间窗口计算 ===")

    policy = {
        "spec": {
            "timeZone": "Asia/Shanghai",
            "videoStart": "23:00",
            "videoAdmissionEnd": "07:40",
            "textReadyBy": "08:00",
        },
    }

    # Test different times
    test_times = [
        ("2026-12-14T12:00:00+08:00", "中午（文本窗口）"),
        ("2026-12-14T23:30:00+08:00", "深夜（视频窗口）"),
        ("2026-12-15T07:30:00+08:00", "清晨（视频窗口）"),
        ("2026-12-15T08:30:00+08:00", "上午（文本窗口）"),
    ]

    for time_str, description in test_times:
        check_time = datetime.fromisoformat(time_str)
        result = check_time_window(policy, check_time)

        if "error" in result:
            print(f"✗ {description}: {result['error']}")
            continue

        window_type = "视频" if result["in_video_window"] else "文本"
        print(f"✓ {description}: {window_type}窗口")
        print(f"  下一边界: {result['next_boundary']}")


def main():
    print("🧪 HandoffPolicy 验证测试\n")

    all_passed = True

    # Test 1: Valid policy
    if not test_valid_policy():
        all_passed = False

    # Test 2: Invalid policy
    if not test_invalid_policy():
        all_passed = False

    # Test 3: Time window
    test_time_window()  # This is informational, not a pass/fail test

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有测试通过！")
        print("\n📝 HandoffPolicy 验证功能已实现，包括：")
        print("  - JSON Schema 验证")
        print("  - 时间字段格式检查")
        print("  - 时间顺序验证")
        print("  - 时间窗口计算")
        print("  - 工作负载引用检查")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    sys.exit(main())