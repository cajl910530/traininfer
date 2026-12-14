#!/usr/bin/env python3
"""Test HandoffPolicy API endpoints."""

import json
import urllib.request
import urllib.error

BASE_URL = "http://localhost:8081"


def test_policy_validation():
    """Test policy validation endpoint."""
    print("=== 测试 1: 策略验证 API ===")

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
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/tidal/policy/validate",
        data=json.dumps(policy).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://localhost:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            if result["valid"]:
                print("✓ 策略验证通过")
                return True
            else:
                print(f"✗ 策略验证失败: {result['errors']}")
                return False
    except urllib.error.HTTPError as e:
        print(f"✗ 请求失败: {e.code} {e.read().decode()}")
        return False


def test_time_window():
    """Test time window calculation endpoint."""
    print("\n=== 测试 2: 时间窗口 API ===")

    policy = {
        "spec": {
            "timeZone": "Asia/Shanghai",
            "videoStart": "23:00",
            "videoAdmissionEnd": "07:40",
            "textReadyBy": "08:00",
        },
    }

    req = urllib.request.Request(
        f"{BASE_URL}/api/tidal/policy/time-window",
        data=json.dumps(policy).encode(),
        headers={
            "Content-Type": "application/json",
            "Origin": "http://localhost:8081",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.loads(resp.read())
            if "error" in result:
                print(f"✗ 计算失败: {result['error']}")
                return False

            window_type = "视频" if result["in_video_window"] else "文本"
            print(f"✓ 当前处于{window_type}窗口")
            print(f"  当前时间: {result['current_time']}")
            print(f"  下一边界: {result['next_boundary']}")
            return True
    except urllib.error.HTTPError as e:
        print(f"✗ 请求失败: {e.code} {e.read().decode()}")
        return False


def main():
    print("🧪 HandoffPolicy API 测试\n")
    print("注意：这些测试验证策略配置和时间窗口计算。\n")

    all_passed = True

    # Test 1: Policy validation
    if not test_policy_validation():
        all_passed = False

    # Test 2: Time window
    if not test_time_window():
        all_passed = False

    print("\n" + "=" * 50)
    if all_passed:
        print("✅ 所有 API 测试通过！")
    else:
        print("❌ 部分测试失败")

    return 0 if all_passed else 1


if __name__ == "__main__":
    main()