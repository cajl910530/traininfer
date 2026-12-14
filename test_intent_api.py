#!/usr/bin/env python3
"""Test intent inbox API without triggering actual handoffs.

These tests only touch the inbox API: submitting an intent never executes a
handoff (/run is separately gated behind TRAININFER_HANDOFF_EXECUTION), and
non-handoff intent types do not create handoff operations at all.
"""

import json
import urllib.error
import uuid
import urllib.request

BASE_URL = "http://127.0.0.1:8081"
ORIGIN = "http://127.0.0.1:8081"


def _post_intent(payload):
    """POST an intent; return (status_code, body_dict)."""
    req = urllib.request.Request(
        f"{BASE_URL}/api/intents",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "Origin": ORIGIN},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"{}")


def test_submit_intent():
    """A handoff intent is accepted, or rejected by the single-active-op guard."""
    status, body = _post_intent(
        {
            "tenant": "test-user",
            "pool": "test-intent-pool",
            "intent_type": "handoff",
            "target": "video",
            "metadata": {"reason": "测试意图提交", "test": True},
        }
    )
    if status == 201:
        assert body["operationId"]
        assert body["statusUrl"].startswith("/api/v2/handoffs/")
        print(f"意图提交成功: {body['id']} -> {body['operationId']}")
        return
    # 同一池当晚只允许一个活动交接操作，重复提交必须被明确拒绝而不是静默接受。
    assert status == 409, body
    assert "ACTIVE_OPERATION" in body["error"]["message"]


def test_query_intents():
    """The inbox list endpoint returns intents."""
    with urllib.request.urlopen(f"{BASE_URL}/api/intents?limit=10", timeout=5) as resp:
        result = json.loads(resp.read())
    print(f"查询成功，找到 {result['count']} 个意图")
    assert "intents" in result
    assert isinstance(result["count"], int)


def test_query_single_intent():
    """An intent that needs no handoff operation can be read back by id."""
    status, body = _post_intent(
        {
            "tenant": "test-user",
            "pool": "test-intent-pool",
            "intent_type": "scale",
            "target": "video",
        }
    )
    assert status == 201, body
    intent_id = body["id"]

    with urllib.request.urlopen(
        f"{BASE_URL}/api/intents/{intent_id}", timeout=5
    ) as resp:
        intent = json.loads(resp.read())
    assert intent["id"] == intent_id
    assert intent["intent_type"] == "scale"
    assert intent["target"] == "video"


def test_idempotency():
    """The same idempotency key twice returns the same intent id."""
    payload = {
        "tenant": "test-user",
        "pool": "test-idem-pool",
        "intent_type": "scale",
        "target": "video",
        "idempotency_key": f"test-idem-{uuid.uuid4().hex[:10]}",
    }
    first_status, first = _post_intent(payload)
    second_status, second = _post_intent(payload)
    assert first_status == 201, first
    assert second_status == 201, second
    assert first["id"] == second["id"]


def main():
    print("🧪 意图收件箱 API 测试\n")
    print("注意：这些测试不会触发实际的模型切换，只是测试 API 功能。\n")
    test_submit_intent()
    test_query_intents()
    test_query_single_intent()
    test_idempotency()
    print("\n✅ 所有测试完成！")
    print("  - 意图已提交到收件箱，但不会被自动处理")
    print("  - 需要 Go 协调器来消费这些意图并执行实际切换")


if __name__ == "__main__":
    main()
