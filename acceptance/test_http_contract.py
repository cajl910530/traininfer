"""Exercise the actual console handler over an in-memory HTTP transport."""

import io
import json
import socket
from datetime import datetime, timedelta, timezone
from http.client import HTTPResponse
from pathlib import Path
from types import SimpleNamespace

import pytest

HANDOFF = "/api/v2/handoffs"
SAMPLES = "/api/v2/devices/samples"


class Wire:
    def __init__(self, request):
        self.data = io.BytesIO(request)
        self.reply = bytearray()

    def makefile(self, *args):
        return self.data

    def sendall(self, data):
        self.reply.extend(data)


@pytest.fixture
def http(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "console"))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("TRAININFER_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("KUBECONFIG", str(tmp_path / "absent"))

    def offline(*args, **kwargs):
        raise AssertionError("No real network in the independent suite")

    monkeypatch.setattr(socket.socket, "connect", offline)
    import device_sampler
    import handoff_executor
    import handoff_policy
    import server

    monkeypatch.setattr(server, "DATA", tmp_path)
    monkeypatch.setattr(server, "STORE", None)
    monkeypatch.setattr(handoff_policy, "_policy_store", None)
    monkeypatch.setattr(handoff_executor, "_executor", None)
    monkeypatch.setattr(device_sampler, "_sampler", None)
    origin = "http://127.0.0.1:18081"
    monkeypatch.setattr(server, "ALLOWED_ORIGINS", {origin})

    def call(path, body=None, key=None):
        method = "GET" if body is None else "POST"
        payload = b"" if body is None else json.dumps(body).encode()
        header = (
            f"{method} {path} HTTP/1.0\r\nHost: 127.0.0.1:18081\r\nOrigin: {origin}\r\n"
            f"Content-Type: application/json\r\nContent-Length: {len(payload)}\r\n"
        )
        if key:
            header += f"Idempotency-Key: {key}\r\n"
        wire = Wire((header + "\r\n").encode() + payload)
        server.Handler(wire, ("127.0.0.1", 42000), SimpleNamespace(server_port=18081))
        with HTTPResponse(Wire(bytes(wire.reply))) as response:
            response.begin()
            return response.status, json.loads(response.read())

    return call


@pytest.fixture
def intent(http):
    policy = {
        "apiVersion": "traininfer.io/v2alpha1",
        "kind": "HandoffPolicy",
        "metadata": {"name": "test-day-night", "namespace": "gpu-lab"},
        "spec": {
            "poolRef": "test-pool",
            "mode": "observe",
            "timeZone": "Asia/Shanghai",
            "textRef": "text-service",
            "videoRef": "video-service",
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
    status, data = http("/api/v2/handoff-policies", policy, "policy-key")
    assert status == 201, data
    return {
        "poolId": "test-pool",
        "target": "video",
        "reason": "review",
        "expiresAt": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
    }


def test_identical_retry_has_one_traceable_operation(http, intent):
    status, accepted = http(HANDOFF, intent, "first")
    assert status == 202, accepted
    assert accepted["phase"] == "ACCEPTED"
    status, retry = http(HANDOFF, intent, "first")
    assert status == 202 and retry["operationId"] == accepted["operationId"]
    status, detail = http(accepted["statusUrl"])
    assert status == 200 and detail["operationId"] == accepted["operationId"]
    assert detail["phase"] != "SUCCEEDED", detail
    assert http(HANDOFF)[1]["count"] == 1


def test_opposite_target_cannot_replay_key(http, intent):
    assert http(HANDOFF, intent, "same")[0] == 202
    status, result = http(HANDOFF, dict(intent, target="text"), "same")
    assert status == 409, result
    assert result["error"]["code"] == "KEY_REUSED"
    assert http(HANDOFF)[1]["count"] == 1


@pytest.mark.parametrize(
    "change", [{"target": "invalid"}, {"expiresAt": "2000-01-01T00:00:00Z"}]
)
def test_invalid_intent_leaves_no_operation(http, intent, change):
    status, result = http(HANDOFF, {**intent, **change}, "bad")
    assert status in (400, 422), result
    assert http(HANDOFF)[1]["count"] == 0


def test_no_key_leaves_no_operation(http, intent):
    status, result = http(HANDOFF, intent)
    assert status == 400, result
    assert http(HANDOFF)[1]["count"] == 0


def test_sample_read_after_write(http):
    data = {
        "deviceUuid": "gpu-a",
        "nodeUid": "node-a",
        "busyPct": 0,
        "memoryBytes": 1234,
        "powerW": 80,
        "temperatureC": 40,
        "owner": "text",
    }
    status, created = http(SAMPLES, data, "sample-key")
    assert status == 201, created
    status, result = http(SAMPLES)
    assert status == 200 and "samples" in result, result
    assert any(
        s["deviceUuid"] == "gpu-a" and s["busyPct"] == 0 for s in result["samples"]
    )
