"""E2E tests for capacity records: CRUD, validation, staleness, permissions."""

import json
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "console"))

ADMIN_TOKEN = "capacity-admin-token"
VIEWER_TOKEN = "capacity-viewer-token"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _start_console(tmp_path, *extra_args):
    cmd = [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)]
    cmd.extend(extra_args)
    process = subprocess.Popen(
        cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True
    )
    base = process.stdout.readline().strip()
    assert base.startswith("http://127.0.0.1:"), (
        f"Console did not report an address: {base!r}"
    )
    return process, base


def _request(base, path, method="GET", body=None, token=None, origin=None):
    """Return (status, parsed_body)."""
    data = json.dumps(body).encode() if body is not None else None
    headers = {}
    if origin is not None:
        headers["Origin"] = origin
    if body is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(base + path, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=10) as response:
            payload = response.read()
            return response.status, (json.loads(payload.decode()) if payload else None)
    except HTTPError as error:
        payload = error.read()
        return error.code, (json.loads(payload.decode()) if payload else None)


def _benchmark_result(**overrides):
    """A realistic benchmark result dict (mirrors console/benchmark.py output)."""
    base = {
        "runId": "ab" * 16,
        "concurrency": 8,
        "requests": 20,
        "succeeded": 20,
        "failed": 0,
        "cancelled": 0,
        "dropped": 0,
        "targetRps": 5.0,
        "requestsPerSecond": 4.8,
        "sloGoodputRps": 4.5,
        "ttftLimitMs": 2000,
        "withinSlo": 18,
        "sloPassRate": 0.9,
        "ttftMs": {"p50": 120.0, "p95": 900.0, "p99": 1500.0},
        "latencyMs": {"p50": 450.0, "p95": 2100.0, "p99": 3400.0},
    }
    base.update(overrides)
    return base


def _create_payload(**overrides):
    payload = {
        "benchmark": _benchmark_result(),
        "model_version": "qwen3-30b-v1",
        "device": "A100-80G",
        "image_digest": "vllm@sha256:" + "c" * 64,
        "request_set": "sha256:" + "d" * 64,
    }
    payload.update(overrides)
    return payload


# ---------------------------------------------------------------------------
# 数据结构：validate / is_stale
# ---------------------------------------------------------------------------
def test_validate_rejects_missing_required_fields():
    from capacity import CapacityRecord, validate

    # Fully missing record -> many errors.
    errors = validate(CapacityRecord())
    assert errors, "empty record must fail validation"
    assert any("model_version" in e for e in errors)
    assert any("max_concurrency" in e for e in errors)


def test_validate_accepts_well_formed_record():
    from capacity import CapacityRecord, validate

    record = CapacityRecord(
        id="a" * 12,
        model_version="m1",
        device="A100-80G",
        image_digest="vllm@sha256:" + "c" * 64,
        request_set="rs-1",
        max_concurrency=8,
        target_rps=5.0,
        qualified_rps=4.5,
        ttft_p50_ms=120.0,
        ttft_p95_ms=900.0,
        ttft_p99_ms=1500.0,
        latency_p50_ms=450.0,
        latency_p95_ms=2100.0,
        latency_p99_ms=3400.0,
        error_rate=0.0,
        slo_ttft_limit_ms=2000.0,
        slo_pass_rate=0.9,
        benchmark_run_id="b" * 32,
        created_at="2026-01-01T00:00:00Z",
    )
    assert validate(record) == []


def test_validate_rejects_bad_types_and_ranges():
    from capacity import CapacityRecord, validate

    # error_rate out of [0,1]
    record = CapacityRecord(
        id="a" * 12,
        model_version="m1",
        device="d",
        image_digest="i",
        request_set="r",
        max_concurrency=1,
        qualified_rps=1.0,
        error_rate=1.5,
        benchmark_run_id="b",
        created_at="2026-01-01T00:00:00Z",
    )
    errors = validate(record)
    assert any("error_rate" in e for e in errors)

    # max_concurrency not a positive int
    record2 = CapacityRecord(
        id="a" * 12,
        model_version="m1",
        device="d",
        image_digest="i",
        request_set="r",
        max_concurrency=0,
        qualified_rps=1.0,
        benchmark_run_id="b",
        created_at="2026-01-01T00:00:00Z",
    )
    assert any("max_concurrency" in e for e in validate(record2))


def test_is_stale_by_model_device_and_params():
    from capacity import CapacityRecord, is_stale

    record = CapacityRecord(
        id="a" * 12,
        model_version="m1",
        device="A100-80G",
        image_digest="i",
        request_set="r",
        max_concurrency=8,
        qualified_rps=4.0,
        benchmark_run_id="b",
        created_at="2026-01-01T00:00:00Z",
        metadata={"params": {"maxTokens": 512, "tensorParallel": 2}},
    )
    # Same identity -> not stale.
    assert (
        is_stale(record, "m1", "A100-80G", {"maxTokens": 512, "tensorParallel": 2})
        is False
    )
    # Model version changed -> stale.
    assert is_stale(record, "m2", "A100-80G", None) is True
    # Device changed -> stale.
    assert is_stale(record, "m1", "H100", None) is True
    # A param changed -> stale.
    assert (
        is_stale(record, "m1", "A100-80G", {"maxTokens": 1024, "tensorParallel": 2})
        is True
    )
    # Partial param match still stale on the one that differs.
    assert is_stale(record, "m1", "A100-80G", {"maxTokens": 512}) is False


# ---------------------------------------------------------------------------
# CRUD：创建 / 查询 / 过滤 / 删除
# ---------------------------------------------------------------------------
def test_capacity_create_get_list(tmp_path):
    server, base = _start_console(tmp_path)
    try:
        status, body = _request(
            base, "/api/capacity", "POST", _create_payload(), origin=base
        )
        assert status == 201, body
        record = body
        assert len(record["id"]) == 12
        assert record["model_version"] == "qwen3-30b-v1"
        assert record["device"] == "A100-80G"
        assert record["qualified_rps"] == 4.5
        assert record["ttft_p99_ms"] == 1500.0
        assert record["latency_p95_ms"] == 2100.0
        assert record["error_rate"] == 0.0
        assert record["slo_pass_rate"] == 0.9
        assert record["benchmark_run_id"] == "ab" * 16
        assert record["created_at"]

        # 查询单条
        status, got = _request(base, f"/api/capacity/{record['id']}")
        assert status == 200
        assert got["id"] == record["id"]

        # 列表
        status, listing = _request(base, "/api/capacity")
        assert status == 200
        assert listing["total"] == 1
        assert listing["items"][0]["id"] == record["id"]
    finally:
        server.terminate()


def test_capacity_filter_and_pagination(tmp_path):
    server, base = _start_console(tmp_path)
    try:
        for model, device in (
            ("m-a", "A100-80G"),
            ("m-a", "H100"),
            ("m-b", "A100-80G"),
        ):
            status, _ = _request(
                base,
                "/api/capacity",
                "POST",
                _create_payload(model_version=model, device=device),
                origin=base,
            )
            assert status == 201

        # 按 model_version 过滤
        status, listing = _request(base, "/api/capacity?model_version=m-a")
        assert status == 200
        assert listing["total"] == 2
        assert all(item["model_version"] == "m-a" for item in listing["items"])

        # 组合过滤
        status, listing = _request(base, "/api/capacity?model_version=m-a&device=H100")
        assert listing["total"] == 1
        assert listing["items"][0]["device"] == "H100"

        # 分页
        status, page1 = _request(
            base, "/api/capacity?model_version=m-a&page=1&pageSize=1"
        )
        assert page1["total"] == 2
        assert len(page1["items"]) == 1
        assert page1["pages"] == 2
    finally:
        server.terminate()


def test_capacity_delete(tmp_path):
    server, base = _start_console(tmp_path)
    try:
        status, record = _request(
            base, "/api/capacity", "POST", _create_payload(), origin=base
        )
        assert status == 201

        status, _ = _request(
            base, f"/api/capacity/{record['id']}", "DELETE", origin=base
        )
        assert status == 204

        # 删除后不可见
        status, _ = _request(base, f"/api/capacity/{record['id']}")
        assert status == 404
        status, listing = _request(base, "/api/capacity")
        assert listing["total"] == 0

        # 删除不存在的 -> 404
        status, _ = _request(base, "/api/capacity/" + "f" * 12, "DELETE", origin=base)
        assert status == 404
    finally:
        server.terminate()


def test_capacity_persists_to_file(tmp_path):
    """A created record must be readable back from the store (SQLite), not just
    returned from the response body."""
    server, base = _start_console(tmp_path)
    try:
        status, record = _request(
            base, "/api/capacity", "POST", _create_payload(), origin=base
        )
        assert status == 201
        # Read back through the API (backed by SQLite in the data dir).
        status, got = _request(base, f"/api/capacity/{record['id']}")
        assert status == 200
        assert got["id"] == record["id"]
        assert got["model_version"] == "qwen3-30b-v1"
        # The SQLite database lives in the data dir.
        assert (tmp_path / "console.db").is_file(), (
            "console.db should be in the data dir"
        )
    finally:
        server.terminate()


# ---------------------------------------------------------------------------
# 校验：缺必填字段 -> 400
# ---------------------------------------------------------------------------
def test_capacity_create_missing_required_returns_400(tmp_path):
    server, base = _start_console(tmp_path)
    try:
        # 缺 model_version / device / image_digest / request_set
        status, body = _request(
            base,
            "/api/capacity",
            "POST",
            {"benchmark": _benchmark_result()},
            origin=base,
        )
        assert status == 400
        assert body["error"]["code"] == "VALIDATION_ERROR"
        details = body["error"]["details"]
        assert any("model_version" in d for d in details)
        assert any("device" in d for d in details)

        # 非 JSON body
        status, _ = _request(base, "/api/capacity", "POST", "not-json", origin=base)
        assert status == 400
    finally:
        server.terminate()


# ---------------------------------------------------------------------------
# 权限：viewer 不能 POST / DELETE
# ---------------------------------------------------------------------------
def test_capacity_viewer_cannot_write(tmp_path):
    server, base = _start_console(
        tmp_path,
        "--auth-mode",
        "rbac",
        "--admin-token",
        ADMIN_TOKEN,
        "--viewer-token",
        VIEWER_TOKEN,
    )
    try:
        # viewer 可以 GET（空列表）
        status, listing = _request(base, "/api/capacity", token=VIEWER_TOKEN)
        assert status == 200
        assert listing["total"] == 0

        # viewer 不能 POST -> 403
        status, body = _request(
            base,
            "/api/capacity",
            "POST",
            _create_payload(),
            token=VIEWER_TOKEN,
            origin=base,
        )
        assert status == 403
        assert body["error"]["code"] == "FORBIDDEN"

        # admin 创建一条
        status, record = _request(
            base,
            "/api/capacity",
            "POST",
            _create_payload(),
            token=ADMIN_TOKEN,
            origin=base,
        )
        assert status == 201

        # viewer 不能 DELETE -> 403
        status, body = _request(
            base,
            f"/api/capacity/{record['id']}",
            "DELETE",
            token=VIEWER_TOKEN,
            origin=base,
        )
        assert status == 403
        assert body["error"]["code"] == "FORBIDDEN"

        # 记录仍在
        status, _ = _request(base, f"/api/capacity/{record['id']}", token=VIEWER_TOKEN)
        assert status == 200

        # admin 可以 DELETE -> 204
        status, _ = _request(
            base,
            f"/api/capacity/{record['id']}",
            "DELETE",
            token=ADMIN_TOKEN,
            origin=base,
        )
        assert status == 204
    finally:
        server.terminate()


def test_capacity_requires_auth_in_token_mode(tmp_path):
    server, base = _start_console(
        tmp_path,
        "--auth-mode",
        "token",
        "--admin-token",
        ADMIN_TOKEN,
    )
    try:
        # 无 token -> 401
        status, body = _request(base, "/api/capacity")
        assert status == 401
        assert body["error"]["code"] == "UNAUTHORIZED"

        # admin token -> 200
        status, _ = _request(base, "/api/capacity", token=ADMIN_TOKEN)
        assert status == 200
    finally:
        server.terminate()
