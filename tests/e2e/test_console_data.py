"""E2E tests for data management: model repo, benchmark reports, templates."""

import json
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _start_console(tmp_path, extra_args=()):
    """Start the console server and return (Popen, base_url)."""
    cmd = [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)]
    cmd.extend(extra_args)
    process = subprocess.Popen(
        cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True
    )
    base = process.stdout.readline().strip()
    return process, base


def _get(base, path):
    with urlopen(base + path, timeout=5) as resp:
        return resp.status, resp.read(), resp.headers


def _post(base, path, body):
    data = json.dumps(body).encode()
    req = Request(
        base + path,
        data=data,
        headers={"Content-Type": "application/json", "Origin": base},
    )
    with urlopen(req, timeout=5) as resp:
        return resp.status, resp.read(), resp.headers


def _delete(base, path):
    req = Request(base + path, method="DELETE", headers={"Origin": base})
    with urlopen(req, timeout=5) as resp:
        return resp.status, resp.read(), resp.headers


def _expect_error(base, path, method="GET", body=None, expected_code=404):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Origin": base}
    if body is not None:
        headers["Content-Type"] = "application/json"
    req = Request(base + path, data=data, headers=headers, method=method)
    try:
        urlopen(req, timeout=5)
        pytest.fail(f"Expected HTTP {expected_code}")
    except HTTPError as e:
        assert e.code == expected_code, f"Expected {expected_code}, got {e.code}"
        return e.read()


# ---------------------------------------------------------------------------
# 模型版本仓库
# ---------------------------------------------------------------------------
def test_model_repo_lifecycle(tmp_path):
    server, base = _start_console(tmp_path)
    try:
        # 注册模型
        status, body, _ = _post(
            base,
            "/api/models",
            {
                "name": "test-model",
                "revision": "sha256" + "a" * 64,
                "sourceJob": "job-1",
                "notes": "first version",
            },
        )
        assert status == 201
        manifest = json.loads(body)
        assert manifest["name"] == "test-model"
        assert (
            manifest["versionCount" if "versionCount" in manifest else "updatedAt"]
            is not None
        )
        assert len(manifest["versions"]) == 1
        assert manifest["versions"][0]["version"] == "v1"
        assert manifest["versions"][0]["status"] == "candidate"
        assert manifest["versions"][0]["revision"] == "sha256" + "a" * 64

        # 重复注册同 revision → 409
        _expect_error(
            base,
            "/api/models",
            "POST",
            {"name": "test-model", "revision": "sha256" + "a" * 64},
            expected_code=409,
        )

        # 注册第二个版本
        status, body, _ = _post(
            base,
            "/api/models",
            {
                "name": "test-model",
                "revision": "sha256" + "b" * 64,
                "sourceJob": "job-2",
            },
        )
        assert status == 201
        manifest2 = json.loads(body)
        assert len(manifest2["versions"]) == 2
        assert manifest2["versions"][1]["version"] == "v2"

        # 查询模型详情
        status, body, _ = _get(base, "/api/models/test-model")
        assert status == 200
        detail = json.loads(body)
        assert detail["name"] == "test-model"
        assert len(detail["versions"]) == 2

        # 更新版本状态
        status, body, _ = _post(
            base, "/api/models/test-model/versions/v1", {"status": "verified"}
        )
        assert status == 200
        updated = json.loads(body)
        assert updated["versions"][0]["status"] == "verified"

        # 列表
        status, body, _ = _get(base, "/api/models")
        assert status == 200
        listing = json.loads(body)
        assert listing["total"] == 1
        assert listing["items"][0]["name"] == "test-model"
        assert listing["items"][0]["versionCount"] == 2

        # 无效状态 → 400
        _expect_error(
            base,
            "/api/models/test-model/versions/v1",
            "POST",
            {"status": "invalid"},
            expected_code=400,
        )

        # 不存在的模型 → 404
        _expect_error(base, "/api/models/nonexistent")

        # 无效名称 → 400
        _expect_error(
            base,
            "/api/models",
            "POST",
            {"name": "INVALID", "revision": "abc"},
            expected_code=400,
        )
    finally:
        server.terminate()


# ---------------------------------------------------------------------------
# 压测报告
# ---------------------------------------------------------------------------
def _mock_inference():
    """Create a minimal mock inference server for benchmark testing."""

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n')
            self.wfile.write(
                b'data: {"choices":[],"usage":{"completion_tokens":2}}\n\n'
            )
            self.wfile.write(b"data: [DONE]\n\n")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    import threading

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def test_benchmark_report(tmp_path):
    inference = _mock_inference()
    inference_url = f"http://127.0.0.1:{inference.server_port}/v1/chat/completions"
    try:
        server, base = _start_console(tmp_path, ["--inference-url", inference_url])
        try:
            # 跑一个压测
            status, body, _ = _post(
                base,
                "/api/benchmark",
                {
                    "model": "test-model",
                    "prompt": "hello",
                    "count": 2,
                    "concurrency": 1,
                    "maxTokens": 4,
                    "ttftLimitMs": 5000,
                },
            )
            assert status == 200
            result = json.loads(body)
            run_id = result["runId"]
            assert run_id

            # 获取 JSON 报告
            status, body, headers = _get(base, f"/api/benchmark/{run_id}/report")
            assert status == 200
            assert "application/json" in headers.get("Content-Type", "")
            report = json.loads(body)
            assert "meta" in report
            assert "metrics" in report
            assert "conclusion" in report
            assert report["meta"]["model"] == "test-model"
            assert report["slo"]["limitMs"] == 5000

            # 获取文本报告
            status, body, headers = _get(
                base, f"/api/benchmark/{run_id}/report?format=text"
            )
            assert status == 200
            assert "text/markdown" in headers.get("Content-Type", "")
            text = body.decode("utf-8")
            assert "# 压测报告" in text
            assert "test-model" in text
            assert "## 指标" in text
            assert "## 结论" in text
        finally:
            server.terminate()
    finally:
        inference.shutdown()


def test_report_download(tmp_path):
    inference = _mock_inference()
    inference_url = f"http://127.0.0.1:{inference.server_port}/v1/chat/completions"
    try:
        server, base = _start_console(tmp_path, ["--inference-url", inference_url])
        try:
            status, body, _ = _post(
                base,
                "/api/benchmark",
                {
                    "model": "dl-model",
                    "prompt": "test",
                    "count": 1,
                    "concurrency": 1,
                    "maxTokens": 2,
                },
            )
            assert status == 200
            run_id = json.loads(body)["runId"]

            # 验证文本格式 Content-Type
            status, body, headers = _get(
                base, f"/api/benchmark/{run_id}/report?format=text"
            )
            assert status == 200
            content_type = headers.get("Content-Type", "")
            assert content_type.startswith("text/markdown"), f"Got: {content_type}"
        finally:
            server.terminate()
    finally:
        inference.shutdown()


# ---------------------------------------------------------------------------
# 作业模板库
# ---------------------------------------------------------------------------
def test_template_lifecycle(tmp_path):
    server, base = _start_console(tmp_path)
    try:
        # 列表（内置模板）
        status, body, _ = _get(base, "/api/templates")
        assert status == 200
        listing = json.loads(body)
        names = {t["name"] for t in listing["items"]}
        assert "cpu-rl-5steps" in names
        assert "cuda-grpo-split" in names
        assert listing["total"] >= 4

        # 获取模板
        status, body, _ = _get(base, "/api/templates/cpu-rl-5steps")
        assert status == 200
        tmpl = json.loads(body)
        assert tmpl["builtin"] is True
        assert tmpl["body"]["device"] == "cpu"
        assert tmpl["body"]["steps"] == 5

        # 保存用户模板
        status, body, _ = _post(
            base,
            "/api/templates",
            {
                "name": "my-custom-template",
                "body": {
                    "name": "custom",
                    "steps": 3,
                    "device": "cpu",
                    "workload": "OfflineTrain",
                },
                "description": "My custom template",
            },
        )
        assert status == 201
        saved = json.loads(body)
        assert saved["name"] == "my-custom-template"
        assert saved["builtin"] is False
        assert saved["body"]["steps"] == 3

        # 列表中可见
        status, body, _ = _get(base, "/api/templates")
        listing = json.loads(body)
        names = {t["name"] for t in listing["items"]}
        assert "my-custom-template" in names
        assert listing["total"] == 5

        # 删除用户模板
        status, body, _ = _delete(base, "/api/templates/my-custom-template")
        assert status == 204

        # 删除后不可见
        status, body, _ = _get(base, "/api/templates")
        listing = json.loads(body)
        names = {t["name"] for t in listing["items"]}
        assert "my-custom-template" not in names

        # 删除不存在的模板 → 404
        _expect_error(
            base, "/api/templates/nonexistent", method="DELETE", expected_code=404
        )

        # 无效名称 → 400
        _expect_error(
            base,
            "/api/templates",
            "POST",
            {"name": "INVALID", "body": {}},
            expected_code=400,
        )
    finally:
        server.terminate()


def test_template_builtin(tmp_path):
    server, base = _start_console(tmp_path)
    try:
        # 内置模板存在且可获取
        for name in (
            "cpu-rl-5steps",
            "cpu-offline-10steps",
            "cuda-grpo-samecard",
            "cuda-grpo-split",
        ):
            status, body, _ = _get(base, f"/api/templates/{name}")
            assert status == 200, f"Template {name} not found"
            tmpl = json.loads(body)
            assert tmpl["builtin"] is True
            assert "body" in tmpl
            assert "description" in tmpl

        # 内置模板不可删除 → 409
        _expect_error(
            base, "/api/templates/cpu-rl-5steps", method="DELETE", expected_code=409
        )

        # 不存在的模板 → 404
        _expect_error(base, "/api/templates/does-not-exist")
    finally:
        server.terminate()
