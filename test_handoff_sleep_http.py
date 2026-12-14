#!/usr/bin/env python3
"""P5-5 的 HTTP 层：真的把 /sleep、/wake_up、/is_sleeping 打出去。

驱动层的测试用的是假后端，只能证明"状态机怎么走"；这个文件证明
``KubernetesBackend`` 真的按 vLLM 的接口形态发请求、并且把非 200 变成
``BackendError`` 而不是静默成功。
"""

from __future__ import annotations

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent / "console"))

import handoff_driver  # noqa: E402


class _Recorder(BaseHTTPRequestHandler):
    calls: list = []
    behaviour = {}

    def log_message(self, *args):  # noqa: D102 - 静音
        pass

    def _reply(self, method):
        length = int(self.headers.get("Content-Length", "0") or 0)
        body = self.rfile.read(length) if length else b""
        type(self).calls.append(
            {
                "method": method,
                "path": self.path,
                "body": body.decode("utf-8") if body else "",
            }
        )
        path_only = self.path.split("?")[0]
        status, payload = self.behaviour.get(path_only, (404, {"error": "not found"}))
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        self._reply("GET")

    def do_POST(self):
        self._reply("POST")


@pytest.fixture()
def server():
    _Recorder.calls = []
    _Recorder.behaviour = {
        "/sleep": (200, {"ok": True}),
        "/wake_up": (200, {"ok": True}),
        "/is_sleeping": (200, {"is_sleeping": True}),
    }
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Recorder)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}", _Recorder
    httpd.shutdown()
    httpd.server_close()


def make_backend(endpoint, sleep_path="/sleep?level={level}"):
    specs = {
        "text": handoff_driver.WorkloadSpec(
            uid="text",
            kind="text",
            endpoint=endpoint,
            sleep_path=sleep_path,
        ),
        "video": handoff_driver.WorkloadSpec(
            uid="video", kind="video", endpoint=endpoint
        ),
    }
    return handoff_driver.KubernetesBackend("http://127.0.0.1:1", specs, timeout=5)


def test_sleep_posts_level_and_reports_acknowledged(server):
    endpoint, recorder = server
    backend = make_backend(endpoint)

    result = backend.sleep_workload("text", 2)

    assert result["supported"] is True
    assert result["acknowledged"] is True
    assert result["level"] == 2
    assert recorder.calls[0]["method"] == "POST"
    assert recorder.calls[0]["path"] == "/sleep?level=2"


def test_sleep_path_without_placeholder_gets_level_query(server):
    endpoint, recorder = server
    backend = make_backend(endpoint, sleep_path="/sleep")

    backend.sleep_workload("text", 1)

    assert recorder.calls[0]["path"] == "/sleep?level=1"


def test_wake_and_sleep_state_round_trip(server):
    endpoint, recorder = server
    backend = make_backend(endpoint)

    wake = backend.wake_workload("text")
    state = backend.sleep_state("text")

    assert wake["acknowledged"] is True
    assert wake["seconds"] >= 0
    assert state is True
    assert [c["path"] for c in recorder.calls] == ["/wake_up", "/is_sleeping"]


def test_workload_without_sleep_path_is_unsupported_not_noop(server):
    """没有 sleepPath 的工作负载必须显式报不支持，不能返回成功。"""
    endpoint, recorder = server
    backend = make_backend(endpoint)

    result = backend.sleep_workload("video", 1)

    assert result["supported"] is False
    assert result["reason"] == "workload_has_no_sleep_path"
    assert recorder.calls == []
    # 也不应该有 /is_sleeping 的猜测性探测
    assert backend.sleep_state("video") is None


def test_http_error_becomes_backend_error(server):
    """vLLM 没开 --enable-sleep-mode 时返回 404，必须当成失败。"""
    endpoint, recorder = server
    _Recorder.behaviour.pop("/sleep")
    backend = make_backend(endpoint)

    with pytest.raises(handoff_driver.BackendError) as excinfo:
        backend.sleep_workload("text", 1)

    assert "404" in str(excinfo.value)


def test_unknown_sleeping_field_is_unknown_not_false(server):
    """字段缺失时返回 None，不能默认成"没在睡"。"""
    endpoint, _ = server
    _Recorder.behaviour["/is_sleeping"] = (200, {"status": "ok"})
    backend = make_backend(endpoint)

    assert backend.sleep_state("text") is None
