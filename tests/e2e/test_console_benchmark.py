import json
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest


def test_benchmark_stops_heartbeat_stream_after_request_budget(monkeypatch):
    import io

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "console"))
    import benchmark

    clock = iter([0, 0, 1, 3, 4])
    monkeypatch.setattr(benchmark, "perf_counter", lambda: next(clock))

    class FragmentedStream(io.BytesIO):
        def read1(self, size):
            return super().read1(3)

    monkeypatch.setattr(
        benchmark,
        "urlopen",
        lambda *args, **kwargs: FragmentedStream(b": ping without a newline"),
    )
    result = benchmark.measure(
        "http://localhost", "model", "prompt", 1, 1, 4, request_timeout=2
    )
    assert result["errors"] == 1
    assert result["firstError"] == "推理流超过单请求时间预算"


def test_benchmark_counts_cancelled_read_as_cancellation(monkeypatch):
    import io

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / "console"))
    import benchmark

    cancel = threading.Event()

    class InterruptedStream(io.BytesIO):
        def read1(self, size):
            cancel.set()
            raise TimeoutError("upstream socket timed out")

    monkeypatch.setattr(
        benchmark, "urlopen", lambda *args, **kwargs: InterruptedStream()
    )
    progress = []
    result = benchmark.measure(
        "http://localhost",
        "model",
        "prompt",
        2,
        1,
        4,
        cancel_event=cancel,
        on_progress=progress.append,
    )
    assert result["cancelled"] == 2 and result["errors"] == 0
    assert result["failed"] == 0
    assert progress == ["cancelled", "cancelled"]


def test_console_benchmark_stream(tmp_path):
    prompts = []
    waiting, release = threading.Event(), threading.Event()

    class Endpoint(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            prompts.append(body["messages"][0]["content"])
            assert body["model"] == "example" and body["stream"]
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            if body["messages"][0]["content"] == "truncated-chunk":
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                self.wfile.write(b'40\r\ndata: {"choices":')
                self.close_connection = True
                return
            self.end_headers()
            if body["messages"][0]["content"] == "wait-for-progress":
                waiting.set()
                release.wait(5)
            if body["messages"][0]["content"] == "malformed-event":
                self.wfile.write(b'data: {"choices":[{"delta":null}]}\n\n')
                return
            if body["messages"][0]["content"] == "upstream-error":
                self.wfile.write(
                    b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
                    b'data: {"error":{"message":"engine stopped"}}\n\n'
                    b"data: [DONE]\n\n"
                )
                return
            self.wfile.write(
                b'data: {"choices":[{"delta":{"content":"hello"}}]}\n\n'
                b'data: {"choices":[{"delta":{"content":" world"}}]}\n\n'
                b'data: {"choices":[],"usage":{"completion_tokens":2}}\n\n'
                b"data: [DONE]\n\n"
            )

    with ThreadingHTTPServer(("127.0.0.1", 0), Endpoint) as upstream:
        thread = threading.Thread(target=upstream.serve_forever, daemon=True)
        thread.start()
        root = Path(__file__).resolve().parents[2]
        url = f"http://127.0.0.1:{upstream.server_port}/v1/chat/completions"
        with subprocess.Popen(
            [
                sys.executable,
                "console/server.py",
                "--port",
                "0",
                "--data",
                str(tmp_path),
                "--inference-url",
                url,
            ],
            cwd=root,
            stdout=subprocess.PIPE,
            text=True,
        ) as console:
            try:
                base = console.stdout.readline().strip()
                with urlopen(base + "/benchmark", timeout=5) as page:
                    assert b'id="results"' in page.read()
                body = json.dumps(
                    dict(
                        model="example",
                        prompt="hello",
                        count=4,
                        concurrency=2,
                        maxTokens=4,
                    )
                ).encode()
                request = Request(
                    base + "/api/benchmark",
                    data=body,
                    headers={"Content-Type": "application/json", "Origin": base},
                )
                with urlopen(request, timeout=5) as response:
                    result = json.load(response)
                assert result["succeeded"] == 4 and result["errors"] == 0
                assert (
                    abs(
                        result["outputTokensPerSecond"]
                        - 2 * result["requestsPerSecond"]
                    )
                    <= 0.002
                )
                assert result["tpotSamples"] == 4
                assert 0 <= result["tpotMs"]["p99"] <= result["latencyMs"]["p99"]
                assert result["ttftMs"]["p99"] <= result["latencyMs"]["p99"]
                with urlopen(base + "/api/benchmark", timeout=5) as response:
                    records = json.load(response)["items"]
                assert len(records) == 1
                assert records[0]["model"] == "example"
                assert records[0]["concurrency"] == 2
                assert records[0]["result"] == {
                    k: v
                    for k, v in result.items()
                    if k
                    not in (
                        "service",
                        "pool",
                        "modelRevision",
                        "runtimeImage",
                        "runtimeArgsSha256",
                        "acceleratorLimits",
                        "verifiedManifest",
                        "targetPod",
                        "targetNode",
                        "runtimeImageId",
                        "acceleratorModel",
                        "modelVerificationSource",
                        "runId",
                    )
                }
                assert (
                    records[0]["runtimeArgsSha256"]
                    is result["runtimeArgsSha256"]
                    is None
                )
                assert "prompt" not in records[0]
                paced = dict(
                    model="example",
                    prompt="hello",
                    count=3,
                    concurrency=2,
                    maxTokens=4,
                    targetRps=10,
                )
                request = Request(
                    base + "/api/benchmark",
                    data=json.dumps(paced).encode(),
                    headers={"Content-Type": "application/json", "Origin": base},
                )
                with urlopen(request, timeout=5) as response:
                    result = json.load(response)
                assert result["targetRps"] == 10
                assert result["succeeded"] == 3 and result["dropped"] == 0
                assert result["requestsPerSecond"] <= 15
                suite = dict(
                    model="example",
                    prompt=["short", "longer request"],
                    count=3,
                    concurrency=1,
                    maxTokens=4,
                    ttftLimitMs=1000,
                )
                request = Request(
                    base + "/api/benchmark",
                    data=json.dumps(suite).encode(),
                    headers={"Content-Type": "application/json", "Origin": base},
                )
                with urlopen(request, timeout=5) as response:
                    result = json.load(response)
                assert result["succeeded"] == 3
                assert result["withinSlo"] == 3
                assert result["sloGoodputRps"] == result["requestsPerSecond"]
                assert prompts[-3:] == ["short", "longer request", "short"]
                with urlopen(base + "/api/benchmark", timeout=5) as response:
                    records = json.load(response)["items"]
                assert records[0]["promptCount"] == 2
                failed = dict(
                    model="example",
                    prompt="upstream-error",
                    count=1,
                    concurrency=1,
                    maxTokens=4,
                    ttftLimitMs=1000,
                )
                request = Request(
                    base + "/api/benchmark",
                    data=json.dumps(failed).encode(),
                    headers={"Content-Type": "application/json", "Origin": base},
                )
                with urlopen(request, timeout=5) as response:
                    result = json.load(response)
                assert result["succeeded"] == 0 and result["errors"] == 1
                assert result["failed"] == 1
                assert result["withinSlo"] == 0 and result["ttftMs"] is None
                assert "engine stopped" in result["firstError"]
                mixed = dict(
                    model="example",
                    prompt=["valid", "malformed-event"],
                    count=2,
                    concurrency=2,
                    maxTokens=4,
                )
                request = Request(
                    base + "/api/benchmark",
                    data=json.dumps(mixed).encode(),
                    headers={"Content-Type": "application/json", "Origin": base},
                )
                with urlopen(request, timeout=5) as response:
                    result = json.load(response)
                assert result["succeeded"] == 1 and result["errors"] == 1
                assert "delta" in result["firstError"]
                mixed.update(prompt=["valid", "truncated-chunk"])
                request = Request(
                    base + "/api/benchmark",
                    data=json.dumps(mixed).encode(),
                    headers={"Content-Type": "application/json", "Origin": base},
                )
                with urlopen(request, timeout=5) as response:
                    result = json.load(response)
                assert result["succeeded"] == 1 and result["errors"] == 1
                assert "IncompleteRead" in result["firstError"]
                with urlopen(base + "/api/benchmark", timeout=5) as response:
                    assert json.load(response)["items"][0]["result"]["errors"] == 1

                def json_request(request):
                    with urlopen(request, timeout=10) as response:
                        return json.load(response)

                mixed.update(prompt=["valid", "wait-for-progress"], concurrency=1)
                request = Request(
                    base + "/api/benchmark",
                    data=json.dumps(mixed).encode(),
                    headers={"Content-Type": "application/json", "Origin": base},
                )
                progress_url = base + "/api/benchmark/progress"
                with ThreadPoolExecutor(max_workers=1) as executor:
                    result_future = executor.submit(json_request, request)
                    try:
                        assert waiting.wait(5)
                        snapshot = json_request(progress_url)
                        run_id = snapshot.pop("runId")
                        assert len(run_id) == 32
                        assert snapshot == {
                            "active": True,
                            "model": "example",
                            "service": None,
                            "total": 2,
                            "succeeded": 1,
                            "failed": 0,
                            "dropped": 0,
                            "cancelled": 0,
                            "cancelling": False,
                        }
                        cancel = Request(
                            base + "/api/benchmark/" + run_id + "/cancel",
                            data=b"{}",
                            headers={"Origin": base},
                        )
                        stale = Request(
                            base + "/api/benchmark/" + "0" * 32 + "/cancel",
                            data=b"{}",
                            headers={"Origin": base},
                        )
                        with pytest.raises(HTTPError) as rejected:
                            json_request(stale)
                        assert rejected.value.code == 409
                        assert not json_request(progress_url)["cancelling"]
                        assert json_request(cancel) == {"cancelling": True}
                        assert json_request(progress_url)["cancelling"]
                    finally:
                        release.set()
                    cancelled = result_future.result(timeout=5)
                    assert cancelled["succeeded"] == 1 and cancelled["cancelled"] == 1
                    assert cancelled["runId"] == run_id
                assert (
                    json_request(base + "/api/benchmark")["items"][0]["runId"] == run_id
                )
                saved = json_request(base + "/api/benchmark/" + run_id)
                assert saved["result"]["cancelled"] == 1
                # The record is keyed by runId in the store; it stays readable
                # and present in the history (newest first).
                assert json_request(base + "/api/benchmark/" + run_id) == saved
                assert saved in json_request(base + "/api/benchmark")["items"]
                assert json_request(progress_url) == {"active": False}
            finally:
                console.terminate()
                upstream.shutdown()
    with subprocess.Popen(
        [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)],
        cwd=root,
        stdout=subprocess.PIPE,
        text=True,
    ) as restarted:
        try:
            restarted_base = restarted.stdout.readline().strip()
            assert json_request(restarted_base + "/api/benchmark/progress") == {
                "active": False
            }
            assert json_request(restarted_base + "/api/benchmark/" + run_id) == saved
        finally:
            restarted.terminate()
