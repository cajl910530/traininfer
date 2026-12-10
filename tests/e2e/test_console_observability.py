"""E2E coverage for console observability: /metrics, /healthz, /readyz and
structured JSON logging.

The console server is started as a subprocess with --log-level so that its
stderr can be captured and asserted on. Metrics / health endpoints are
expected to require no authentication (industrial convention) and to be
served even when AUTH_MODE is not "none".
"""

import json
import queue
import re
import subprocess
import sys
import threading
import time
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
SERVER = ROOT / "console" / "server.py"

# A timeout-bounded line reader for subprocess pipes.
#
# Bare ``readline()`` blocks forever when the pipe is empty, which wedges the
# test suite on Windows once an earlier test's server has not flushed its last
# line. A background reader thread feeds a ``queue.Queue`` so every read can
# be bounded with ``queue.get(timeout=...)`` and never hangs the suite.
_PIPE_READERS = {}


def _pipe_reader(pipe, out, stop):
    """Feed ``out`` with lines read from ``pipe`` until the pipe closes."""
    try:
        for line in iter(pipe.readline, ""):
            if stop.is_set():
                break
            out.put(line)
    except (OSError, ValueError):
        pass
    finally:
        out.put(None)  # EOF marker


def _read_line_timed(pipe, timeout):
    """Read one line from ``pipe`` within ``timeout`` seconds; None if none."""
    entry = _PIPE_READERS.get(pipe)
    if entry is None:
        q = queue.Queue()
        stop = threading.Event()
        thread = threading.Thread(
            target=_pipe_reader, args=(pipe, q, stop), daemon=True
        )
        thread.start()
        entry = (q, stop, thread)
        _PIPE_READERS[pipe] = entry
    q, stop, thread = entry
    try:
        return q.get(timeout=timeout)
    except queue.Empty:
        return None


def _connect(base):
    parts = urlsplit(base)
    return HTTPConnection(parts.hostname, parts.port, timeout=5)


def _get(conn, path):
    conn.request("GET", path)
    response = conn.getresponse()
    body = response.read().decode("utf-8", errors="replace")
    return response.status, dict(response.getheaders()), body


def _start_server(tmp_path, log_level="info"):
    return subprocess.Popen(
        [
            sys.executable,
            str(SERVER),
            "--port",
            "0",
            "--data",
            str(tmp_path),
            "--log-level",
            log_level,
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _wait_ready(server, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        line = _read_line_timed(server.stdout, min(0.25, deadline - time.monotonic()))
        if line:
            base = line.strip()
            if base.startswith("http://"):
                return base
    raise AssertionError("console did not report a listening address")


def _stop_server(server):
    """Terminate the server subprocess and drain its pipes.

    On Windows a bare ``terminate()`` can leave the child (and its pipes)
    alive, so a later ``readline`` in another test blocks on a full pipe
    buffer. Force-kill, wait for exit, and close both pipes.
    """
    try:
        server.terminate()
        server.wait(timeout=5)
    except subprocess.TimeoutExpired:
        server.kill()
        try:
            server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
    for pipe in (server.stdout, server.stderr):
        entry = _PIPE_READERS.pop(pipe, None)
        if entry is not None:
            entry[1].set()  # signal the reader thread to stop
            try:
                entry[2].join(timeout=2)
            except RuntimeError:
                pass
        try:
            if pipe:
                pipe.close()
        except (OSError, ValueError):
            pass


def test_metrics_endpoint(tmp_path):
    server = _start_server(tmp_path)
    try:
        base = _wait_ready(server)
        conn = _connect(base)
        try:
            status, headers, body = _get(conn, "/metrics")
        finally:
            conn.close()
        assert status == 200, body
        content_type = headers.get("Content-Type", "")
        assert content_type.startswith("text/plain"), content_type
        assert "platform_http_requests_total" in body
        assert "# TYPE platform_http_requests_total counter" in body
        assert "platform_build_info" in body
        assert "platform_uptime_seconds" in body
    finally:
        _stop_server(server)


def test_metrics_counters_increment(tmp_path):
    server = _start_server(tmp_path)
    try:
        base = _wait_ready(server)

        def metric_value(body, name):
            # Sum the numeric values of every line that is a (possibly
            # labelled) sample of ``name`` (excluding HELP/TYPE/comments).
            total = 0.0
            for line in body.splitlines():
                if not line or line.startswith("#"):
                    continue
                token = line.split(" ", 1)[0]
                if token == name or token.startswith(name + "{"):
                    total += float(line.rsplit(" ", 1)[1])
            return total

        conn = _connect(base)
        try:
            # A couple of API calls that the handler will record.
            _get(conn, "/api/jobs")
            _get(conn, "/api/jobs")
            _get(conn, "/api/jobs")
            status, headers, before = _get(conn, "/metrics")
            assert status == 200
            count_before = metric_value(before, "platform_http_requests_total")
            assert count_before >= 3, before
            # One more request must raise the total.
            _get(conn, "/api/jobs")
            _, _, after = _get(conn, "/metrics")
            count_after = metric_value(after, "platform_http_requests_total")
            assert count_after > count_before, (count_before, count_after)
        finally:
            conn.close()
    finally:
        _stop_server(server)


def test_healthz(tmp_path):
    server = _start_server(tmp_path)
    try:
        base = _wait_ready(server)
        conn = _connect(base)
        try:
            status, headers, body = _get(conn, "/healthz")
        finally:
            conn.close()
        assert status == 200, body
        assert json.loads(body) == {"status": "ok"}
    finally:
        _stop_server(server)


def test_readyz_local_mode_skips_optional_checks(tmp_path):
    server = _start_server(tmp_path)
    try:
        base = _wait_ready(server)
        conn = _connect(base)
        try:
            status, headers, body = _get(conn, "/readyz")
        finally:
            conn.close()
        assert status == 200, body
        payload = json.loads(body)
        assert payload["status"] == "ready"
        checks = payload["checks"]
        assert checks["jobs"] == "ok"
        # Local mode: no cluster / inference configured -> both skipped.
        assert checks["cluster"] == "skip"
        assert checks["inference"] == "skip"
    finally:
        _stop_server(server)


def test_structured_logs_are_json(tmp_path):
    server = _start_server(tmp_path)
    try:
        base = _wait_ready(server)
        conn = _connect(base)
        try:
            _get(conn, "/api/jobs")
            _get(conn, "/healthz")
        finally:
            conn.close()
        # Drain stderr up to the first few lines (the startup log + a request
        # log). The server flushes each line, so readline blocks until one is
        # available.
        records = []
        deadline = time.monotonic() + 5
        while len(records) < 2 and time.monotonic() < deadline:
            line = _read_line_timed(
                server.stderr, min(0.25, deadline - time.monotonic())
            )
            if not line:
                continue
            line = line.strip()
            if line:
                records.append(line)
        assert records, "no structured log lines were emitted on stderr"
        parsed = []
        for line in records:
            record = json.loads(line)  # raises if not valid JSON
            assert {"ts", "level", "msg"} <= set(record), record
            assert re.fullmatch(
                r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", record["ts"]
            )
            assert record["level"] in {"debug", "info", "warn", "error"}
            parsed.append(record)
        # A request or startup event must have produced a structured record.
        assert any(record["msg"] for record in parsed)
    finally:
        _stop_server(server)


def test_log_level_debug_emits_debug_lines(tmp_path):
    server = _start_server(tmp_path, log_level="debug")
    try:
        base = _wait_ready(server)
        conn = _connect(base)
        try:
            # A debug-level request log line is emitted for each request at
            # debug level.
            _get(conn, "/api/jobs")
        finally:
            conn.close()
        found_debug = False
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            line = _read_line_timed(
                server.stderr, min(0.25, deadline - time.monotonic())
            )
            if not line:
                continue
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            if record.get("level") == "debug":
                found_debug = True
                break
        assert found_debug, "no debug-level structured log line was emitted"
    finally:
        _stop_server(server)
