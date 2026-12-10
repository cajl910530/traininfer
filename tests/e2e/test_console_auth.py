"""E2E tests for console auth (token / rbac) and audit logging."""

import importlib
import json
import os
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
ADMIN_TOKEN = "admin-secret-token"
VIEWER_TOKEN = "viewer-secret-token"


def _start_server(tmp_path, *extra_args, capture_stderr=False):
    """Start the console server with the given extra args. Returns (Popen, base_url)."""
    server = subprocess.Popen(
        [
            sys.executable,
            "console/server.py",
            "--port",
            "0",
            "--data",
            str(tmp_path),
            *extra_args,
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=(subprocess.PIPE if capture_stderr else subprocess.DEVNULL),
        text=True,
    )
    base = server.stdout.readline().strip()
    assert base.startswith("http://127.0.0.1:"), (
        f"Console did not report a listening address: {base!r}"
    )
    return server, base


def _bounded_reader(pipe, out, stop):
    """Feed ``out`` with lines from ``pipe`` until EOF or ``stop`` is set."""
    try:
        for line in iter(pipe.readline, ""):
            if stop.is_set():
                break
            out.put(line)
    except (OSError, ValueError):
        pass


def _drain_queue(q, records, settle=2):
    """Drain already-available lines from ``q`` into ``records`` (parsed JSON),
    stopping after ``settle`` consecutive short-empty polls (i.e. the queue is
    momentarily quiet). Does not block beyond those short polls."""
    import queue

    empty_streak = 0
    while empty_streak < settle:
        try:
            line = q.get_nowait()
        except queue.Empty:
            empty_streak += 1
            continue
        empty_streak = 0
        if line is None:
            continue
        line = line.strip()
        if line:
            try:
                records.append(json.loads(line))
            except ValueError:
                pass


def _read_startup_logs(server):
    """Collect the structured JSON log records the server writes to stderr at
    startup (the "console started" info line and, when --auth-mode is none, the
    no-auth WARN line).

    Both stdout and stderr are read by background threads so neither can block
    the test: the server flushes its startup log lines to stderr immediately,
    possibly *before* the listening-address line it prints to stdout, so a bare
    stdout ``readline()`` would otherwise wedge the suite. We wait until the
    stdout address line is seen (the last thing printed at startup), then drain
    whatever has queued on stderr.
    """
    import queue
    import threading
    import time as _time

    out_q = queue.Queue()
    err_q = queue.Queue()
    stop = threading.Event()
    t_out = threading.Thread(
        target=_bounded_reader, args=(server.stdout, out_q, stop), daemon=True
    )
    t_err = threading.Thread(
        target=_bounded_reader, args=(server.stderr, err_q, stop), daemon=True
    )
    t_out.start()
    t_err.start()

    deadline = _time.monotonic() + 10
    found_address = False
    while _time.monotonic() < deadline and not found_address:
        try:
            line = out_q.get(timeout=0.1)
        except queue.Empty:
            continue
        if line is None:  # stdout EOF
            break
        if line.strip().startswith("http://"):
            found_address = True
            break

    # Give stderr a moment to catch up, then drain everything queued.
    _time.sleep(0.2)
    records = []
    _drain_queue(err_q, records, settle=3)

    stop.set()
    for t in (t_out, t_err):
        t.join(timeout=1)
    return records


def _request(base, path, body=None, token=None, origin=None, extra_headers=None):
    """Make an HTTP request and return (status, body_dict)."""
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"}
    if origin is not None:
        headers["Origin"] = origin
    if token:
        headers["Authorization"] = "Bearer " + token
    if extra_headers:
        headers.update(extra_headers)
    req = Request(base + path, data=data, headers=headers)
    try:
        with urlopen(req, timeout=5) as response:
            return response.status, json.loads(response.read().decode())
    except HTTPError as error:
        return error.code, json.loads(error.read().decode())


def test_no_auth_mode(tmp_path):
    """auth-mode=none: all requests work without token."""
    server, base = _start_server(tmp_path)
    try:
        # GET /api/env works without token
        status, body = _request(base, "/api/env")
        assert status == 200
        assert "cluster" in body

        # GET /api/jobs works without token
        status, body = _request(base, "/api/jobs")
        assert status == 200
        # Body may be a plain list or a paged object with "items"
        items = body if isinstance(body, list) else body.get("items", [])
        assert isinstance(items, list)

        # POST /api/jobs works without token
        config = dict(
            name="no-auth-test", steps=1, device="cpu", workload="OfflineTrain"
        )
        status, body = _request(base, "/api/jobs", config, origin=base)
        assert status == 202
        assert "id" in body
    finally:
        server.terminate()


def test_token_auth(tmp_path):
    """auth-mode=token: no token -> 401, with admin token -> 200."""
    server, base = _start_server(
        tmp_path,
        "--auth-mode",
        "token",
        "--admin-token",
        ADMIN_TOKEN,
    )
    try:
        # No token -> 401
        status, body = _request(base, "/api/env")
        assert status == 401
        assert body["error"]["code"] == "UNAUTHORIZED"

        # Wrong token -> 401
        status, body = _request(base, "/api/env", token="wrong-token")
        assert status == 401

        # Correct admin token -> 200
        status, body = _request(base, "/api/env", token=ADMIN_TOKEN)
        assert status == 200
        assert "cluster" in body

        # Admin token can POST
        config = dict(
            name="token-auth-test", steps=1, device="cpu", workload="OfflineTrain"
        )
        status, body = _request(
            base, "/api/jobs", config, token=ADMIN_TOKEN, origin=base
        )
        assert status == 202
        assert "id" in body
    finally:
        server.terminate()


def test_rbac_viewer_readonly(tmp_path):
    """auth-mode=rbac: viewer can GET but not POST (403)."""
    server, base = _start_server(
        tmp_path,
        "--auth-mode",
        "rbac",
        "--admin-token",
        ADMIN_TOKEN,
        "--viewer-token",
        VIEWER_TOKEN,
    )
    try:
        # No token -> 401
        status, body = _request(base, "/api/env")
        assert status == 401

        # Viewer token can GET
        status, body = _request(base, "/api/env", token=VIEWER_TOKEN)
        assert status == 200

        status, body = _request(base, "/api/jobs", token=VIEWER_TOKEN)
        assert status == 200
        # Body may be a plain list or a paged object with "items"
        items = body if isinstance(body, list) else body.get("items", [])
        assert isinstance(items, list)

        # Viewer token cannot POST -> 403
        config = dict(
            name="viewer-post-test", steps=1, device="cpu", workload="OfflineTrain"
        )
        status, body = _request(
            base, "/api/jobs", config, token=VIEWER_TOKEN, origin=base
        )
        assert status == 403
        assert body["error"]["code"] == "FORBIDDEN"
    finally:
        server.terminate()


def test_rbac_admin_full(tmp_path):
    """auth-mode=rbac: admin can GET and POST."""
    server, base = _start_server(
        tmp_path,
        "--auth-mode",
        "rbac",
        "--admin-token",
        ADMIN_TOKEN,
        "--viewer-token",
        VIEWER_TOKEN,
    )
    try:
        # Admin can GET
        status, body = _request(base, "/api/env", token=ADMIN_TOKEN)
        assert status == 200

        # Admin can POST
        config = dict(
            name="admin-full-test", steps=1, device="cpu", workload="OfflineTrain"
        )
        status, body = _request(
            base, "/api/jobs", config, token=ADMIN_TOKEN, origin=base
        )
        assert status == 202
        assert "id" in body
    finally:
        server.terminate()


def test_audit_log(tmp_path):
    """POST creates audit.log entry with method/path/status."""
    server, base = _start_server(
        tmp_path,
        "--auth-mode",
        "token",
        "--admin-token",
        ADMIN_TOKEN,
    )
    try:
        config = dict(name="audit-test", steps=1, device="cpu", workload="OfflineTrain")
        status, body = _request(
            base, "/api/jobs", config, token=ADMIN_TOKEN, origin=base
        )
        assert status == 202

        # Wait a moment for the audit write to complete
        import time

        time.sleep(0.5)

        audit_path = tmp_path / "audit.log"
        assert audit_path.is_file(), f"audit.log not found at {audit_path}"

        lines = audit_path.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) >= 1, "audit.log is empty"

        # The last entry should be our POST
        record = json.loads(lines[-1])
        assert record["method"] == "POST"
        assert record["path"] == "/api/jobs"
        assert record["status"] == 202
        assert record["role"] == "admin"
        assert record["ts"], "missing timestamp"
        # detail should contain the job name
        assert record.get("detail", "").startswith("job=")
        assert "audit-test" in record["detail"]
    finally:
        server.terminate()


def test_audit_rotation(tmp_path):
    """audit.log > 10MB triggers rotation to audit.log.1."""
    audit_path = tmp_path / "audit.log"
    # Create a file > 10MB
    audit_path.write_text("x" * (11 * 1024 * 1024), encoding="utf-8")
    assert audit_path.stat().st_size > 10 * 1024 * 1024

    server, base = _start_server(
        tmp_path,
        "--auth-mode",
        "token",
        "--admin-token",
        ADMIN_TOKEN,
    )
    try:
        config = dict(
            name="rotation-test", steps=1, device="cpu", workload="OfflineTrain"
        )
        status, body = _request(
            base, "/api/jobs", config, token=ADMIN_TOKEN, origin=base
        )
        assert status == 202

        import time

        time.sleep(0.5)

        # audit.log.1 should exist (the rotated file)
        backup_path = tmp_path / "audit.log.1"
        assert backup_path.is_file(), "audit.log.1 not found after rotation"
        assert backup_path.stat().st_size > 10 * 1024 * 1024, "backup should be > 10MB"

        # audit.log should be small now (just the new entry)
        assert audit_path.stat().st_size < 10 * 1024 * 1024, (
            "audit.log should be small after rotation"
        )

        lines = audit_path.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) >= 1
        record = json.loads(lines[-1])
        assert record["path"] == "/api/jobs"
        assert record["status"] == 202
    finally:
        server.terminate()


def _job_config(name):
    return dict(name=name, steps=1, device="cpu", workload="OfflineTrain")


def test_origin_check_none_mode(tmp_path):
    """auth-mode=none: POST with the correct Origin -> 202, wrong Origin -> 403."""
    server, base = _start_server(tmp_path)
    try:
        # Correct origin (defaults to the listening address) -> 202
        status, body = _request(
            base, "/api/jobs", _job_config("origin-ok"), origin=base
        )
        assert status == 202, body

        # A different origin -> 403
        status, body = _request(
            base, "/api/jobs", _job_config("origin-bad"), origin="http://evil.example"
        )
        assert status == 403, body
        assert body["error"]["code"] == "FORBIDDEN"
    finally:
        server.terminate()


def test_origin_check_multi_allowed_origins(tmp_path):
    """auth-mode=none: --allowed-origins accepts a listed origin and rejects one not in the list.

    Only one real job is submitted (the slot allows a single running job); the
    negative case is a 403 origin-gate rejection that never submits a job, so
    the two requests don't conflict on the running-job slot.
    """
    allowed_a = "https://console.example"
    allowed_b = "https://ops.example"
    server, base = _start_server(
        tmp_path,
        "--allowed-origins",
        f"{allowed_a},{allowed_b}",
    )
    try:
        # A listed origin -> 202 (submits one job)
        status, body = _request(
            base, "/api/jobs", _job_config("multi-origin-a"), origin=allowed_a
        )
        assert status == 202, body

        # An origin NOT in the list -> 403 (rejected at the origin gate, no job submitted)
        status, body = _request(
            base,
            "/api/jobs",
            _job_config("multi-origin-bad"),
            origin="http://127.0.0.1:1",
        )
        assert status == 403, body
        assert body["error"]["code"] == "FORBIDDEN"
    finally:
        server.terminate()


def test_origin_allowed_logic_multi(tmp_path):
    """In-process: the parsed --allowed-origins list admits every listed origin and rejects others."""
    console_dir = str(ROOT / "console")
    if console_dir not in sys.path:
        sys.path.insert(0, console_dir)
    server = importlib.import_module("server")
    allowed = frozenset(
        {"https://console.example", "https://ops.example", "http://127.0.0.1:8765"}
    )
    original_mode, original_origins = server.AUTH_MODE, server.ALLOWED_ORIGINS
    server.AUTH_MODE = "none"
    server.ALLOWED_ORIGINS = allowed
    try:
        for origin in sorted(allowed):
            assert server.origin_allowed(origin) is True, (
                f"listed origin {origin} should be allowed"
            )
        assert server.origin_allowed("http://127.0.0.1:1") is False
        assert server.origin_allowed(None) is False
        assert server.origin_allowed("") is False
    finally:
        server.AUTH_MODE, server.ALLOWED_ORIGINS = original_mode, original_origins


def test_origin_check_env_override(tmp_path, monkeypatch):
    """auth-mode=none: CONSOLE_ALLOWED_ORIGINS env var configures the allowlist."""
    allowed = "https://env.example"
    env = dict(os.environ)
    env["CONSOLE_ALLOWED_ORIGINS"] = allowed
    server = subprocess.Popen(
        [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        env=env,
    )
    base = server.stdout.readline().strip()
    try:
        # Listed origin -> 202
        status, body = _request(
            base, "/api/jobs", _job_config("env-origin"), origin=allowed
        )
        assert status == 202, body

        # Unlisted origin -> 403
        status, body = _request(
            base,
            "/api/jobs",
            _job_config("env-origin-nope"),
            origin="http://127.0.0.1:1",
        )
        assert status == 403, body
    finally:
        server.terminate()


def test_origin_skipped_when_auth_enabled(tmp_path):
    """token/rbac auth: Origin is not checked -- a wrong Origin is fine with a valid token."""
    server, base = _start_server(
        tmp_path,
        "--auth-mode",
        "token",
        "--admin-token",
        ADMIN_TOKEN,
    )
    try:
        # Wrong/foreign origin but valid token -> 202
        status, body = _request(
            base,
            "/api/jobs",
            _job_config("origin-skipped"),
            token=ADMIN_TOKEN,
            origin="http://anything.example",
        )
        assert status == 202, body

        # No token at all (even with a plausible origin) -> 401
        status, body = _request(
            base, "/api/jobs", _job_config("no-token"), origin="http://anything.example"
        )
        assert status == 401, body
    finally:
        server.terminate()


def test_no_auth_startup_warn(tmp_path):
    """Starting with --auth-mode none (the default) logs a WARN."""
    server, base = _start_server(tmp_path, capture_stderr=True)
    try:
        records = _read_startup_logs(server)
        warns = [r for r in records if r.get("level") == "warn"]
        assert any("without authentication" in (r.get("msg") or "") for r in warns), (
            f"expected the no-auth warning, got records: {records}"
        )
    finally:
        server.terminate()


def test_rbac_no_startup_warn(tmp_path):
    """With --auth-mode rbac the no-auth WARN is not emitted."""
    server, base = _start_server(
        tmp_path,
        "--auth-mode",
        "rbac",
        "--admin-token",
        ADMIN_TOKEN,
        "--viewer-token",
        VIEWER_TOKEN,
        capture_stderr=True,
    )
    try:
        records = _read_startup_logs(server)
        warns = [r for r in records if r.get("level") == "warn"]
        assert not any(
            "without authentication" in (r.get("msg") or "") for r in warns
        ), f"no-auth warning should not appear under rbac, got: {warns}"
    finally:
        server.terminate()
