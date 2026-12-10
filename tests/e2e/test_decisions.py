"""E2E tests for tidal decision traceability (GET /api/decisions)."""

import json
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
VIEWER_TOKEN = "viewer-secret-token"
ADMIN_TOKEN = "admin-secret-token"


def _start_console(tmp_path, extra_args=()):
    """Start the console server and return (Popen, base_url)."""
    cmd = [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)]
    cmd.extend(extra_args)
    process = subprocess.Popen(
        cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True
    )
    base = process.stdout.readline().strip()
    return process, base


def _request(base, path, token=None):
    """GET a path and return (status, parsed_body)."""
    headers = {}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(base + path, headers=headers)
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode())
    except HTTPError as error:
        return error.code, json.loads(error.read().decode())


def _write_decisions(tmp_path, records):
    (tmp_path / "decisions.json").write_text(
        json.dumps(records, ensure_ascii=False), encoding="utf-8"
    )


def _sample_records():
    return [
        {
            "id": "a" * 32,
            "timestamp": "2026-11-30T08:00:00Z",
            "trigger": "peak",
            "triggerMetrics": {"rps": 150, "ttftP99Ms": 480, "deviceUtilization": 0.95},
            "capacitySource": "manual_constant",
            "capacityInput": 20.0,
            "decision": "handoff_to_inference",
            "affectedDevices": ["replica-0", "replica-1"],
            "affectedJobs": ["silver-a"],
            "expectedBenefit": "峰值：释放推理余量",
            "actualBenefit": "已释放 2 副本",
            "durationMs": 4200.0,
            "status": "completed",
        },
        {
            "id": "b" * 32,
            "timestamp": "2026-11-30T14:00:00Z",
            "trigger": "trough",
            "triggerMetrics": {"rps": 8, "ttftP99Ms": 120, "deviceUtilization": 0.1},
            "capacitySource": "manual_constant",
            "capacityInput": 20.0,
            "decision": "handoff_to_training",
            "affectedDevices": ["replica-2"],
            "affectedJobs": [],
            "expectedBenefit": "低谷：归还训练",
            "durationMs": 0.0,
            "status": "in_progress",
        },
        {
            "id": "c" * 32,
            "timestamp": "2026-11-30T20:00:00Z",
            "trigger": "peak",
            "triggerMetrics": {"rps": 160, "ttftP99Ms": 500, "deviceUtilization": 1.0},
            "capacitySource": "benchmark_record:abc",
            "capacityInput": 20.0,
            "decision": "handoff_to_inference",
            "affectedDevices": ["replica-0"],
            "affectedJobs": ["silver-b"],
            "expectedBenefit": "峰值：释放推理余量",
            "durationMs": 1500.0,
            "status": "failed",
            "error": "training-release timeout",
        },
    ]


def test_list_returns_empty_when_file_missing(tmp_path):
    """No decisions.json -> 200 with an empty items list (not an error)."""
    server, base = _start_console(tmp_path)
    try:
        status, body = _request(base, "/api/decisions")
        assert status == 200
        assert body["items"] == []
        assert body["total"] == 0
    finally:
        server.terminate()


def test_list_with_data_and_filters(tmp_path):
    """List returns records; trigger/status/time filters narrow results."""
    _write_decisions(tmp_path, _sample_records())
    server, base = _start_console(tmp_path)
    try:
        # Full list: all 3, newest first.
        status, body = _request(base, "/api/decisions")
        assert status == 200
        assert body["total"] == 3
        ids = [d["id"] for d in body["items"]]
        assert ids[0] == "c" * 32  # newest (20:00) first

        # Filter by trigger=peak -> 2.
        status, body = _request(base, "/api/decisions?trigger=peak")
        assert status == 200
        assert body["total"] == 2
        assert {d["trigger"] for d in body["items"]} == {"peak"}

        # Filter by trigger=trough -> 1.
        status, body = _request(base, "/api/decisions?trigger=trough")
        assert body["total"] == 1
        assert body["items"][0]["trigger"] == "trough"

        # Filter by status=failed -> 1.
        status, body = _request(base, "/api/decisions?status=failed")
        assert body["total"] == 1
        assert body["items"][0]["id"] == "c" * 32

        # Filter by status=completed -> 1.
        status, body = _request(base, "/api/decisions?status=completed")
        assert body["total"] == 1
        assert body["items"][0]["id"] == "a" * 32

        # Combined filter trigger=peak&status=failed -> 1.
        status, body = _request(base, "/api/decisions?trigger=peak&status=failed")
        assert body["total"] == 1
        assert body["items"][0]["id"] == "c" * 32

        # from/to time range (UTC).
        status, body = _request(
            base, "/api/decisions?from=2026-11-30T09:00:00Z&to=2026-11-30T15:00:00Z"
        )
        assert body["total"] == 1
        assert body["items"][0]["id"] == "b" * 32

        # No match -> empty list, 200.
        status, body = _request(base, "/api/decisions?trigger=nonsense")
        assert status == 200
        assert body["total"] == 0
        assert body["items"] == []
    finally:
        server.terminate()


def test_list_pagination(tmp_path):
    """Pagination envelope respects page/pageSize."""
    records = [
        {
            "id": format(i, "032x"),
            "timestamp": f"2026-11-30T{i:02d}:00:00Z",
            "trigger": "peak",
            "status": "completed",
        }
        for i in range(5)
    ]
    _write_decisions(tmp_path, records)
    server, base = _start_console(tmp_path)
    try:
        status, body = _request(base, "/api/decisions?pageSize=2&page=1")
        assert status == 200
        assert body["total"] == 5
        assert len(body["items"]) == 2
        assert body["pageSize"] == 2
        status, body = _request(base, "/api/decisions?pageSize=2&page=3")
        assert len(body["items"]) == 1
    finally:
        server.terminate()


def test_detail_found_and_not_found(tmp_path):
    """GET /api/decisions/{id} returns the record, or 404 when unknown."""
    records = _sample_records()
    target = records[0]["id"]
    _write_decisions(tmp_path, records)
    server, base = _start_console(tmp_path)
    try:
        status, body = _request(base, f"/api/decisions/{target}")
        assert status == 200
        assert body["id"] == target
        assert body["decision"] == "handoff_to_inference"
        assert body["affectedJobs"] == ["silver-a"]

        # Unknown id -> 404.
        status, body = _request(base, "/api/decisions/" + "f" * 32)
        assert status == 404
    finally:
        server.terminate()


def test_viewer_can_get_not_write(tmp_path):
    """rbac: viewer can GET decisions but cannot write (no write route / 404, POST 403)."""
    _write_decisions(tmp_path, _sample_records())
    server, base = _start_console(
        tmp_path,
        [
            "--auth-mode",
            "rbac",
            "--admin-token",
            ADMIN_TOKEN,
            "--viewer-token",
            VIEWER_TOKEN,
        ],
    )
    try:
        # Viewer GET list -> 200.
        status, body = _request(base, "/api/decisions", token=VIEWER_TOKEN)
        assert status == 200
        assert body["total"] == 3

        # Viewer GET detail -> 200.
        status, body = _request(base, f"/api/decisions/{'a' * 32}", token=VIEWER_TOKEN)
        assert status == 200

        # Viewer POST -> 403 (read-only role), even though no decisions write route exists.
        data = json.dumps({"id": "x"}).encode()
        req = Request(
            base + "/api/decisions",
            data=data,
            headers={
                "Content-Type": "application/json",
                "Origin": base,
                "Authorization": "Bearer " + VIEWER_TOKEN,
            },
        )
        try:
            with urlopen(req, timeout=5) as resp:
                post_status = resp.status
        except HTTPError as error:
            post_status = error.code
        assert post_status == 403

        # No token -> 401.
        status, body = _request(base, "/api/decisions")
        assert status == 401
    finally:
        server.terminate()
