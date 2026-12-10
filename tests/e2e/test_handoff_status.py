"""E2E tests for the read-only GET /api/handoff-status endpoint.

The endpoint lists in-progress tidal handoff checkpoints written by the
operator to ``data/handoff_checkpoints/*.json``. It is read-only: GET is
permitted for every role (including viewer), and it must never mutate the
checkpoints directory.
"""

import json
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
ADMIN_TOKEN = "admin-secret-token"
VIEWER_TOKEN = "viewer-secret-token"


def _start_server(tmp_path, *extra_args):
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
        stderr=subprocess.DEVNULL,
        text=True,
    )
    base = server.stdout.readline().strip()
    assert base.startswith("http://127.0.0.1:"), (
        f"Console did not report a listening address: {base!r}"
    )
    return server, base


def _get(base, path, token=None):
    headers = {}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(base + path, headers=headers)
    try:
        with urlopen(req, timeout=5) as response:
            return response.status, json.loads(response.read().decode())
    except HTTPError as error:
        return error.code, json.loads(error.read().decode())


def _write_checkpoint(tmp_path, decision_id, **overrides):
    folder = tmp_path / "handoff_checkpoints"
    folder.mkdir(parents=True, exist_ok=True)
    record = {
        "decisionId": decision_id,
        "direction": "to_inference",
        "status": "in_progress",
        "phase": "training-checkpoint",
        "phaseIndex": 2,
        "totalPhases": 5,
        "updatedAt": "2026-11-30T12:00:00Z",
        "phaseData": {"training-checkpoint": "/ckpt/abc"},
        "attempt": 1,
        **overrides,
    }
    (folder / (decision_id + ".json")).write_text(json.dumps(record), encoding="utf-8")
    return record


def test_handoff_status_empty_directory(tmp_path):
    """No checkpoints directory (and an empty one) both yield an empty list."""
    server, base = _start_server(tmp_path)
    try:
        # Directory does not exist at all.
        status, body = _get(base, "/api/handoff-status")
        assert status == 200
        assert body == {"handoffs": []}

        # Directory exists but is empty.
        (tmp_path / "handoff_checkpoints").mkdir()
        status, body = _get(base, "/api/handoff-status")
        assert status == 200
        assert body == {"handoffs": []}
    finally:
        server.terminate()


def test_handoff_status_lists_checkpoints(tmp_path):
    """Populated directory returns each checkpoint with the documented fields."""
    server, base = _start_server(tmp_path)
    try:
        first = _write_checkpoint(
            tmp_path,
            "d000001-20261130120000",
            direction="to_inference",
            phase="training-release",
            phaseIndex=3,
            lastError="",
        )
        _write_checkpoint(
            tmp_path,
            "d000002-20261130120001",
            direction="to_training",
            phase="scale-inference",
            phaseIndex=1,
            attempt=2,
            lastError="gpu still busy",
        )
        # Non-JSON and non-dict files must be ignored, not crash the endpoint.
        (tmp_path / "handoff_checkpoints" / "corrupt.json").write_text(
            "{not json", encoding="utf-8"
        )
        (tmp_path / "handoff_checkpoints" / "list.json").write_text(
            "[1,2,3]", encoding="utf-8"
        )
        (tmp_path / "handoff_checkpoints" / "notes.txt").write_text(
            "ignored", encoding="utf-8"
        )

        status, body = _get(base, "/api/handoff-status")
        assert status == 200
        handoffs = body["handoffs"]
        assert len(handoffs) == 2
        by_id = {item["decisionId"]: item for item in handoffs}
        assert set(by_id) == {"d000001-20261130120000", "d000002-20261130120001"}

        a = by_id["d000001-20261130120000"]
        for key, value in first.items():
            if key in ("status", "phaseData"):
                continue  # Not part of the documented response shape.
            assert a.get(key) == value, (key, a.get(key), value)

        b = by_id["d000002-20261130120001"]
        assert b["direction"] == "to_training"
        assert b["phase"] == "scale-inference"
        assert b["phaseIndex"] == 1
        assert b["totalPhases"] == 5
        assert b["attempt"] == 2
        assert b["lastError"] == "gpu still busy"
    finally:
        server.terminate()


def test_handoff_status_permissions(tmp_path):
    """GET is read-only: allowed without auth and for the viewer role; it never writes."""
    # (1) Default (no auth): allowed.
    _write_checkpoint(tmp_path, "d000003-20261130120002")
    server, base = _start_server(tmp_path)
    try:
        status, body = _get(base, "/api/handoff-status")
        assert status == 200
        assert len(body["handoffs"]) == 1
        # The endpoint is read-only: the checkpoint file must survive untouched.
        files = sorted(p.name for p in (tmp_path / "handoff_checkpoints").iterdir())
        assert files == ["d000003-20261130120002.json"]
    finally:
        server.terminate()

    # (2) RBAC: viewer can read (GET is not blocked for read-only roles),
    # no token is rejected.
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
        status, body = _get(base, "/api/handoff-status")
        assert status == 401
        assert body["error"]["code"] == "UNAUTHORIZED"

        status, body = _get(base, "/api/handoff-status", token=VIEWER_TOKEN)
        assert status == 200
        assert len(body["handoffs"]) == 1

        status, body = _get(base, "/api/handoff-status", token=ADMIN_TOKEN)
        assert status == 200
        assert len(body["handoffs"]) == 1
    finally:
        server.terminate()
