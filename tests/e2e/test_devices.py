"""E2E tests for the heterogeneous device abstraction layer API.

Covers GET /api/devices/profiles (configured profiles) and
GET /api/devices/topology (node annotation read, empty when no node).
"""

import json
import os
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]


def _start_console(tmp_path, extra_env=None):
    """Start the console server, optionally injecting env vars. Returns (Popen, base_url)."""
    cmd = [sys.executable, "console/server.py", "--port", "0", "--data", str(tmp_path)]
    env = dict(os.environ)
    if extra_env:
        env.update(extra_env)
    process = subprocess.Popen(
        cmd,
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    base = process.stdout.readline().strip()
    return process, base


def _request(base, path):
    """GET a path and return (status, parsed_body)."""
    req = Request(
        base + path, headers={"Content-Type": "application/json", "Origin": base}
    )
    try:
        with urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode())
    except HTTPError as error:
        return error.code, json.loads(error.read().decode())


SAMPLE_PROFILES = {
    "profiles": [
        {
            "vendor": "nvidia",
            "model": "A100-80GB",
            "totalMemoryGB": 80,
            "interconnect": "nvlink",
            "migCapable": True,
            "vgpcapable": True,
            "resourceName": "nvidia.com/gpu",
        },
        {
            "vendor": "ascend",
            "model": "Ascend910B",
            "totalMemoryGB": 64,
            "interconnect": "hccs",
            "migCapable": False,
            "vgpcapable": False,
            "resourceName": "huawei.com/Ascend910",
        },
    ]
}


def test_profiles_returns_configured_list_via_env(tmp_path):
    """Profiles injected via DEVICE_PROFILES_JSON env var are returned."""
    server, base = _start_console(
        tmp_path,
        {
            "DEVICE_PROFILES_JSON": json.dumps(SAMPLE_PROFILES),
            "DEVICE_DEFAULT_RESOURCE": "nvidia.com/gpu",
        },
    )
    try:
        status, body = _request(base, "/api/devices/profiles")
        assert status == 200
        assert body["total"] == 2
        assert body["defaultResource"] == "nvidia.com/gpu"
        assert [p["model"] for p in body["items"]] == ["A100-80GB", "Ascend910B"]
        assert body["items"][0]["migCapable"] is True
    finally:
        server.terminate()


def test_profiles_reads_data_file(tmp_path):
    """Profiles loaded from DATA/device_profiles.json when no env var is set."""
    (tmp_path / "device_profiles.json").write_text(
        json.dumps(SAMPLE_PROFILES, ensure_ascii=False), encoding="utf-8"
    )
    server, base = _start_console(tmp_path)
    try:
        status, body = _request(base, "/api/devices/profiles")
        assert status == 200
        assert body["total"] == 2
        assert {p["vendor"] for p in body["items"]} == {"nvidia", "ascend"}
    finally:
        server.terminate()


def test_profiles_empty_when_unconfigured(tmp_path):
    """No env var and no file -> 200 with an empty list and a default resource."""
    server, base = _start_console(tmp_path)
    try:
        status, body = _request(base, "/api/devices/profiles")
        assert status == 200
        assert body["items"] == []
        assert body["total"] == 0
        assert body["defaultResource"] == "nvidia.com/gpu"
    finally:
        server.terminate()


def test_topology_without_node_returns_empty(tmp_path):
    """GET /api/devices/topology with no node param -> 200 with empty nodes/links."""
    server, base = _start_console(tmp_path)
    try:
        status, body = _request(base, "/api/devices/topology")
        assert status == 200
        assert body["node"] is None
        assert body["nodes"] == []
        assert body["links"] == []
    finally:
        server.terminate()
