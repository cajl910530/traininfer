"""Cross-language contract test: console /api/capacity <-> Go tidal-decision.

The Go operator's tidal decision engine (``operator/cmd/tidal-decision``) calls
``GET /api/capacity?model=&pool=&modelRevision=&gpusPerReplica=`` and expects:

  * HTTP 200 + a SINGLE camelCase ``tidal.CapacityRecord`` object (NOT the
    paginated ``{"items": ...}`` envelope), followed by client-side
    ``Validate()`` + ``Match()``; or
  * HTTP 404 + ``{"error":{"reasonCode": ...}}`` when nothing matches.

This test boots the *real* console HTTP server (``console.server.Handler`` on a
free port, SQLite-backed store in a temp dir) and drives it over real HTTP. It
then re-implements Go's ``CapacityRecord.Validate()`` + ``Match()`` checks in
Python so the assertions are faithful to the Go contract anchor
(``operator/internal/tidal/capacity.go``). No mocks of the server, no
monkeypatching of ``subprocess``.
"""

import importlib.util
import json
import sys
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------------------
# Server bootstrap: import console/server.py (needs console/ on sys.path for
# its sibling imports) and run its real Handler on a random local port.
# ---------------------------------------------------------------------------
def _load_console_module():
    console_dir = str(ROOT / "console")
    if console_dir not in sys.path:
        sys.path.insert(0, console_dir)
    spec = importlib.util.spec_from_file_location(
        "console_server_gocontract", ROOT / "console" / "server.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def console_server(tmp_path):
    """Boot the real console server in-process; yield the base URL, then stop."""
    console = _load_console_module()
    console.DATA = tmp_path  # fresh SQLite-backed store
    console._set_store(console.ConsoleStore(tmp_path))
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), console.Handler)
    # Origin gate: with auth-mode none the POST Origin must be in the allowlist.
    console.ALLOWED_ORIGINS = frozenset({f"http://127.0.0.1:{httpd.server_port}"})
    console.AUDIT_PATH = None
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_port}"
    httpd.shutdown()
    httpd.server_close()


# ---------------------------------------------------------------------------
# HTTP helpers (real network, no mocks)
# ---------------------------------------------------------------------------
def _post(base, path, body, origin):
    data = json.dumps(body).encode()
    req = Request(
        base + path,
        data=data,
        headers={"Content-Type": "application/json", "Origin": origin},
        method="POST",
    )
    try:
        with urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except HTTPError as error:
        payload = error.read()
        return error.code, (json.loads(payload.decode()) if payload else None)


def _get(base, path):
    try:
        with urlopen(base + path, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except HTTPError as error:
        payload = error.read()
        return error.code, (json.loads(payload.decode()) if payload else None)


# ---------------------------------------------------------------------------
# Faithful re-implementation of Go's tidal.CapacityRecord checks
# (operator/internal/tidal/capacity.go Validate + Match)
# ---------------------------------------------------------------------------
def go_validate(rec: dict):
    """Mirror of Go *CapacityRecord.Validate(). Returns error string or None."""
    if rec.get("schemaVersion") != 1:
        return f"unsupported schema version {rec.get('schemaVersion')}"
    if not rec.get("recordId"):
        return "missing recordId"
    if not rec.get("modelName"):
        return "missing modelName"
    if not rec.get("modelRevision"):
        return "missing modelRevision"
    if not rec.get("pool"):
        return "missing pool"
    gpus = rec.get("gpusPerReplica")
    if not isinstance(gpus, int) or isinstance(gpus, bool) or not (1 <= gpus <= 8):
        return f"gpusPerReplica {gpus} out of range 1-8"
    rps = rec.get("rpsPerReplica")
    if not isinstance(rps, (int, float)) or isinstance(rps, bool) or rps <= 0:
        return f"invalid rpsPerReplica {rps}"
    succeeded = rec.get("succeeded", 0)
    requests = rec.get("requests", 0)
    if succeeded < 0 or succeeded > requests:
        return f"succeeded {succeeded} > requests {requests}"
    if rec.get("recordSource") != "benchmark":
        return f"unsupported recordSource {rec.get('recordSource')!r}"
    if rec.get("status") != "active":
        return f"record not active: {rec.get('status')}"
    return None


def go_match(rec: dict, model: str, pool: str, revision: str, gpus: int):
    """Mirror of Go *CapacityRecord.Match(want). Returns error string or None."""
    if rec.get("modelName") != model:
        return f"model mismatch: record={rec.get('modelName')!r} want={model!r}"
    if rec.get("modelRevision") != revision:
        return (
            f"revision mismatch: record={rec.get('modelRevision')!r} want={revision!r}"
        )
    if rec.get("pool") != pool:
        return f"pool mismatch: record={rec.get('pool')!r} want={pool!r}"
    if rec.get("gpusPerReplica") != gpus:
        return (
            f"gpusPerReplica mismatch: record={rec.get('gpusPerReplica')} want={gpus}"
        )
    return None


# The exact camelCase keys Go's tidal.CapacityRecord declares as json tags.
GO_RECORD_FIELDS = {
    "schemaVersion",
    "recordId",
    "modelName",
    "modelRevision",
    "runtimeImage",
    "runtimeImageId",
    "pool",
    "acceleratorModel",
    "gpusPerReplica",
    "runtimeArgsSha256",
    "concurrency",
    "maxTokens",
    "targetRps",
    "requestSha256",
    "ttftLimitMs",
    "rpsPerReplica",
    "observedRps",
    "ttftMs",
    "latencyMs",
    "sloPassRate",
    "succeeded",
    "requests",
    "runId",
    "recordedAt",
    "recordSource",
    "status",
    "maxAgeHours",
}


# ---------------------------------------------------------------------------
# Fixtures for the Go-shaped record
# ---------------------------------------------------------------------------
def _go_create_payload():
    """A Go-shaped (camelCase) capacity record to POST to /api/capacity."""
    return {
        "benchmark": {
            "runId": "run-go-0001",
            "concurrency": 8,
            "requests": 1000,
            "succeeded": 980,
            "failed": 12,
            "cancelled": 0,
            "dropped": 8,
            "targetRps": 30.0,
            "requestsPerSecond": 25.0,
            "sloGoodputRps": 25.0,
            "ttftLimitMs": 2000,
            "sloPassRate": 0.98,
            "ttftMs": {"p50": 120.0, "p95": 900.0, "p99": 1500.0},
            "latencyMs": {"p50": 450.0, "p95": 2100.0, "p99": 3400.0},
        },
        "modelName": "llama-3b",
        "modelRevision": "rev-7",
        "pool": "nvidia-a100",
        "gpusPerReplica": 2,
        "recordSource": "benchmark",
        "status": "active",
        "schemaVersion": 1,
        "runtimeImage": "vllm:0.6.0",
        "runtimeImageId": "img-abc",
        "acceleratorModel": "nvidia-a100",
        "runtimeArgsSha256": "sha256:" + "r" * 64,
        "requestSha256": "sha256:" + "q" * 64,
        "maxTokens": 512,
        "observedRps": 25.0,
        "succeeded": 980,
        "requests": 1000,
        "recordedAt": "2026-01-05T00:00:00Z",
        "maxAgeHours": 336,
        # snake identity fields so console validation (validate) also passes:
        "model_version": "rev-7",
        "device": "nvidia-a100",
        "image_digest": "vllm:0.6.0",
        "request_set": "sha256:" + "q" * 64,
        "metadata": {"params": {"maxTokens": 512, "tensorParallel": 2}},
    }


def test_go_contract_match_returns_single_camelcase_record(console_server):
    base = console_server
    origin = base

    status, created = _post(base, "/api/capacity", _go_create_payload(), origin)
    assert status == 201, created
    # create response stays snake_case (existing console consumer contract)
    assert "model_version" in created and created["model_version"] == "rev-7"

    # The Go fetch: the exact four query keys operator sends.
    status, body = _get(
        base,
        "/api/capacity"
        "?model=llama-3b&pool=nvidia-a100"
        "&modelRevision=rev-7&gpusPerReplica=2",
    )
    assert status == 200, body

    # Go does json.Unmarshal into a single struct -> body must be a single
    # object, NOT the paginated {"items": ...} envelope.
    assert isinstance(body, dict), f"expected single record, got {type(body)}"
    assert "items" not in body, "must not return the paginated envelope"
    assert "total" not in body

    # It must carry the exact camelCase fields Go's struct declares.
    assert GO_RECORD_FIELDS.issubset(body.keys()), (
        f"missing Go fields: {GO_RECORD_FIELDS - set(body.keys())}"
    )

    # Faithful Go Validate() must pass on what we returned.
    verr = go_validate(body)
    assert verr is None, f"Go Validate() would fail: {verr}"

    # Faithful Go Match(want) must pass against the same query keys.
    merr = go_match(
        body, model="llama-3b", pool="nvidia-a100", revision="rev-7", gpus=2
    )
    assert merr is None, f"Go Match() would fail: {merr}"

    # Spot-check the driving value the decision engine backfills.
    assert body["rpsPerReplica"] == 25.0
    assert body["succeeded"] == 980
    assert body["requests"] == 1000
    assert body["recordSource"] == "benchmark"
    assert body["status"] == "active"
    assert body["schemaVersion"] == 1


def test_go_contract_404_when_no_match(console_server):
    base = console_server
    _post(base, "/api/capacity", _go_create_payload(), base)

    # Non-matching model -> 404 with a machine-readable reasonCode.
    status, body = _get(
        base,
        "/api/capacity"
        "?model=no-such-model&pool=nvidia-a100"
        "&modelRevision=rev-7&gpusPerReplica=2",
    )
    assert status == 404, body
    error = body["error"]
    assert error["reasonCode"] == "capacity_not_found"

    # A different revision / pool / gpus must also 404.
    for qs in (
        "?model=llama-3b&pool=nvidia-a100&modelRevision=rev-9&gpusPerReplica=2",
        "?model=llama-3b&pool=other-pool&modelRevision=rev-7&gpusPerReplica=2",
        "?model=llama-3b&pool=nvidia-a100&modelRevision=rev-7&gpusPerReplica=4",
    ):
        status, body = _get(base, "/api/capacity" + qs)
        assert status == 404, (qs, body)
        assert body["error"]["reasonCode"] == "capacity_not_found", (qs, body)


def test_go_contract_legacy_snake_record_backfills(console_server):
    """A legacy snake-only record (no Go fields) must still be servable to Go:
    to_go_json() backfills modelName/pool/status/recordSource/schemaVersion so
    Go Validate()+Match() pass."""
    base = console_server
    origin = base
    legacy = {
        "benchmark": {
            "runId": "run-legacy",
            "concurrency": 4,
            "requests": 100,
            "succeeded": 100,
            "failed": 0,
            "cancelled": 0,
            "dropped": 0,
            "targetRps": 10.0,
            "requestsPerSecond": 9.0,
            "sloGoodputRps": 9.0,
            "ttftLimitMs": 1500,
            "sloPassRate": 0.95,
            "ttftMs": {"p50": 100.0, "p95": 800.0, "p99": 1200.0},
            "latencyMs": {"p50": 400.0, "p95": 2000.0, "p99": 3000.0},
        },
        "model_version": "legacy-model",
        "device": "legacy-pool",
        "image_digest": "vllm@sha256:" + "c" * 64,
        "request_set": "sha256:" + "d" * 64,
    }
    status, _ = _post(base, "/api/capacity", legacy, origin)
    assert status == 201

    # Go queries with the (backfilled) identity: modelName=model_version,
    # pool=device, modelRevision=model_version, gpusPerReplica defaults to 1.
    status, body = _get(
        base,
        "/api/capacity"
        "?model=legacy-model&pool=legacy-pool"
        "&modelRevision=legacy-model&gpusPerReplica=1",
    )
    assert status == 200, body
    assert body["modelName"] == "legacy-model"
    assert body["pool"] == "legacy-pool"
    assert body["modelRevision"] == "legacy-model"
    assert body["gpusPerReplica"] == 1
    assert body["schemaVersion"] == 1
    assert body["recordSource"] == "benchmark"
    assert body["status"] == "active"
    assert go_validate(body) is None, f"Go Validate() would fail: {go_validate(body)}"
    assert go_match(body, "legacy-model", "legacy-pool", "legacy-model", 1) is None


def test_legacy_list_path_unchanged(console_server):
    """Without Go keys, /api/capacity keeps its snake filter + paginated envelope."""
    base = console_server
    _post(base, "/api/capacity", _go_create_payload(), base)
    _post(
        base, "/api/capacity", _go_create_payload(), base
    )  # would 409 on id? no: id is server-generated uuid
    status, listing = _get(base, "/api/capacity")
    assert status == 200
    assert "items" in listing and "total" in listing
    assert listing["total"] >= 1
    # snake filter still works
    status, filtered = _get(base, "/api/capacity?model_version=rev-7")
    assert status == 200
    assert "items" in filtered
    assert all(item["model_version"] == "rev-7" for item in filtered["items"])
