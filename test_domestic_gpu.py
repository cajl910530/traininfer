"""Tests for the domestic accelerator capability skeleton.

Guarantee under test: a capability probe can never be mistaken for a
performance measurement.
"""

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import domestic_gpu  # noqa: E402
import profiling_store  # noqa: E402


def _stub(monkeypatch, *, command=True, path=True, module=True):
    monkeypatch.setattr(
        domestic_gpu, "_check_command", lambda n: {"check": f"command:{n}", "ok": command, "detail": "stub"}
    )
    monkeypatch.setattr(
        domestic_gpu, "_check_path", lambda p: {"check": f"path:{p}", "ok": path, "detail": "stub"}
    )
    monkeypatch.setattr(
        domestic_gpu, "_check_module", lambda m: {"check": f"module:{m}", "ok": module, "detail": "stub"}
    )


def test_every_adapter_declares_its_own_checks():
    adapters = domestic_gpu.list_adapters()
    ids = {a["adapterId"] for a in adapters}
    assert ids == {"ascend-910b", "hygon-dcu"}
    for adapter in adapters:
        assert adapter["commands"] and adapter["toolkitPaths"]


def test_unknown_adapter_is_rejected():
    with pytest.raises(domestic_gpu.DomesticProbeError):
        domestic_gpu.probe("biren-106")


def test_missing_hardware_reports_not_found(monkeypatch):
    _stub(monkeypatch, command=False, path=False, module=False)
    result = domestic_gpu.probe("ascend-910b")
    assert result["status"] == "not_found"
    assert result["perfMeasured"] is False
    assert "不代表设备不可用" in result["message"]


def test_toolchain_present_without_smoke_is_blocked(monkeypatch):
    _stub(monkeypatch, command=True, path=True, module=True)
    result = domestic_gpu.probe("hygon-dcu")
    assert result["status"] == "blocked"
    assert "未取得跑通证据" in result["message"]


def test_smoke_evidence_is_the_only_path_to_ready(monkeypatch):
    _stub(monkeypatch, command=True, path=True, module=True)
    result = domestic_gpu.probe("ascend-910b", model="qwen3-8b", smoke_passed=True)
    assert result["status"] == "ready"
    assert result["perfMeasured"] is False
    assert any(c["check"] == "smoke:generate" for c in result["checks"])


def test_probe_never_emits_a_performance_number(monkeypatch):
    _stub(monkeypatch, command=True, path=True, module=True)
    result = domestic_gpu.probe("ascend-910b", smoke_passed=True)
    blob = str(result)
    for forbidden in ("tok/s", "tokens/s", "req/s", "ms"):
        assert forbidden not in blob.replace("perfMeasured", "")
    assert "禁止输出" in result["perfMessage"]


def test_probe_is_persisted_without_perf_claim(monkeypatch, tmp_path):
    _stub(monkeypatch, command=True, path=True, module=True)
    result = domestic_gpu.probe("ascend-910b", node="gpu-node-1", smoke_passed=True)
    domestic_gpu.record_probe(result, tmp_path)

    rows = profiling_store.read_device_capabilities(tmp_path / "profiling.db")
    assert len(rows) == 1
    assert rows[0]["adapter_id"] == "ascend-910b"
    assert rows[0]["status"] == "ready"
    assert rows[0]["perf_measured"] == 0
    assert rows[0]["node"] == "gpu-node-1"


def test_latest_probe_wins(monkeypatch, tmp_path):
    _stub(monkeypatch, command=False, path=False, module=False)
    domestic_gpu.record_probe(domestic_gpu.probe("ascend-910b"), tmp_path)
    _stub(monkeypatch, command=True, path=True, module=True)
    domestic_gpu.record_probe(domestic_gpu.probe("ascend-910b", smoke_passed=True), tmp_path)

    rows = profiling_store.read_device_capabilities(tmp_path / "profiling.db")
    assert len(rows) == 1
    assert rows[0]["status"] == "ready"


def test_capability_source_must_be_known(tmp_path):
    with pytest.raises(profiling_store.ProfilingStoreError):
        profiling_store.record_device_capability(
            {"adapter_id": "x", "status": "ready", "source": "guessed"}, tmp_path / "p.db"
        )
