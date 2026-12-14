"""Tests for the environment fingerprint.

The contract under test: a missing fact is reported as missing, never inferred,
and a comparison that cannot prove equality never reports ``sameEnv``.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import env_fingerprint as ef


def _no_smi(monkeypatch):
    monkeypatch.setattr(ef, "_smi_query", lambda fields: None)
    monkeypatch.setattr(ef, "_read_torch_version", lambda: None)


def test_without_smi_gpu_info_is_unknown_not_zero(monkeypatch):
    _no_smi(monkeypatch)
    fp = ef.collect(model="m", engine="vllm", engine_version="1.0", precision="fp16")
    assert fp["hardware"]["status"] == "unavailable"
    assert fp["hardware"]["gpuCount"] is None
    assert fp["hardware"]["gpus"] == []
    unknown = {u["field"] for u in fp["unknown"]}
    assert "hardware.gpus" in unknown
    assert "host.driverVersion" in unknown
    assert fp["status"] == "partial"


def test_required_fields_block_when_gpu_unknown(monkeypatch):
    _no_smi(monkeypatch)
    fp = ef.collect(model="m", engine="vllm", precision="fp16")
    missing = {m["field"] for m in ef.missing_required(fp)}
    assert "hardware.gpuCount" in missing
    assert "hardware.gpus[0].model" in missing
    # model/engine/precision were supplied, so they must not be reported missing.
    assert "model.name" not in missing
    assert "framework.engine" not in missing


def test_weights_digest_absence_is_explicit(monkeypatch):
    _no_smi(monkeypatch)
    fp = ef.collect(model="m", engine="vllm", precision="fp16")
    reasons = {u["field"]: u["reason"] for u in fp["unknown"]}
    assert "digest" in reasons["model.weightsDigest"]


def test_hash_ignores_collection_time(monkeypatch):
    _no_smi(monkeypatch)
    a = ef.collect(model="m", engine="vllm", precision="fp16")
    b = ef.collect(model="m", engine="vllm", precision="fp16")
    assert a["hash"] == b["hash"]


def test_hash_changes_with_precision(monkeypatch):
    _no_smi(monkeypatch)
    a = ef.collect(model="m", engine="vllm", precision="fp16")
    b = ef.collect(model="m", engine="vllm", precision="fp8")
    assert a["hash"] != b["hash"]


def test_compare_identical_environments(monkeypatch):
    _no_smi(monkeypatch)
    a = ef.collect(model="m", engine="vllm", engine_version="1.0", precision="fp16")
    b = ef.collect(model="m", engine="vllm", engine_version="1.0", precision="fp16")
    result = ef.compare(a, b)
    assert result["sameEnv"] is True
    assert result["differences"] == []


def test_compare_flags_model_change(monkeypatch):
    _no_smi(monkeypatch)
    a = ef.collect(model="m1", engine="vllm", precision="fp16")
    b = ef.collect(model="m2", engine="vllm", precision="fp16")
    result = ef.compare(a, b)
    assert result["sameEnv"] is False
    assert any(d["field"] == "model.name" for d in result["differences"])


def test_compare_treats_missing_as_unprovable_not_equal(monkeypatch):
    _no_smi(monkeypatch)
    with_digest = ef.collect(model="m", engine="vllm", precision="fp16", weights_digest="sha256:abc")
    without = ef.collect(model="m", engine="vllm", precision="fp16")
    result = ef.compare(with_digest, without)
    assert result["sameEnv"] is False
    assert "model.weightsDigest" in result["unprovable"]


def test_gpu_parsing_from_smi_output(monkeypatch):
    def fake(fields):
        if fields.startswith("uuid"):
            return "GPU-1, NVIDIA A100-SXM4-80GB, 81920\nGPU-2, NVIDIA A100-SXM4-80GB, 81920"
        if fields.startswith("driver_version"):
            return "550.54.15, 12.4"
        return None

    monkeypatch.setattr(ef, "_smi_query", fake)
    monkeypatch.setattr(ef, "_read_torch_version", lambda: None)
    fp = ef.collect(model="m", engine="vllm", precision="fp16")
    assert fp["hardware"]["gpuCount"] == 2
    assert fp["hardware"]["gpus"][0]["model"] == "NVIDIA A100-SXM4-80GB"
    assert fp["hardware"]["gpus"][0]["vramGb"] == 80.0
    assert fp["host"]["driverVersion"] == "550.54.15"
    assert fp["host"]["cudaVersion"] == "12.4"
    missing = {m["field"] for m in ef.missing_required(fp)}
    assert "hardware.gpuCount" not in missing


def test_smi_garbage_does_not_crash(monkeypatch):
    monkeypatch.setattr(ef, "_smi_query", lambda fields: "not,a,valid,row")
    monkeypatch.setattr(ef, "_read_torch_version", lambda: None)
    fp = ef.collect(model="m", engine="vllm", precision="fp16")
    # A 4-column row where column 3 is not a number: vram must be None, not 0.
    assert fp["hardware"]["status"] == "ok"
    assert fp["hardware"]["gpus"][0]["vramGb"] is None
