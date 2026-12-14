"""Tests for the standard request set / SLO contract."""

import pytest

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import benchmark_suite as bs


def test_request_set_hash_is_stable_and_definition_only():
    first = bs.request_set_hash("text-standard-v1")
    second = bs.request_set_hash("text-standard-v1")
    assert first == second
    assert first != bs.request_set_hash("video-standard-v1")


def test_get_request_set_returns_a_copy():
    rs = bs.get_request_set("text-standard-v1")
    rs["concurrencyLadder"].append(999)
    assert 999 not in bs.get_request_set("text-standard-v1")["concurrencyLadder"]


def test_unknown_request_set_is_rejected():
    with pytest.raises(bs.BenchmarkSuiteError) as exc:
        bs.get_request_set("text-standard-v99")
    assert "未知请求集" in str(exc.value)


def test_slo_defaults_and_override():
    assert bs.normalize_slo(None) == bs.DEFAULT_SLO
    merged = bs.normalize_slo({"ttftP95Ms": 800})
    assert merged["ttftP95Ms"] == 800.0
    assert merged["tpotP95Ms"] == bs.DEFAULT_SLO["tpotP95Ms"]


def test_slo_rejects_unknown_and_negative():
    with pytest.raises(bs.BenchmarkSuiteError):
        bs.normalize_slo({"ttft": 100})
    with pytest.raises(bs.BenchmarkSuiteError):
        bs.normalize_slo({"ttftP95Ms": -1})


def test_slo_hash_tracks_threshold_changes():
    a = bs.slo_hash(bs.normalize_slo({"ttftP95Ms": 1000}))
    b = bs.slo_hash(bs.normalize_slo({"ttftP95Ms": 1200}))
    assert a != b


def test_slo_hash_is_order_insensitive():
    a = bs.slo_hash({"ttftP95Ms": 900, "tpotP95Ms": 40, "errorRatePct": 2})
    b = bs.slo_hash({"errorRatePct": 2, "tpotP95Ms": 40, "ttftP95Ms": 900})
    assert a == b


def test_run_id_is_deterministic_per_cell():
    first = bs.single_concurrency_run_id("text-standard-v1", "qwen", 8)
    second = bs.single_concurrency_run_id("text-standard-v1", "qwen", 8)
    other = bs.single_concurrency_run_id("text-standard-v1", "qwen", 16)
    assert first == second != other


def test_assert_same_set_detects_mixture():
    runs = [
        {"requestSetHash": bs.request_set_hash("text-standard-v1")},
        {"requestSetHash": bs.request_set_hash("video-standard-v1")},
    ]
    assert bs.assert_same_set(runs) is None
    assert bs.assert_same_set(runs[:1]) == bs.request_set_hash("text-standard-v1")


def test_every_standard_set_declares_a_ladder_and_reps():
    for rs in bs.list_request_sets():
        assert rs["concurrencyLadder"], rs["setId"]
        assert rs.get("repetitions", 0) >= 1
        assert all(c > 0 for c in rs["concurrencyLadder"])
