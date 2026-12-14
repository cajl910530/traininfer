"""Tests for metric tiering, three-layer comparison and recommendation.

The invariants protected here:
  * a missing key metric yields ``insufficient_evidence`` — never a recommendation;
  * comparisons refuse to run across mismatched basis fields;
  * a recommendation never extrapolates from a higher concurrency than requested.
"""

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import benchmark_suite as bs  # noqa: E402
import perf_profile as pp  # noqa: E402

SET_HASH = bs.request_set_hash("text-standard-v1")
SLO = bs.normalize_slo({"ttftP95Ms": 1000, "tpotP95Ms": 50, "errorRatePct": 1})


def fingerprint(model="qwen3-8b", gpu="A100", precision="fp16", unknown=None):
    return {
        "version": 1,
        "hardware": {"gpuCount": 1, "gpus": [{"uuid": "GPU-1", "model": gpu, "vramGb": 80}], "topology": None},
        "host": {"os": "Linux", "driverVersion": "550.54", "cudaVersion": "12.4"},
        "framework": {"engine": "vllm", "engineVersion": "0.6.3", "torchVersion": "2.4"},
        "model": {"name": model, "weightsDigest": "sha256:abc"},
        "precision": precision,
        "parallel": {"tp": 1, "pp": 1, "dp": 1},
        "unknown": unknown or [],
        "status": "ok" if not unknown else "partial",
        "hash": "deadbeef",
    }


def make_run(**overrides):
    run = {
        "runId": "run-1",
        "workload": "text",
        "model": "qwen3-8b",
        "precision": "fp16",
        "engine": "vllm",
        "engineVersion": "0.6.3",
        "deviceModel": "A100",
        "gpuCount": 1,
        "concurrency": 8,
        "requestSetId": "text-standard-v1",
        "requestSetHash": SET_HASH,
        "fingerprintHash": "deadbeef",
        "fingerprint": fingerprint(),
        "slo": dict(SLO),
        "throughputRps": 10.0,
        "outputTokensPerSecond": 1000.0,
        "goodputRps": 9.0,
        "goodputTokensPerSecond": 900.0,
        "sloAttainment": 0.9,
        "errorRatePct": 0.0,
        "queueP95Ms": 100.0,
        "ttftP50Ms": 80.0,
        "ttftP95Ms": 200.0,
        "ttftP99Ms": 300.0,
        "tpotP50Ms": 5.0,
        "tpotP95Ms": 8.0,
        "requestCount": 60,
        "errorCount": 0,
        "outputTokensTotal": 6000,
        "wallSeconds": 30.0,
        "costCny": 1.0,
        "costPerMillionGoodTokens": 0.5,
        "source": "measured",
    }
    run.update(overrides)
    return run


# ---------------------------------------------------------------------------
# Evidence gate
# ---------------------------------------------------------------------------
def test_complete_measured_run_is_selectable():
    verdict = pp.evaluate_run(make_run())
    assert verdict["status"] == "ok"
    assert verdict["missing"] == []


def test_missing_queue_time_blocks_selection():
    verdict = pp.evaluate_run(make_run(queueP95Ms=None))
    assert verdict["status"] == "insufficient_evidence"
    assert any(m["field"] == "queueP95Ms" for m in verdict["missing"])


def test_missing_goodput_blocks_selection():
    verdict = pp.evaluate_run(make_run(goodputTokensPerSecond=None))
    assert verdict["status"] == "insufficient_evidence"
    assert any(m["field"] == "goodputTokensPerSecond" for m in verdict["missing"])


def test_throughput_never_substitutes_for_goodput():
    # Total throughput present, goodput absent -> still not evidence.
    verdict = pp.evaluate_run(make_run(goodputRps=None, goodputTokensPerSecond=None))
    assert verdict["status"] == "insufficient_evidence"


def test_demo_source_is_excluded():
    verdict = pp.evaluate_run(make_run(source="demo"))
    assert verdict["status"] == "insufficient_evidence"
    assert any(m["field"] == "source" for m in verdict["missing"])


def test_missing_request_set_hash_blocks_selection():
    verdict = pp.evaluate_run(make_run(requestSetHash=None))
    assert any(m["field"] == "requestSetHash" for m in verdict["missing"])


def test_incomplete_fingerprint_blocks_selection():
    fp = fingerprint()
    fp["hardware"]["gpus"] = []
    verdict = pp.evaluate_run(make_run(fingerprint=fp))
    fields = {m["field"] for m in verdict["missing"]}
    assert "hardware.gpus[0].model" in fields


def test_selectable_runs_reports_exclusions():
    graded = pp.selectable_runs([make_run(), make_run(runId="r2", source="demo")])
    assert len(graded["usable"]) == 1
    assert graded["excluded"][0]["runId"] == "r2"


# ---------------------------------------------------------------------------
# Comparison layers
# ---------------------------------------------------------------------------
def test_device_layer_compares_goodput_and_flags_winner():
    result = pp.compare(
        "device",
        [
            make_run(runId="a", deviceModel="A100", goodputTokensPerSecond=900.0),
            make_run(runId="b", deviceModel="H100", goodputTokensPerSecond=1800.0),
        ],
    )
    assert result["status"] == "ok"
    assert result["best"] == "H100"
    by_group = {g["group"]: g for g in result["groups"]}
    # Delta is measured against the slowest group so gains read as positive.
    assert by_group["H100"]["deltaPct"] == 100.0
    assert by_group["A100"]["deltaPct"] == 0.0
    assert [g["group"] for g in result["groups"]] == ["H100", "A100"]


def test_device_layer_refuses_mixed_precision():
    result = pp.compare(
        "device",
        [
            make_run(runId="a", deviceModel="A100", precision="fp16"),
            make_run(runId="b", deviceModel="H100", precision="fp8"),
        ],
    )
    assert result["status"] == "incomparable"
    assert any(item["field"] == "precision" for item in result["incomparable"])


def test_device_layer_refuses_mixed_request_sets():
    other = bs.request_set_hash("video-standard-v1")
    result = pp.compare(
        "device",
        [
            make_run(runId="a", deviceModel="A100"),
            make_run(runId="b", deviceModel="H100", requestSetHash=other),
        ],
    )
    assert result["status"] == "incomparable"
    assert any(item["field"] == "requestSetHash" for item in result["incomparable"])


def test_single_group_is_not_a_comparison():
    result = pp.compare(
        "device",
        [
            make_run(runId="a", deviceModel="A100"),
            make_run(runId="a2", deviceModel="A100", concurrency=16),
        ],
    )
    assert result["status"] == "single_group"


def test_layer_without_usable_runs_reports_no_evidence():
    result = pp.compare("device", [make_run(source="demo")])
    assert result["status"] == "no_evidence"


def test_engine_layer_groups_by_engine_version():
    result = pp.compare(
        "engine",
        [
            make_run(runId="a", engine="vllm", engineVersion="0.6.3", goodputTokensPerSecond=900.0),
            make_run(runId="b", engine="vllm", engineVersion="0.7.0", goodputTokensPerSecond=1200.0),
        ],
    )
    assert result["status"] == "ok"
    assert result["best"] == "vllm@0.7.0"


def test_business_layer_prefers_lower_cost():
    result = pp.compare(
        "business",
        [
            make_run(runId="a", deviceModel="A100", costPerMillionGoodTokens=0.8),
            make_run(runId="b", deviceModel="H100", costPerMillionGoodTokens=0.3),
        ],
    )
    assert result["status"] == "ok"
    assert result["best"] == "H100"
    assert result["groups"][0]["group"] == "H100"
    # Saving shows as a negative delta against the most expensive option.
    assert result["groups"][0]["deltaPct"] == pytest.approx(-62.5, abs=0.01)


def test_business_layer_requires_matching_slo():
    result = pp.compare(
        "business",
        [
            make_run(runId="a", deviceModel="A100"),
            make_run(
                runId="b",
                deviceModel="H100",
                slo=bs.normalize_slo({"ttftP95Ms": 2000, "tpotP95Ms": 50, "errorRatePct": 1}),
            ),
        ],
    )
    assert result["status"] == "incomparable"
    assert any(item["field"] == "sloHash" for item in result["incomparable"])


def test_business_layer_missing_cost_is_excluded():
    result = pp.compare(
        "business",
        [
            make_run(runId="a", deviceModel="A100", costPerMillionGoodTokens=None),
            make_run(runId="b", deviceModel="H100", costPerMillionGoodTokens=0.3),
        ],
    )
    # Cost is optional in the required-metric gate, but the business layer
    # cannot rank with a missing value -> single group, not a fake win.
    assert result["status"] == "single_group"


# ---------------------------------------------------------------------------
# Recommendation
# ---------------------------------------------------------------------------
def test_recommend_scales_from_measured_unit():
    result = pp.recommend([make_run(concurrency=8)], concurrency=32, slo=SLO, model="qwen3-8b")
    assert result["status"] == "ok"
    rec = result["recommendation"]
    assert rec["replicas"] == 4
    assert rec["totalGpus"] == 4
    assert rec["basisConcurrency"] == 8
    assert rec["predictedThroughputRps"] == pytest.approx(36.0)


def test_recommend_never_extrapolates_downwards():
    result = pp.recommend([make_run(concurrency=32)], concurrency=4, slo=SLO, model="qwen3-8b")
    assert result["status"] == "insufficient_evidence"
    assert any(e.get("reason") == "concurrency_above_target" for e in result["excluded"])


def test_recommend_picks_highest_basis_below_target():
    result = pp.recommend(
        [
            make_run(runId="c8", concurrency=8, goodputRps=9.0),
            make_run(runId="c16", concurrency=16, goodputRps=15.0),
        ],
        concurrency=32,
        slo=SLO,
        model="qwen3-8b",
    )
    assert result["recommendation"]["basisRunId"] == "c16"
    assert result["recommendation"]["replicas"] == 2


def test_recommend_rejects_slo_violation():
    run = make_run(concurrency=8, ttftP95Ms=2500.0)
    result = pp.recommend([run], concurrency=16, slo=SLO, model="qwen3-8b")
    assert result["status"] == "insufficient_evidence"
    assert any(e.get("reason") == "slo_not_met" for e in result["excluded"])


def test_recommend_requires_measured_evidence():
    result = pp.recommend([make_run(source="demo")], concurrency=16, slo=SLO, model="qwen3-8b")
    assert result["status"] == "insufficient_evidence"


def test_recommend_applies_reserve_headroom():
    result = pp.recommend([make_run(concurrency=8)], concurrency=16, slo=SLO, model="qwen3-8b", reserve=0.5)
    assert result["recommendation"]["replicas"] == 4


def test_recommend_p99_requires_explicit_p99_bound():
    slo = bs.normalize_slo({"ttftP95Ms": 1000, "ttftP99Ms": 400, "tpotP95Ms": 50, "errorRatePct": 1})
    run = make_run(concurrency=8, ttftP95Ms=200.0, ttftP99Ms=900.0)
    result = pp.recommend([run], concurrency=8, slo=slo, model="qwen3-8b", ttft_percentile="p99")
    # p95 looks fine, but the stated p99 bound of 400ms is violated.
    assert result["status"] == "insufficient_evidence"


def test_recommend_does_not_mix_models():
    result = pp.recommend(
        [make_run(model="other-model")], concurrency=8, slo=SLO, model="qwen3-8b"
    )
    assert result["status"] == "insufficient_evidence"


def test_confidence_drops_for_below_target_basis():
    near = pp.recommend([make_run(concurrency=16)], concurrency=16, slo=SLO, model="qwen3-8b")
    far = pp.recommend([make_run(concurrency=4)], concurrency=64, slo=SLO, model="qwen3-8b")
    assert near["recommendation"]["confidence"] > far["recommendation"]["confidence"]


def test_confidence_breakdown_names_penalties():
    run = make_run(concurrency=4, requestCount=10)
    breakdown = pp.confidence_breakdown(run, target=32, reserve=0.7)
    reasons = " ".join(p["reason"] for p in breakdown["penalties"])
    assert "采样请求数少于 30" in reasons
    assert "线性外推" in reasons
    assert breakdown["value"] == pp._confidence(run, 32, 0.7)


def test_invalid_layer_and_params_rejected():
    with pytest.raises(ValueError):
        pp.compare("hardware", [])
    with pytest.raises(ValueError):
        pp.recommend([], concurrency=0)
    with pytest.raises(ValueError):
        pp.recommend([], concurrency=8, reserve=1.5)
    with pytest.raises(ValueError):
        pp.recommend([], concurrency=8, ttft_percentile="p50")
