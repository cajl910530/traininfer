#!/usr/bin/env python3
"""Tests for the business-side sampler.

The sampler's value is that a number only appears when a real endpoint said it,
so the refusal paths matter as much as the happy path.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))
sys.path.insert(0, str(ROOT / "scripts" / "collect"))

import business_sampler as bs  # noqa: E402

VLLM_METRICS = """
# HELP vllm:request_success_total Count of successfully processed requests.
# TYPE vllm:request_success_total counter
vllm:request_success_total{model_name="qwen3-coder:30b"} 120.0
vllm:request_failure_total{model_name="qwen3-coder:30b"} 3.0
vllm:request_aborted_total{model_name="qwen3-coder:30b"} 1.0
# TYPE vllm:time_to_first_token_seconds histogram
vllm:time_to_first_token_seconds_bucket{le="0.1"} 10.0
vllm:time_to_first_token_seconds_bucket{le="0.2"} 60.0
vllm:time_to_first_token_seconds_bucket{le="0.4"} 110.0
vllm:time_to_first_token_seconds_bucket{le="+Inf"} 120.0
# TYPE vllm:inter_token_latency_seconds histogram
vllm:inter_token_latency_seconds_bucket{le="0.01"} 30.0
vllm:inter_token_latency_seconds_bucket{le="0.02"} 100.0
vllm:inter_token_latency_seconds_bucket{le="+Inf"} 120.0
"""


def fetcher_from(mapping):
    def fetch(url):
        for suffix, payload in mapping.items():
            if url.endswith(suffix):
                return payload
        raise bs.BusinessSampleError(f"unexpected url {url}")

    return fetch


def config(tmp_path, **kwargs):
    return bs.BusinessSamplerConfig(
        provider="vllm",
        endpoint="http://vllm:8000",
        data_dir=tmp_path,
        **kwargs,
    )


# ---------------------------------------------------------------------------
# parsing
# ---------------------------------------------------------------------------


def test_parse_prometheus_keeps_simple_and_labelled_samples():
    samples = bs.parse_prometheus(VLLM_METRICS)
    names = {s["name"] for s in samples}
    assert "vllm:request_success_total" in names
    labelled = next(s for s in samples if s["name"] == "vllm:request_success_total")
    assert labelled["labels"]["model_name"] == "qwen3-coder:30b"
    assert labelled["value"] == 120.0


def test_parse_prometheus_skips_comments_and_garbage():
    samples = bs.parse_prometheus("# just a comment\nnot-a-metric\nmetric 1\n")
    assert samples == [{"name": "metric", "labels": {}, "value": 1.0}]


def test_histogram_quantile_prometheus_algorithm():
    buckets = [(0.1, 10.0), (0.2, 60.0), (0.4, 118.0), (float("inf"), 120.0)]
    # 120 samples -> rank 114 falls inside the 0.4 bucket, so interpolate.
    assert bs.histogram_quantile(0.95, buckets) == pytest.approx(0.386, abs=1e-3)


def test_histogram_quantile_past_last_finite_bucket_uses_its_bound():
    buckets = [(0.1, 10.0), (0.2, 60.0), (0.4, 110.0), (float("inf"), 120.0)]
    # Rank 114 lands in the +Inf bucket; a finite answer cannot be invented.
    assert bs.histogram_quantile(0.95, buckets) == 0.4


def test_histogram_quantile_without_inf_bucket_is_unknown():
    assert bs.histogram_quantile(0.95, [(0.1, 10.0)]) is None
    assert bs.histogram_quantile(0.95, []) is None


def test_histogram_quantile_with_zero_total_is_unknown():
    assert bs.histogram_quantile(0.95, [(0.1, 0.0), (float("inf"), 0.0)]) is None


# ---------------------------------------------------------------------------
# summaries
# ---------------------------------------------------------------------------


def test_vllm_summary_counts_requests_and_errors():
    summary = bs.summarise_vllm(bs.parse_prometheus(VLLM_METRICS))
    assert summary["requests_total"] == 124
    assert summary["errors_total"] == 4
    # rank 114 of 120 lands in +Inf, so the last finite bucket bound (0.4s) is used.
    assert summary["ttft_p95_ms"] == pytest.approx(400.0, abs=1.0)
    assert summary["tpot_p95_ms"] is not None


def test_vllm_without_known_metrics_is_refused():
    with pytest.raises(bs.BusinessSampleError):
        bs.summarise_vllm(bs.parse_prometheus("some_other_metric 1\n"))


def test_comfyui_summary_counts_successful_prompts():
    history = {
        "p1": {"status": {"status_str": "success", "messages": [["execution_success", {"timestamp": 1}]]}},
        "p2": {"status": {"status_str": "success", "messages": []}},
    }
    summary = bs.summarise_comfyui(history)
    assert summary["workload"] == "video"
    assert summary["requests_total"] == 2


def test_comfyui_without_successes_is_refused():
    with pytest.raises(bs.BusinessSampleError):
        bs.summarise_comfyui({"p1": {"status": {"status_str": "error"}}})


def test_dcgm_summary_reads_gpu_metrics():
    from_text = "DCGM_FI_DEV_GPU_UTIL 73\nDCGM_FI_DEV_POWER_USAGE 210.5\n"
    summary = bs.summarise_dcgm(bs.parse_prometheus(from_text))
    assert summary["raw"]["gpuUtilization"] == 73.0
    assert summary["raw"]["powerW"] == pytest.approx(210.5)


def test_dcgm_without_metrics_is_refused():
    with pytest.raises(bs.BusinessSampleError):
        bs.summarise_dcgm(bs.parse_prometheus("vllm:request_success_total 1\n"))


def test_custom_mapping_reads_dotted_paths():
    payload = {"data": {"calls": 500, "ttftP95": 320, "revenue": 88.5}}
    summary = bs.summarise_custom(
        payload,
        {"requests_total": "data.calls", "ttft_p95_ms": "data.ttftP95", "revenue": "data.revenue"},
    )
    assert summary["requests_total"] == 500
    assert summary["ttft_p95_ms"] == 320
    assert summary["revenue"] == 88.5


def test_custom_mapping_refuses_empty_result():
    with pytest.raises(bs.BusinessSampleError):
        bs.summarise_custom({"data": {}}, {"requests_total": "data.calls"})


# ---------------------------------------------------------------------------
# end to end
# ---------------------------------------------------------------------------


def read_metrics(db_path):
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute("SELECT * FROM service_metrics")]


def read_revenue(db_path):
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute("SELECT * FROM revenue_data")]


def test_sample_is_persisted_as_measured(tmp_path):
    report = bs.collect_once(config(tmp_path), fetcher=fetcher_from({"/metrics": VLLM_METRICS}))
    assert report["written"][0]["requestsTotal"] == 124
    rows = read_metrics(tmp_path / "profiling.db")
    assert len(rows) == 1
    assert rows[0]["source"] == "measured"
    assert rows[0]["errors_total"] == 4


def test_revenue_requires_a_price_table(tmp_path):
    report = bs.collect_once(config(tmp_path), fetcher=fetcher_from({"/metrics": VLLM_METRICS}))
    assert report["revenue"] is None
    assert report["revenueStatus"] == "no_price_table"
    assert read_revenue(tmp_path / "profiling.db") == []


def test_revenue_uses_price_times_measured_requests(tmp_path):
    price_file = tmp_path / "prices.json"
    price_file.write_text(json.dumps({"qwen3-coder:30b": 0.5}), encoding="utf-8")
    report = bs.collect_once(
        config(tmp_path, model="qwen3-coder:30b", price_table={"qwen3-coder:30b": 0.5}),
        fetcher=fetcher_from({"/metrics": VLLM_METRICS}),
    )
    assert report["revenue"] == pytest.approx(62.0)
    rows = read_revenue(tmp_path / "profiling.db")
    assert rows[0]["total_revenue"] == pytest.approx(62.0)
    assert rows[0]["requests_count"] == 124
    assert rows[0]["source"] == "measured"


def test_unknown_model_has_no_price(tmp_path):
    report = bs.collect_once(
        config(tmp_path, model="other-model", price_table={"qwen3-coder:30b": 0.5}),
        fetcher=fetcher_from({"/metrics": VLLM_METRICS}),
    )
    assert report["revenue"] is None


def test_fetch_failure_writes_nothing(tmp_path):
    def broken(url):
        raise bs.BusinessSampleError("connection refused")

    with pytest.raises(bs.BusinessSampleError):
        bs.collect_once(config(tmp_path), fetcher=broken)
    assert not (tmp_path / "profiling.db").exists()


def test_dry_run_writes_nothing(tmp_path):
    report = bs.collect_once(
        config(tmp_path, dry_run=True), fetcher=fetcher_from({"/metrics": VLLM_METRICS})
    )
    assert report["dryRun"] is True
    assert not (tmp_path / "profiling.db").exists()


def test_composite_nvidia_provider_reads_all_three(tmp_path):
    def fetch(url):
        if url.endswith(":8000/metrics"):
            return VLLM_METRICS
        if url.endswith(":8188/history"):
            return json.dumps({"p1": {"status": {"status_str": "success", "messages": []}}})
        if url.endswith(":9400/metrics"):
            return "DCGM_FI_DEV_GPU_UTIL 70\n"
        raise bs.BusinessSampleError(f"unexpected {url}")

    cfg = bs.BusinessSamplerConfig(
        provider="nvidia",
        endpoint=json.dumps(
            {"vllm": "http://vllm:8000", "comfyui": "http://comfy:8188", "dcgm": "http://dcgm:9400"}
        ),
        data_dir=tmp_path,
    )
    report = bs.collect_once(cfg, fetcher=fetch)
    workloads = {row["workload"] for row in report["written"]}
    assert workloads == {"text", "video", "gpu"}
    assert len(read_metrics(tmp_path / "profiling.db")) == 3


def test_vllm_error_finished_reason_is_counted_as_error():
    text = (
        'vllm:request_success_total{finished_reason="stop"} 100\n'
        'vllm:request_success_total{finished_reason="length"} 20\n'
        'vllm:request_success_total{finished_reason="error"} 5\n'
        'vllm:request_success_total{finished_reason="abort"} 2\n'
    )
    summary = bs.summarise_vllm(bs.parse_prometheus(text))
    assert summary["requests_total"] == 127
    assert summary["errors_total"] == 7
