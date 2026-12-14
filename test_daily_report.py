#!/usr/bin/env python3
"""Tests for the daily GPU-reuse report.

The report is the platform's outward claim, so the tests focus on the refusal
paths: no samples, no pricing, no business source, no baseline — each must
produce ``null`` plus a machine-readable status, never a plausible number.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "console"))

import cost_calculator  # noqa: E402
import daily_report  # noqa: E402
import device_sampler  # noqa: E402


def seed_samples(data_dir: Path, rows):
    sampler = device_sampler.DeviceSampler(str(data_dir / "device_sampler.db"))
    for index, (at, owner) in enumerate(rows):
        sampler.record_sample(
            device_sampler.DeviceSample(
                sample_id=f"s{index}",
                device_uuid="GPU-a",
                node_uid="node-a",
                sample_at=at,
                collector_id="test",
                busy_pct=50.0,
                memory_bytes=1024,
                power_w=100.0,
                temperature_c=60.0,
                owner=owner,
                quality="good",
                metadata={"poolId": "pool-a"},
            )
        )


def seed_operation(data_dir: Path, phase="SUCCEEDED", started="2026-12-13T01:00:00Z"):
    db = data_dir / "handoff_executor.db"
    with sqlite3.connect(str(db)) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS handoff_operations (
                operation_id TEXT PRIMARY KEY, pool_id TEXT, night TEXT, mode TEXT,
                source_uid TEXT, target_uid TEXT, policy_hash TEXT, phase TEXT,
                started_at TEXT, deadline TEXT, last_seq INTEGER, finished_at TEXT,
                outcome TEXT, last_error TEXT, pending_event TEXT, updated_at TEXT,
                phase_started_at TEXT, expected_policy_revision INTEGER,
                request_id TEXT, target TEXT, reason TEXT, expires_at TEXT
            )
            """
        )
        conn.execute(
            "INSERT OR REPLACE INTO handoff_operations VALUES "
            "('op-1','pool-a','2026-12-13','active','src','tgt','h',?,?,?,1,?,?,NULL,NULL,?,NULL,NULL,NULL,'video','test',NULL)",
            (phase, started, started, started, "completed", started),
        )
        conn.commit()


def seed_pricing(data_dir: Path, rate=2.0):
    calculator = cost_calculator.CostCalculator(str(data_dir / "cost_calculator.db"))
    calculator.save_pricing_config(
        cost_calculator.PricingConfig(
            config_id="default",
            currency="CNY",
            card_hour_rate=rate,
            includes_electricity=True,
            effective_from="2020-01-01T00:00:00Z",
        )
    )


def test_no_samples_means_no_numbers(tmp_path):
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["status"] == "no_samples"
    assert report["cost"]["value"] is None
    assert report["savings"]["value"] is None
    assert report["revenue"]["value"] is None
    assert report["sla"]["value"] is None


def test_cost_requires_pricing_config(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["status"] == "ok"
    assert report["cost"]["status"] == "no_pricing_config"
    assert report["cost"]["value"] is None


def test_cost_uses_full_window_card_hours(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_pricing(tmp_path, rate=2.0)
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["cost"]["status"] == "ok"
    assert report["cost"]["value"] == pytest.approx(48.0)  # 24h * 2 CNY
    assert report["cost"]["currency"] == "CNY"


def test_savings_require_a_baseline(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_pricing(tmp_path)
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["savings"]["status"] == "baseline_not_configured"
    assert report["savings"]["value"] is None


def test_savings_are_labelled_estimated(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_pricing(tmp_path, rate=2.0)
    baseline = daily_report.BaselineAssumption(cards=2, window_hours=24, note="两卡独占")
    report = daily_report.build_daily_report(
        "2026-12-13", tmp_path, pool_id="pool-a", baseline=baseline
    )
    assert report["savings"]["source"] == "estimated"
    assert report["savings"]["savedCardHours"] == pytest.approx(24.0)
    assert report["savings"]["value"] == pytest.approx(48.0)
    assert report["savings"]["assumption"]["cards"] == 2


def test_revenue_is_null_without_business_source(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["revenue"]["value"] is None
    assert report["revenue"]["status"] == "no_business_source"


def test_handoff_stats_are_counted(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_operation(tmp_path, phase="SUCCEEDED")
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["handoffs"]["available"] is True
    assert report["handoffs"]["counts"]["total"] == 1
    assert report["handoffs"]["counts"]["succeeded"] == 1


def test_blocked_handoff_is_counted_separately(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_operation(tmp_path, phase="BLOCKED")
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["handoffs"]["counts"]["blocked"] == 1
    assert report["handoffs"]["counts"]["succeeded"] == 0


def test_operations_outside_window_are_ignored(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_operation(tmp_path, started="2026-12-11T01:00:00Z")
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["handoffs"]["counts"]["total"] == 0


def test_sla_is_never_inferred(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["sla"]["value"] is None
    assert report["sla"]["status"] == "no_business_source"


def seed_service_metrics(data_dir: Path, measured_at="2026-12-13T05:00:00Z"):
    import profiling_store

    profiling_store.record_service_metric(
        {
            "measured_at": measured_at,
            "workload": "text",
            "endpoint": "http://vllm:8000",
            "model": "qwen",
            "requests_total": 200,
            "errors_total": 4,
            "ttft_p95_ms": 320.0,
            "tpot_p95_ms": 18.0,
            "source": "measured",
        },
        data_dir / "profiling.db",
    )


def test_sla_comes_from_measured_business_metrics(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_service_metrics(tmp_path)
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["sla"]["status"] == "ok"
    assert report["sla"]["source"] == "measured"
    assert report["sla"]["value"]["ttftP95Ms"] == 320.0
    assert report["sla"]["value"]["errorRatePct"] == pytest.approx(2.0)


def test_sla_ignores_samples_outside_the_window(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_service_metrics(tmp_path, measured_at="2026-12-11T05:00:00Z")
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["sla"]["status"] == "no_business_source"


def seed_baseline(data_dir: Path, mode, throughput, latency, day="2026-12-13"):
    import profiling_store

    profiling_store.record_card_comparison(
        {
            "mode": mode,
            "gpu_count": 1,
            "throughput": throughput,
            "avg_latency": latency,
            "p95_latency": latency * 1.2,
            "test_date": day,
            "source": "measured",
        },
        data_dir / "profiling.db",
    )


def test_baseline_comparison_needs_both_sides(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_baseline(tmp_path, "exclusive-text", 150.0, 170.0)
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    comparison = report["baselineComparison"]
    assert comparison["deltas"][0]["status"] == "incomplete"
    assert comparison["deltas"][0]["missing"] == "tidal"


def test_baseline_comparison_computes_deltas(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_baseline(tmp_path, "exclusive-text", 150.0, 100.0)
    seed_baseline(tmp_path, "tidal-text", 120.0, 125.0)
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    delta = report["baselineComparison"]["deltas"][0]
    assert delta["status"] == "ok"
    assert delta["throughputChangePct"] == pytest.approx(-20.0)
    assert delta["avgLatencyChangePct"] == pytest.approx(25.0)


def test_baseline_comparison_ignores_other_days(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_baseline(tmp_path, "exclusive-text", 150.0, 100.0, day="2026-12-01")
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["baselineComparison"]["status"] == "no_measurements"


def seed_baseline(data_dir: Path, mode, throughput, latency, day="2026-12-13"):
    import profiling_store

    profiling_store.record_card_comparison(
        {
            "mode": mode,
            "gpu_count": 1,
            "throughput": throughput,
            "avg_latency": latency,
            "p95_latency": latency * 1.2,
            "test_date": day,
            "source": "measured",
        },
        data_dir / "profiling.db",
    )


def test_baseline_comparison_needs_both_sides(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_baseline(tmp_path, "exclusive-text", 150.0, 170.0)
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    comparison = report["baselineComparison"]
    assert comparison["deltas"][0]["status"] == "incomplete"
    assert comparison["deltas"][0]["missing"] == "tidal"


def test_baseline_comparison_computes_deltas(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_baseline(tmp_path, "exclusive-text", 150.0, 100.0)
    seed_baseline(tmp_path, "tidal-text", 120.0, 125.0)
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    delta = report["baselineComparison"]["deltas"][0]
    assert delta["status"] == "ok"
    assert delta["throughputChangePct"] == pytest.approx(-20.0)
    assert delta["avgLatencyChangePct"] == pytest.approx(25.0)


def test_baseline_comparison_ignores_other_days(tmp_path):
    seed_samples(
        tmp_path,
        [
            ("2026-12-13T00:00:00Z", "text"),
            ("2026-12-13T00:04:00Z", "video"),
        ],
    )
    seed_baseline(tmp_path, "exclusive-text", 150.0, 100.0, day="2026-12-01")
    report = daily_report.build_daily_report("2026-12-13", tmp_path, pool_id="pool-a")
    assert report["baselineComparison"]["status"] == "no_measurements"
