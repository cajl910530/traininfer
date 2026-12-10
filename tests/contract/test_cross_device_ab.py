"""L2 cross-device A/B compare gate.

The gate decides whether two capacity records (same model, same request set,
different device pools) may be compared on the console's A/B page. It is the
CPU-only core of the "cross-device A/B" flow: deterministic, no GPU, no kind.

Gate invariants (see docs/TEST-ARCHITECTURE.md §3 / §5 row 4-6):
  1. The two records must reference the same ``model_version`` (model digest)
     and the same ``request_set`` (request-set SHA-256); otherwise reject.
  2. Each record must carry its own ``device`` identity; a missing device
     identity is a fail-closed rejection (no comparison without a device to
     attribute the goodput to).
  3. A stale benchmark (one of the records is stale against the current
     model/device/params) is a fail-closed rejection.
  4. When both records are admissible, the winner is the higher SLO goodput
     (``qualified_rps``). Equal goodput is a deterministic tie broken by
     device name (alphabetical), so the outcome is reproducible.

These tests exercise the gate directly against :mod:`console.capacity`'s
:dataclass:`CapacityRecord` and :func:`is_stale` so the assertions are
reproducible (no random noise — see the "deterministic, parameterised
differences" principle in §2 of the doc).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "console"))

from capacity import (  # noqa: E402
    CapacityRecord,
    CompareGateRejection,
    compare_device_benchmarks,
    is_stale,
)


# ---------------------------------------------------------------------------
# Record factory
# ---------------------------------------------------------------------------
def _record(
    device: str,
    goodput: float,
    *,
    model_version: str = "qwen3-30b-v1",
    request_set: str = "sha256:" + "d" * 64,
    image_digest: str = "vllm@sha256:" + "c" * 64,
    slo_ttft_limit_ms: float = 2000.0,
    slo_pass_rate: float = 0.9,
    params: dict | None = None,
) -> CapacityRecord:
    return CapacityRecord(
        id=device[:8] + "000000",
        model_version=model_version,
        device=device,
        image_digest=image_digest,
        request_set=request_set,
        max_concurrency=8,
        target_rps=5.0,
        qualified_rps=goodput,
        ttft_p50_ms=120.0,
        ttft_p95_ms=900.0,
        ttft_p99_ms=1500.0,
        latency_p50_ms=450.0,
        latency_p95_ms=2100.0,
        latency_p99_ms=3400.0,
        error_rate=0.0,
        slo_ttft_limit_ms=slo_ttft_limit_ms,
        slo_pass_rate=slo_pass_rate,
        benchmark_run_id="b" * 32,
        created_at="2026-01-01T00:00:00Z",
        metadata={"params": params} if params is not None else {},
    )


# ---------------------------------------------------------------------------
# B1.1 — A100 higher goodput than 4090 -> A100 wins
# ---------------------------------------------------------------------------
def test_a100_higher_goodput_wins():
    a100 = _record("A100-80G", goodput=42.0)
    r4090 = _record("RTX-4090", goodput=22.0)
    result = compare_device_benchmarks(a100, r4090)
    assert result["admissible"] is True
    assert result["winner"] == "A100-80G"
    assert result["loser_device"] == "RTX-4090"
    assert result["tie"] is False


# ---------------------------------------------------------------------------
# B1.2 — 4090 higher goodput than A100 -> 4090 wins
# ---------------------------------------------------------------------------
def test_4090_higher_goodput_wins():
    a100 = _record("A100-80G", goodput=18.0)
    r4090 = _record("RTX-4090", goodput=35.0)
    result = compare_device_benchmarks(a100, r4090)
    assert result["admissible"] is True
    assert result["winner"] == "RTX-4090"
    assert result["loser_device"] == "A100-80G"
    assert result["tie"] is False


# ---------------------------------------------------------------------------
# B1.3 — equal goodput -> deterministic tiebreak by device name
# ---------------------------------------------------------------------------
def test_equal_goodput_is_deterministic_tie():
    # Same goodput: the alphabetically smaller device name wins.
    a100 = _record("A100-80G", goodput=30.0)
    r4090 = _record("RTX-4090", goodput=30.0)
    result_ab = compare_device_benchmarks(a100, r4090)
    result_ba = compare_device_benchmarks(r4090, a100)

    assert result_ab["tie"] is True
    assert result_ba["tie"] is True
    # Deterministic: winner is the min device name regardless of argument order.
    assert result_ab["winner"] == "A100-80G"
    assert result_ba["winner"] == "A100-80G"
    # And the loser is the max.
    assert result_ab["loser_device"] == "RTX-4090"
    assert result_ba["loser_device"] == "RTX-4090"


# ---------------------------------------------------------------------------
# B1.4 — missing device identity -> fail-closed rejection
# ---------------------------------------------------------------------------
def test_missing_device_info_rejected():
    # An empty device identity fails validate() (device is a required str
    # field), so the gate rejects it as malformed / fail-closed. Either way
    # the pair is rejected (no comparison without a device to attribute the
    # goodput to).
    no_device_a = _record("A100-80G", goodput=42.0)
    no_device_a.device = ""  # simulate a missing device identity on side A
    no_device_b = _record("RTX-4090", goodput=22.0)

    with pytest.raises(CompareGateRejection):
        compare_device_benchmarks(no_device_a, no_device_b)


def test_missing_device_info_rejected_on_other_side():
    good_a = _record("A100-80G", goodput=42.0)
    good_b = _record("RTX-4090", goodput=22.0)
    good_b.device = ""  # missing on side B
    with pytest.raises(CompareGateRejection):
        compare_device_benchmarks(good_a, good_b)


class _BlankStr(str):
    """A str subclass that passes validate()'s required-string check
    (``isinstance(value, str)`` is True; ``value.strip()`` returns a non-empty
    marker) but is treated as blank by the gate's device-identity check, which
    does its own truthiness + strip. This proves the dedicated device-identity
    check is reachable even when a malformed-but-string device slips past
    validate()."""

    _marker = " "  # non-empty, so validate's `not value.strip()` is False.

    def strip(self) -> str:  # type: ignore[override]
        return self._marker  # non-empty -> validate passes.

    def __bool__(self) -> bool:
        return False  # gate's `if not record.device` -> True -> rejects.


def test_missing_device_identity_check_reachable():
    a = _record("A100-80G", goodput=42.0)
    b = _record("RTX-4090", goodput=22.0)
    a.device = _BlankStr("A100-80G")
    # validate() passes (isinstance str + strip() non-empty), but the gate's
    # device-identity check sees a falsy device -> rejects (fail-closed).
    with pytest.raises(CompareGateRejection) as exc:
        compare_device_benchmarks(a, b)
    assert "missing device" in str(exc.value)


# ---------------------------------------------------------------------------
# B1.5 — stale benchmark -> fail-closed rejection
# ---------------------------------------------------------------------------
def test_stale_benchmark_rejected():
    # A100 record is fresh against the current deployment...
    a100 = _record("A100-80G", goodput=42.0, params={"maxTokens": 512})
    # ...but the 4090 record was measured with a different param set, so it
    # is stale when compared against the current deployment's params.
    r4090_stale = _record("RTX-4090", goodput=22.0, params={"maxTokens": 1024})

    # Sanity: the 4090 record is indeed stale under the current params.
    assert is_stale(r4090_stale, None, None, {"maxTokens": 512}) is True

    with pytest.raises(CompareGateRejection) as exc:
        compare_device_benchmarks(a100, r4090_stale, current_params={"maxTokens": 512})
    assert "stale" in str(exc.value)


def test_stale_by_model_version_rejected():
    a100 = _record("A100-80G", goodput=42.0, model_version="qwen3-30b-v1")
    # 4090 record was measured against a different model version (different
    # digest) — but the gate also requires the two records to match each other.
    # Build a pair where the model digests agree with each other but are both
    # stale against the *current* deployment's model version.
    a100 = _record("A100-80G", goodput=42.0, model_version="qwen3-30b-v1")
    r4090 = _record("RTX-4090", goodput=22.0, model_version="qwen3-30b-v1")
    # Current deployment is on a newer model version -> both records stale.
    with pytest.raises(CompareGateRejection) as exc:
        compare_device_benchmarks(a100, r4090, current_model_version="qwen3-30b-v2")
    assert "stale" in str(exc.value)


# ---------------------------------------------------------------------------
# Additional gate invariants (supporting the 5 required tests)
# ---------------------------------------------------------------------------
def test_model_digest_mismatch_rejected():
    a100 = _record("A100-80G", goodput=42.0, model_version="qwen3-30b-v1")
    r4090 = _record("RTX-4090", goodput=22.0, model_version="qwen3-30b-v2")
    with pytest.raises(CompareGateRejection) as exc:
        compare_device_benchmarks(a100, r4090)
    assert "model digest" in str(exc.value)


def test_request_set_mismatch_rejected():
    a100 = _record("A100-80G", goodput=42.0, request_set="sha256:" + "d" * 64)
    r4090 = _record("RTX-4090", goodput=22.0, request_set="sha256:" + "e" * 64)
    with pytest.raises(CompareGateRejection) as exc:
        compare_device_benchmarks(a100, r4090)
    assert "request set" in str(exc.value)


def test_malformed_record_rejected():
    # A record that fails validate (e.g. missing required fields) is
    # fail-closed even if its device/goodput look fine.
    bad = CapacityRecord(
        model_version="m1",
        device="A100-80G",  # missing id/image_digest/request_set
        max_concurrency=0,
        qualified_rps=42.0,
    )
    good = _record("RTX-4090", goodput=22.0)
    # Force a model/request-set match so the gate reaches the validate check
    # before the identity checks would otherwise mask it.
    bad.model_version = good.model_version
    bad.request_set = good.request_set
    with pytest.raises(CompareGateRejection) as exc:
        compare_device_benchmarks(bad, good)
    assert "malformed" in str(exc.value)


def test_same_device_is_rejected_by_request_set_match_but_comparable():
    # Two records for the same device are admissible (the gate does not
    # require the devices to differ — it only requires identity and
    # model/request-set match). The higher goodput wins.
    a1 = _record("A100-80G", goodput=40.0)
    a2 = _record("A100-80G", goodput=50.0)
    result = compare_device_benchmarks(a1, a2)
    assert result["admissible"] is True
    assert result["winner"] == "A100-80G"
    assert result["tie"] is False
