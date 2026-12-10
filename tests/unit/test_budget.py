"""显存预算门禁单元测试（规格 5.2 / LLD 3.1）。"""

import pytest

from worker.budget import (
    BudgetError,
    PhaseObservation,
    RankBudget,
    check_observation,
    validate_startup,
    with_overhead,
)

GiB = 1024**3


def test_startup_budget_within_device():
    b = validate_startup(
        total_device_bytes=80 * GiB,
        weights_bytes=2 * GiB,
        measured_overhead_bytes=2 * GiB,
        sync_peak_bytes=4 * GiB,
    )
    assert b.total + b.safety_margin <= 80 * GiB
    assert b.sync >= 4 * GiB
    b.validate_sync_composition()


def test_startup_rejects_undercapacity():
    with pytest.raises(BudgetError):
        validate_startup(
            total_device_bytes=1 * GiB,
            weights_bytes=2 * GiB,
            measured_overhead_bytes=0,
            sync_peak_bytes=0,
        )


def test_sync_composition_overflow_rejected():
    b = RankBudget(
        resident=1,
        train=1,
        inference=1,
        sync=10,
        sync_source_weights=6,
        sync_target_weights=6,
        sync_bucket_borrow=0,
        sync_unmanaged=0,
    )
    with pytest.raises(BudgetError):
        b.validate_sync_composition()


def test_observation_deviation():
    b = RankBudget(resident=1, train=1, inference=100, sync=1)
    ok = PhaseObservation(
        phase="ROLLOUT",
        active_bytes=110,
        reserved_bytes=120,
        budget=b,
        kind="inference",
        tolerance=0.10,
    )
    assert check_observation(ok)
    bad = PhaseObservation(
        phase="ROLLOUT",
        active_bytes=150,
        reserved_bytes=150,
        budget=b,
        kind="inference",
        tolerance=0.10,
    )
    assert not check_observation(bad)


def test_with_overhead_accounts_unmanaged():
    b = RankBudget(resident=1, train=1, inference=1, sync=10, sync_unmanaged=0)
    b2 = with_overhead(b, extra_unmanaged_bytes=5)
    assert b2.sync == 15
    assert b2.sync_unmanaged == 5
    b2.validate_sync_composition()
