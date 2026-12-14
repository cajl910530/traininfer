#!/usr/bin/env python3
"""Unit tests for the handoff execution driver.

These tests exercise the real state machine in ``handoff_executor`` plus the
driver in ``handoff_driver`` with a fake backend — no cluster required.
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent / "console"))

import handoff_driver  # noqa: E402
from handoff_executor import HandoffExecutor, HandoffPhase  # noqa: E402


class FakeBackend(handoff_driver.HandoffBackend):
    """In-memory cluster: two deployments, a queue and a verification probe."""

    def __init__(self, *, gpu_free=True, verify_fails=False, drain_never_empty=False):
        self.state = {"text": 1, "video": 0}
        self.available = {"text": 1, "video": 0}
        self.pods_by_uid = {"text": ["text-pod"], "video": []}
        self.gate = {}
        self.gpu_free = gpu_free
        self.verify_fails = verify_fails
        self.drain_never_empty = drain_never_empty
        self.scale_calls = []
        self.verify_calls = []

    def deployment(self, uid):
        return {
            "replicas": self.state[uid],
            "availableReplicas": self.available[uid],
            "readyReplicas": self.available[uid],
            "resourceVersion": "1",
        }

    def scale(self, uid, replicas):
        self.scale_calls.append((uid, replicas))
        self.state[uid] = replicas
        self.available[uid] = replicas
        self.pods_by_uid[uid] = [f"{uid}-pod"] if replicas else []

    def pods(self, uid):
        return [{"metadata": {"name": name}} for name in self.pods_by_uid[uid]]

    def queue_empty(self, uid):
        return not self.drain_never_empty

    def verify(self, uid):
        self.verify_calls.append(uid)
        if self.verify_fails:
            raise handoff_driver.BackendError("probe returned 503")
        return {"businessValidated": True, "probeResult": "ok"}

    def close_gate(self, pool_id, uid):
        self.gate[uid] = "closed"
        return {"gateClosed": True}

    def open_gate(self, pool_id, uid):
        self.gate[uid] = "open"
        return {"gateOpened": True}


class FakeGpuProbe(handoff_driver.GpuReleaseProbe):
    def __init__(self, values):
        self.values = list(values)
        self.calls = 0

    def memory_used_mb(self):
        self.calls += 1
        if not self.values:
            return None
        return self.values[min(self.calls - 1, len(self.values) - 1)]


@pytest.fixture()
def executor():
    db = os.path.join(tempfile.mkdtemp(), "handoff.db")
    return HandoffExecutor(db)


def make_operation(executor, source="text", target="video"):
    return executor.create_operation(
        pool_id="pool-a",
        night="2026-12-14",
        mode="active",
        source_uid=source,
        target_uid=target,
        policy_hash="policy-1",
        deadline="2026-12-15T00:00:00Z",
        target=target,
        reason="test",
    )


def make_driver(executor, backend, gpu_probe=None, **config_kwargs):
    config = handoff_driver.DriverConfig(poll_interval_s=0, **config_kwargs)
    return handoff_driver.HandoffDriver(
        executor,
        backend,
        gpu_probe=gpu_probe or FakeGpuProbe([512.0]),
        config=config,
        sleep=lambda _s: None,
        clock=_FakeClock(),
    )


class _FakeClock:
    """Monotonic clock that advances on every read so waits terminate."""

    def __init__(self):
        self.now = 0.0

    def __call__(self):
        self.now += 0.5
        return self.now


def test_happy_path_reaches_succeeded(executor):
    backend = FakeBackend()
    driver = make_driver(executor, backend)
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "succeeded"
    final = executor.get_operation(operation.operation_id)
    assert final.phase == HandoffPhase.SUCCEEDED
    assert final.outcome.value == "completed"

    phases = [event.phase.value for event in executor.get_events(operation.operation_id)]
    assert phases == [
        "PREFLIGHT", "QUIESCE", "DRAIN", "RELEASE", "START", "VERIFY", "OPEN", "SUCCEEDED",
    ]
    # 源工作负载已缩容、目标已扩容，且目标经过真实业务验证
    assert ("text", 0) in backend.scale_calls
    assert ("video", 1) in backend.scale_calls
    assert backend.verify_calls == ["video"]
    assert backend.gate["video"] == "open"


def test_phase_durations_are_real_numbers(executor):
    driver = make_driver(executor, FakeBackend())
    operation = make_operation(executor)
    driver.run(operation.operation_id)

    durations = [
        event.duration_ms
        for event in executor.get_events(operation.operation_id)
        if event.phase != HandoffPhase.PREFLIGHT
    ]
    assert all(isinstance(value, int) and value >= 0 for value in durations)


def test_gpu_not_released_blocks_before_start(executor):
    backend = FakeBackend()
    # 显存一直高于阈值
    driver = make_driver(executor, backend, gpu_probe=FakeGpuProbe([40000.0]))
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "blocked"
    final = executor.get_operation(operation.operation_id)
    assert final.phase == HandoffPhase.BLOCKED
    # 目标工作负载绝不能被启动
    assert ("video", 1) not in backend.scale_calls
    assert backend.verify_calls == []


def test_unknown_gpu_reading_blocks(executor):
    driver = make_driver(executor, FakeBackend(), gpu_probe=FakeGpuProbe([None]))
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "blocked"
    assert "显存" in result["error"]


def test_verify_failure_rolls_back_source(executor):
    backend = FakeBackend(verify_fails=True)
    driver = make_driver(executor, backend)
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "rolled_back"
    final = executor.get_operation(operation.operation_id)
    assert final.phase == HandoffPhase.ROLLED_BACK
    # 目标被关掉，源被恢复
    assert ("video", 0) in backend.scale_calls
    assert ("text", 1) in backend.scale_calls
    assert backend.state["text"] == 1


def test_drain_timeout_fails_without_starting_target(executor):
    backend = FakeBackend(drain_never_empty=True)
    driver = make_driver(executor, backend)
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "failed"
    final = executor.get_operation(operation.operation_id)
    assert final.phase == HandoffPhase.FAILED
    assert ("video", 1) not in backend.scale_calls


def test_operation_is_not_runnable_twice(executor):
    driver = make_driver(executor, FakeBackend())
    operation = make_operation(executor)
    driver.run(operation.operation_id)

    second = driver.run(operation.operation_id)
    assert second["status"] == "not_runnable"


def test_blocked_operation_can_retry(executor):
    backend = FakeBackend()
    driver = make_driver(executor, backend, gpu_probe=FakeGpuProbe([40000.0]))
    operation = make_operation(executor)
    assert driver.run(operation.operation_id)["status"] == "blocked"

    # 第二次运行时显存已释放，应当成功
    driver.gpu_probe = FakeGpuProbe([256.0])
    result = driver.run(operation.operation_id)
    assert result["status"] == "succeeded"


def test_succeeded_requires_positive_evidence(executor):
    """执行器自身仍然拒绝没有业务证据的 SUCCEEDED。"""
    operation = make_operation(executor)
    assert executor.transition_phase(
        operation.operation_id, HandoffPhase.QUIESCE, {"note": "only metadata"}
    )
    assert not executor.transition_phase(
        operation.operation_id, HandoffPhase.SUCCEEDED, {"note": "no evidence"}
    )
