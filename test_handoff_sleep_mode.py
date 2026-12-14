#!/usr/bin/env python3
"""P5-5: vLLM sleep/wake 接入交接链路。

锁定的行为：
- ``release_mode=scale``（默认）绝不调用 sleep/wake，旧行为一字不改；
- ``release_mode=sleep`` 用 sleep/wake 代替缩容/冷启动，源 Pod 常驻；
- sleep 没被确认或显存没降，必须 BLOCKED，不能记成"已释放"；
- sleep 模式要求目标常驻，否则没有东西可 wake —— 直接拒绝而不是偷偷冷启动；
- 失败回滚要把源 wake 回来并经业务验证，不能只发个 HTTP 就当恢复了。
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent / "console"))

import handoff_driver  # noqa: E402
from handoff_executor import HandoffExecutor, HandoffPhase  # noqa: E402


@pytest.fixture()
def executor(tmp_path):
    return HandoffExecutor(str(tmp_path / "handoff.db"))


class SleepyBackend(handoff_driver.HandoffBackend):
    """Two resident workloads sharing one GPU; sleep frees the memory."""

    def __init__(
        self,
        *,
        sleep_supported=True,
        wake_supported=True,
        sleep_state=True,
        target_resident=True,
        verify_fails_on=None,
        wake_raises_for=None,
    ):
        self.state = {"text": 1, "video": 1 if target_resident else 0}
        self.available = dict(self.state)
        self.sleep_supported = sleep_supported
        self.wake_supported = wake_supported
        self._sleep_state = sleep_state
        self.verify_fails_on = verify_fails_on or set()
        self.wake_raises_for = wake_raises_for or set()
        self.scale_calls = []
        self.sleep_calls = []
        self.wake_calls = []
        self.verify_calls = []
        self.gate = {}

    # -- cluster -----------------------------------------------------------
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

    def pods(self, uid):
        return [{"metadata": {"name": f"{uid}-pod"}}] if self.state[uid] else []

    def queue_empty(self, uid):
        return True

    def verify(self, uid):
        self.verify_calls.append(uid)
        if uid in self.verify_fails_on:
            raise handoff_driver.BackendError(f"{uid} probe returned 503")
        return {"businessValidated": True, "probeResult": "ok"}

    def close_gate(self, pool_id, uid):
        self.gate[uid] = "closed"
        return {"gateClosed": True}

    def open_gate(self, pool_id, uid):
        self.gate[uid] = "open"
        return {"gateOpened": True}

    # -- sleep / wake ------------------------------------------------------
    def sleep_workload(self, uid, level):
        if not self.sleep_supported:
            return {"supported": False, "reason": "workload_has_no_sleep_path"}
        self.sleep_calls.append((uid, level))
        return {"supported": True, "acknowledged": True, "level": level, "seconds": 1.25}

    def wake_workload(self, uid):
        if uid in self.wake_raises_for:
            raise handoff_driver.BackendError(f"{uid} wake returned 500")
        if not self.wake_supported:
            return {"supported": False, "reason": "workload_has_no_sleep_path"}
        self.wake_calls.append(uid)
        return {"supported": True, "acknowledged": True, "seconds": 0.75}

    def sleep_state(self, uid):
        return self._sleep_state


class Probe(handoff_driver.GpuReleaseProbe):
    def __init__(self, values):
        self.values = list(values)

    def memory_used_mb(self):
        return self.values.pop(0) if self.values else None


class RepeatingProbe(handoff_driver.GpuReleaseProbe):
    """Returns a fixed reading forever (用于"显存一直没降"的场景)。"""

    def __init__(self, value):
        self.value = value
        self._last = value

    def memory_used_mb(self):
        return self.value


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        self.now += 0.5
        return self.now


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


def make_driver(executor, backend, probe=None, **config_kwargs):
    config = handoff_driver.DriverConfig(poll_interval_s=0, **config_kwargs)
    return handoff_driver.HandoffDriver(
        executor,
        backend,
        gpu_probe=probe or RepeatingProbe(400.0),
        config=config,
        sleep=lambda _s: None,
        clock=Clock(),
    )


_ORDER = [
    HandoffPhase.PREFLIGHT,
    HandoffPhase.QUIESCE,
    HandoffPhase.DRAIN,
    HandoffPhase.RELEASE,
    HandoffPhase.START,
    HandoffPhase.VERIFY,
    HandoffPhase.OPEN,
    HandoffPhase.SUCCEEDED,
]


def evidence_of(executor, operation_id, phase):
    """取"某阶段完成"的证据。

    状态机把上一阶段的完成证据写在"进入下一阶段"的事件上，所以这里按顺序
    找下一个阶段的事件。
    """
    next_phase = _ORDER[_ORDER.index(phase) + 1]
    for event in executor.get_events(operation_id):
        if event.phase == next_phase:
            return event.evidence
    raise AssertionError(f"phase {next_phase} not recorded")


# ---------------------------------------------------------------------------
# 默认路径不受影响
# ---------------------------------------------------------------------------

def test_scale_mode_never_touches_sleep(executor):
    backend = SleepyBackend()
    driver = make_driver(executor, backend)
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "succeeded"
    assert backend.sleep_calls == [] and backend.wake_calls == []
    assert ("text", 0) in backend.scale_calls
    assert ("video", 1) in backend.scale_calls
    release = evidence_of(executor, operation.operation_id, HandoffPhase.RELEASE)
    assert release["releaseMode"] == "scale"
    assert release["sleepAttempted"] is False
    assert release["sleepSkippedReason"] == "release_mode=scale"


def test_invalid_release_mode_is_rejected_at_construction():
    with pytest.raises(ValueError):
        handoff_driver.DriverConfig(release_mode="sleepy")


# ---------------------------------------------------------------------------
# sleep 模式主路径
# ---------------------------------------------------------------------------

def test_sleep_mode_sleeps_source_and_wakes_target(executor):
    backend = SleepyBackend()
    # sleep 之后显存真的降下来了
    probe = Probe([60000.0, 400.0])
    driver = make_driver(executor, backend, probe=probe, release_mode="sleep")
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "succeeded"
    # 全程不缩容、不扩容：两个工作负载都常驻
    assert backend.scale_calls == []
    assert backend.sleep_calls == [("text", 1)]
    assert backend.wake_calls == ["video"]
    assert backend.gate["video"] == "open"

    release = evidence_of(executor, operation.operation_id, HandoffPhase.RELEASE)
    assert release["releaseMode"] == "sleep"
    assert release["podsGone"] is False
    assert release["sourceStillResident"] is True
    assert release["sleepAcknowledged"] is True
    assert release["sleepLevel"] == 1
    assert release["sleepSeconds"] == 1.25
    assert release["sleepStateEndpoint"] is True
    assert release["gpuReleased"] is True
    assert release["gpuMemoryUsedMb"] == 400.0

    start = evidence_of(executor, operation.operation_id, HandoffPhase.START)
    assert start["startMode"] == "wake"
    assert start["wakeAcknowledged"] is True
    assert start["availableReplicas"] == 1

    verify = evidence_of(executor, operation.operation_id, HandoffPhase.VERIFY)
    # 唤醒成本必须是实测的 wake → 业务验证通过，而不是拍一个数字
    assert verify["resumeCostSeconds"] > 0
    assert verify["handoffVerified"] is True


def test_sleep_state_endpoint_absent_is_recorded_as_null(executor):
    """vLLM 没实现 /is_sleeping 时只能记 None，靠显存读数作证。"""
    backend = SleepyBackend(sleep_state=None)
    driver = make_driver(
        executor, backend, probe=Probe([60000.0, 400.0]), release_mode="sleep"
    )
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "succeeded"
    release = evidence_of(executor, operation.operation_id, HandoffPhase.RELEASE)
    assert release["sleepStateEndpoint"] is None
    assert release["gpuReleased"] is True


# ---------------------------------------------------------------------------
# sleep 模式拒绝伪成功
# ---------------------------------------------------------------------------

def test_sleep_mode_blocks_when_workload_cannot_sleep(executor):
    backend = SleepyBackend(sleep_supported=False)
    driver = make_driver(executor, backend, release_mode="sleep")
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "blocked"
    assert "不支持 sleep" in result["error"]
    # 没有睡成，也就没有释放动作，源不该被动过
    assert backend.scale_calls == []
    assert backend.wake_calls == []
    # 闸门必须重开，否则这次失败的交接会把池子挂死在拒绝服务状态
    assert result["gateRestored"] is True
    assert backend.gate["text"] == "open"


def test_sleep_mode_blocks_when_vram_does_not_drop(executor):
    """sleep 接口 200 不等于显存真的还回来了。"""
    backend = SleepyBackend()
    driver = make_driver(
        executor,
        backend,
        probe=RepeatingProbe(60000.0),
        release_mode="sleep",
        release_timeout_s=2,
    )
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "blocked"
    assert "显存未确认释放" in result["error"]
    # 源已经睡了，必须 wake 回来；且要过业务验证才算恢复
    assert backend.wake_calls == ["text"]
    assert backend.verify_calls == ["text"]
    assert result["sourceRestored"] is True


def test_sleep_mode_requires_resident_target(executor):
    backend = SleepyBackend(target_resident=False)
    driver = make_driver(executor, backend, release_mode="sleep")
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "blocked"
    assert "常驻" in result["error"]
    # 绝不偷偷退化成冷启动，也绝不去 wake 一个根本没部署的目标
    assert ("video", 1) not in backend.scale_calls
    assert "video" not in backend.wake_calls
    # 源已经睡了，回滚必须把它叫回来
    assert backend.wake_calls == ["text"]
    assert result["sourceRestored"] is True


def test_sleep_mode_wake_unsupported_blocks(executor):
    backend = SleepyBackend(wake_supported=False)
    driver = make_driver(
        executor, backend, probe=Probe([60000.0, 400.0]), release_mode="sleep"
    )
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "blocked"
    assert "不支持 wake" in result["error"]
    # 目标没醒过来，源又被睡了，回滚也不该声称恢复成功
    assert result["sourceRestored"] is False
    assert executor.get_operation(operation.operation_id).phase == HandoffPhase.BLOCKED


def test_sleep_mode_wake_failure_rolls_back_to_source(executor):
    backend = SleepyBackend(wake_raises_for={"video"})
    driver = make_driver(
        executor, backend, probe=Probe([60000.0, 400.0]), release_mode="sleep"
    )
    operation = make_operation(executor)

    result = driver.run(operation.operation_id)

    assert result["status"] == "rolled_back"
    assert result["error"]
    final = executor.get_operation(operation.operation_id)
    assert final.phase == HandoffPhase.ROLLED_BACK
    # 回滚：先把目标放回睡眠，再把源叫醒
    assert ("video", 1) in backend.sleep_calls
    assert backend.wake_calls[-1] == "text"
    assert backend.gate["text"] == "open"
