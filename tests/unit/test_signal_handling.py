"""run_loop 信号处理（SIGTERM/SIGINT 收尾）单元测试。

不发真信号：直接调用 handler / 置位 event，验证收尾与退出码逻辑。
"""

import threading

import pytest

from worker import run_loop
from worker.run_loop import (
    EXIT_FORCE,
    EXIT_INTERRUPTED,
    EXIT_OK,
    SHUTDOWN_MARKER_NAME,
    _install_signal_handler,
    _write_shutdown_marker,
    run_supervised,
)


def _make_store(tmp_path):
    """最小 CheckpointStore 替身：只实现 latest_committed / _job_dir。"""
    from worker.checkpoint.snapshot import CheckpointStore

    return CheckpointStore(tmp_path)


class _FakeStore:
    """只暴露 run_loop 用到的两个接口，避免依赖 torch。"""

    def __init__(self, job_dir, committed):
        self._dir = job_dir
        self._committed = committed

    def _job_dir(self, job_uid):
        return self._dir

    def latest_committed(self, job_uid):
        return self._committed


def test_handler_sets_event():
    """SIGTERM handler 仅置位 event 并打印日志（不发真信号，直接调回调）。"""
    shutdown = threading.Event()
    _install_signal_handler(shutdown)
    # 取出已注册的 handler（主线程下应成功）。
    import signal

    handler = signal.getsignal(signal.SIGTERM)
    assert handler is not None
    assert not shutdown.is_set()
    handler(signal.SIGTERM, None)
    assert shutdown.is_set()


def test_handler_sigint_sets_event():
    shutdown = threading.Event()
    _install_signal_handler(shutdown)
    import signal

    handler = signal.getsignal(signal.SIGINT)
    assert handler is not None
    handler(signal.SIGINT, None)
    assert shutdown.is_set()


def test_run_supervised_no_signal_returns_ok():
    """无信号：循环跑完 → 退出码 0，返回完整 stats。"""
    stats = [{"step": 1}, {"step": 2}]

    def driver():
        return stats

    shutdown = threading.Event()
    code, out = run_supervised(driver, shutdown, store=None, job_id="j")
    assert code == EXIT_OK
    assert out == stats


def test_run_supervised_signal_step_committed_ok(tmp_path):
    """收到信号但当前步已提交检查点 → 正常退出 0，不写标记。"""
    store = _FakeStore(tmp_path / "job", committed=2)
    shutdown = threading.Event()
    shutdown.set()  # 模拟信号已到达

    def driver():
        return [{"step": 1}, {"step": 2}]

    code, out = run_supervised(driver, shutdown, store=store, job_id="job")
    assert code == EXIT_OK
    assert not (tmp_path / "job" / SHUTDOWN_MARKER_NAME).exists()


def test_run_supervised_signal_step_uncommitted_marks_130(tmp_path):
    """收到信号且当前步未提交 → 写 shutdown_requested 标记，退出码 130。"""
    store = _FakeStore(tmp_path / "job", committed=None)
    shutdown = threading.Event()
    shutdown.set()

    def driver():
        return [{"step": 1}]  # 步 1 未提交

    code, out = run_supervised(driver, shutdown, store=store, job_id="job")
    assert code == EXIT_INTERRUPTED
    marker = tmp_path / "job" / SHUTDOWN_MARKER_NAME
    assert marker.exists()
    import json

    payload = json.loads(marker.read_text(encoding="utf-8"))
    assert payload["last_completed_step"] == 1


def test_write_shutdown_marker_idempotent(tmp_path):
    """重复落标记幂等，不抛错。"""
    store = _FakeStore(tmp_path / "job", committed=None)
    _write_shutdown_marker(store, "job", 5)
    _write_shutdown_marker(store, "job", 5)
    marker = tmp_path / "job" / SHUTDOWN_MARKER_NAME
    assert marker.exists()
    assert marker.read_text(encoding="utf-8").count('"last_completed_step"') == 1


def test_write_shutdown_marker_no_store():
    """store 为 None 时不抛错（无检查点目录可写）。"""
    _write_shutdown_marker(None, "job", None)


def test_grace_period_force_quit(tmp_path):
    """宽限期内当前步仍未完成 → 强制退出 143（走 _supervise 钩子路径）。"""
    import time

    store = _FakeStore(tmp_path / "job", committed=None)
    shutdown = threading.Event()
    shutdown.set()  # 模拟信号已到达

    # 通过 _supervise 驱动：构造一个最小 coord 替身。
    class _Coord:
        def run(self, steps, on_step):
            # 第一次钩子调用：设 deadline。
            on_step({"step": 1})
            time.sleep(0.1)  # 让 0.05s 宽限期过去
            on_step({"step": 2})  # 第二次：已超时 → 强制退出
            return [{"step": 1}, {"step": 2}]

    with pytest.raises(SystemExit) as ei:
        run_loop._supervise(
            _Coord(),
            5,
            None,
            store=store,
            job_id="job",
            workload="RL",
            grace_seconds=0.05,
            shutdown=shutdown,
        )
    assert ei.value.code == EXIT_FORCE
    # 强制退出前落了可恢复标记。
    assert (tmp_path / "job" / SHUTDOWN_MARKER_NAME).exists()


def test_hook_stops_loop_after_signal(tmp_path):
    """收到信号后钩子返回 False（请求循环停下），不强制退出。"""
    store = _FakeStore(tmp_path / "job", committed=None)
    shutdown = threading.Event()
    shutdown.set()

    results = []

    def fake_run(steps, on_step):
        for i in range(1, 4):
            r = on_step({"step": i})
            results.append(r)
            if r is False:
                break
        return [{"step": i} for i in range(1, len(results) + 1)]

    class _Coord:
        def run(self, steps, on_step):
            return fake_run(steps, on_step)

    # 宽限期充足：不会强制退出，钩子应返回 False 请求停止。
    code, stats = run_loop._supervise(
        _Coord(),
        3,
        None,
        store=store,
        job_id="job",
        workload="RL",
        grace_seconds=30.0,
        shutdown=shutdown,
    )
    # 第一次钩子调用即 shutdown 已置位 → 返回 False → 循环停。
    assert results == [False]
    assert code == EXIT_INTERRUPTED
    assert len(stats) == 1
