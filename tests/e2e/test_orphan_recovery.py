"""孤儿 worker 回收测试（A1 隐患 #1 的修复验证）。

覆盖：
- kill_process 辅助函数（用 sleep 子进程实测跨平台 kill）。
- recover_orphan_workers：
  * .pid 指向当前测试进程（自己）→ 识别为存活，job.json 标记"已中断"。
  * .pid 指向不存在的 PID → 优雅跳过，job.json 标记"已中断"，.pid 删除。
- process_running：存活 / 不存在两类 PID。
"""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "console"))

import server  # noqa: E402


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _make_job(data: Path, job_id: str, status="运行中", name="orphan-job"):
    """Create a minimal job.json under ``data/<job_id>/`` and return its path."""
    folder = data / job_id
    folder.mkdir(parents=True, exist_ok=True)
    job = {
        "id": job_id,
        "name": name,
        "steps": 10,
        "device": "cpu",
        "workload": "RL",
        "status": status,
        "createdAt": "2026-01-01T00:00:00+00:00",
    }
    path = folder / "job.json"
    path.write_text(json.dumps(job, ensure_ascii=False), encoding="utf-8")
    return job


def _write_pid(data: Path, job_id: str, pid: int):
    server.pid_path(job_id).write_text(str(pid), encoding="utf-8")


@pytest.fixture
def data(tmp_path, monkeypatch):
    """Point server.DATA at a fresh tmp dir so recovery is isolated."""
    monkeypatch.setattr(server, "DATA", tmp_path)
    return tmp_path


# ---------------------------------------------------------------------------
# process_running
# ---------------------------------------------------------------------------
def test_process_running_detects_live_and_dead():
    # Our own process must always be alive.
    assert server.process_running(os.getpid()) is True
    # A PID that is almost certainly free.
    assert server.process_running(99999999) is False
    # Sanity: invalid PIDs are never "running".
    assert server.process_running(0) is False
    assert server.process_running(-1) is False


def test_process_running_live_child():
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        assert server.process_running(child.pid) is True
    finally:
        child.kill()
        child.wait()


# ---------------------------------------------------------------------------
# kill_process
# ---------------------------------------------------------------------------
def test_kill_process_terminates_live_child():
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    pid = child.pid
    t0 = time.monotonic()
    assert server.kill_process(pid, grace_seconds=3) is True
    assert server.process_running(pid) is False
    child.wait()  # reap; the kill already happened
    # Graceful path on Windows used taskkill (no /F), which is fast.
    assert time.monotonic() - t0 < 15


def test_kill_process_dead_pid_returns_false():
    assert server.kill_process(99999999, grace_seconds=1) is False
    assert server.kill_process(0, grace_seconds=1) is False


# ---------------------------------------------------------------------------
# recover_orphan_workers
# ---------------------------------------------------------------------------
def test_recovery_marks_own_process_interrupted(data):
    """A .pid pointing at our own (live) process must be recognized and the
    job marked 已中断. We do NOT actually kill ourselves in the test — the
    recognition is what matters; kill_process against the test process would
    take the test down, so we verify the *detection* path and then clean up
    the .pid ourselves."""
    job_id = "f" * 32
    _make_job(data, job_id, status="运行中", name="self-orphan")
    _write_pid(data, job_id, os.getpid())

    # Detection: the PID is alive.
    assert server.process_running(os.getpid()) is True

    # Run recovery. It will attempt to SIGTERM/SIGKILL our own process.
    # To avoid killing the test runner, we monkeypatch kill_process to a no-op
    # that still reports "killed", then assert bookkeeping.
    calls = []

    def fake_kill(pid, grace_seconds=10):
        calls.append((pid, grace_seconds))
        return True

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(server, "kill_process", fake_kill)
    try:
        server.recover_orphan_workers()
    finally:
        monkeypatch.undo()

    # Bookkeeping: job marked 已中断, .pid removed, kill attempted with grace=5.
    assert calls == [(os.getpid(), 5)]
    assert not server.pid_path(job_id).exists()
    job = json.loads((data / job_id / "job.json").read_text(encoding="utf-8"))
    assert job["status"] == "已中断"


def test_recovery_kills_stale_live_child(data):
    """A .pid pointing at a real, still-running child must be killed for real
    (full integration: detection + kill + bookkeeping)."""
    job_id = "a" * 32
    _make_job(data, job_id, status="运行中", name="stale-worker")
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    _write_pid(data, job_id, child.pid)

    server.recover_orphan_workers()

    # The child should be gone.
    assert server.process_running(child.pid) is False
    child.wait()
    # Bookkeeping: .pid removed, job marked 已中断.
    assert not server.pid_path(job_id).exists()
    job = json.loads((data / job_id / "job.json").read_text(encoding="utf-8"))
    assert job["status"] == "已中断"


def test_recovery_skips_dead_pid_gracefully(data):
    """A .pid pointing at a non-existent PID is skipped gracefully: job is
    still marked 已中断 and the .pid file is removed, with no crash."""
    job_id = "b" * 32
    _make_job(data, job_id, status="运行中", name="ghost-worker")
    _write_pid(data, job_id, 99999999)

    # Should not raise, and should be fast (no grace wait for a dead PID).
    t0 = time.monotonic()
    server.recover_orphan_workers()
    assert time.monotonic() - t0 < 5

    assert not server.pid_path(job_id).exists()
    job = json.loads((data / job_id / "job.json").read_text(encoding="utf-8"))
    assert job["status"] == "已中断"


def test_recovery_handles_malformed_pid_file(data):
    """A corrupt .pid (non-numeric) is dropped without crashing."""
    job_id = "c" * 32
    _make_job(data, job_id, status="运行中", name="bad-pid")
    server.pid_path(job_id).write_text("not-a-number", encoding="utf-8")

    server.recover_orphan_workers()

    assert not server.pid_path(job_id).exists()
    # Job is left untouched (we could not resolve a PID to act on), but the
    # stale status is still swept to 已中断 by the startup pass in __main__;
    # here we only assert the .pid file was cleaned up and nothing crashed.


def test_recovery_noop_when_no_pid_files(data):
    """With no .pid files present, recovery is a no-op and does not crash."""
    job_id = "d" * 32
    _make_job(data, job_id, status="完成", name="done-job")
    before = (data / job_id / "job.json").read_text(encoding="utf-8")

    server.recover_orphan_workers()

    assert (data / job_id / "job.json").read_text(encoding="utf-8") == before
    assert list(data.glob("*.pid")) == []
