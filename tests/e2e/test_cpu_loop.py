"""CPU 端到端闭环测试（M1 验收的 CPU 层）。

- 版本递增与每轮逐张量交接校验（门禁强制）。
- 检查点恢复：新 epoch、数据游标重放、恢复后可持续推进。
- OfflineTrain：TRAIN -> CHECKPOINT 循环。
- 切换开销比例可统计（P95 口径与 LLD 第 1 节一致）。
"""

import torch

from worker.checkpoint.snapshot import CheckpointStore
from worker.coordinator import Coordinator
from worker.phase import JobConfig


def _coord(tmp_path, **cfg):
    config = JobConfig(
        seed=42,
        checkpoint_every_steps=cfg.pop("checkpoint_every_steps", 0),
        **cfg,
    )
    return Coordinator(
        job_uid="e2e-rl",
        epoch=1,
        config=config,
        device=torch.device("cpu"),
        store=CheckpointStore(tmp_path / "ckpt"),
    )


def test_rl_loop_versions_increment_and_handoff_verified(tmp_path):
    coord = _coord(tmp_path)
    stats = coord.run(5)
    assert [s["published_version"] for s in stats] == [1, 2, 3, 4, 5]
    assert all(s["weights_changed"] for s in stats)
    assert all(
        s["loss"] is not None and torch.isfinite(torch.tensor(s["loss"])) for s in stats
    )
    assert all(s["reward_mean"] is not None for s in stats)
    # 每轮 sync 均完成 7 张量桶交接。
    assert all(s["sync"]["buckets"] == 7 for s in stats)
    # 开销比例在 (0,1)。
    assert all(0.0 < s["overhead_ratio"] < 1.0 for s in stats)


def test_checkpoint_restore_new_epoch_and_resumes(tmp_path):
    config = JobConfig(seed=42)
    coord = Coordinator(
        job_uid="e2e-ck",
        epoch=1,
        config=config,
        device=torch.device("cpu"),
        store=CheckpointStore(tmp_path / "ckpt"),
    )
    coord.run(3)
    # 手动在步 3 打检查点（模拟 checkpoint.everySteps=3）。
    from v1 import phase_pb2

    ack = coord.gate.dispatch(coord._cmd(phase_pb2.CHECKPOINT, 3, "op-ck-3"))
    assert ack.outcome == phase_pb2.OK

    # 模拟 worker 崩溃：丢弃协调器，从持久检查点恢复新协调器。
    coord2 = Coordinator(
        job_uid="e2e-ck",
        epoch=1,
        config=JobConfig(seed=42),
        device=torch.device("cpu"),
        store=CheckpointStore(tmp_path / "ckpt"),
    )
    restored = coord2.restore_from_checkpoint()
    assert restored["restored_step"] == 3
    assert restored["new_epoch"] == 2  # 新 epoch 与旧样本隔离
    assert restored["weight_version"] == 3

    # 恢复后可持续推进：从游标 3 重放，继续版本递增。
    stats = coord2.run(2)
    assert stats[0]["rollout_version"] == 3
    assert [s["published_version"] for s in stats] == [4, 5]


def test_offline_train_checkpoint_loop(tmp_path):
    config = JobConfig(workload_kind="OfflineTrain", seed=7)
    coord = Coordinator(
        job_uid="e2e-off",
        epoch=1,
        config=config,
        device=torch.device("cpu"),
        store=CheckpointStore(tmp_path / "ckpt"),
    )
    stats = coord.run_offline(3)
    assert len(stats) == 3
    # 每轮 TRAIN+CHECKPOINT 后持久检查点前进。
    assert coord.store.latest_committed("e2e-off") == 3
    restored = coord.store.restore("e2e-off")
    assert restored["step"] == 3


def test_overhead_ratio_p95_reported(tmp_path):
    """P95 口径：逐轮比例取 P95（LLD 第 1 节验收口径）。"""
    coord = _coord(tmp_path)
    stats = coord.run(5)
    ratios = sorted(s["overhead_ratio"] for s in stats)
    assert 0 < len(ratios) == 5
    p95 = ratios[int(0.95 * (len(ratios) - 1))]
    assert p95 > 0


def test_cpu_run_marks_device_memory_unavailable(tmp_path):
    stats = _coord(tmp_path).run(1)[0]
    assert stats["device_memory"] is None
    assert "drain_sleep" in stats["phase_ms"]


def test_cuda_phase_metrics_include_peak_and_whole_device_free_memory(
    tmp_path, monkeypatch
):
    coord = _coord(tmp_path)
    coord.device = torch.device("cuda:0")
    resets = []
    monkeypatch.setattr(torch.cuda, "reset_peak_memory_stats", resets.append)
    monkeypatch.setattr(torch.cuda, "max_memory_allocated", lambda device: 3 * 2**20)
    monkeypatch.setattr(
        torch.cuda, "mem_get_info", lambda device: (12 * 2**20, 16 * 2**20)
    )
    stats = coord.run(1)[0]
    phases = stats["device_memory"]
    assert len(resets) == len(phases)
    assert phases["sync"]["peak_active_mib"] == 3
    assert phases["drain_sleep"]["device_free_mib"] == 12
    coord.rollout_device = torch.device("cuda:1")
    resets.clear()
    monkeypatch.setattr(torch.cuda, "memory_allocated", lambda device: 2 * 2**20)
    monkeypatch.setattr(torch.cuda, "memory_reserved", lambda device: 4 * 2**20)
    split = coord.run(1)[0]
    assert split["memory_sample_device"] == "cuda:0"
    assert split["rollout_memory_sample_device"] == "cuda:1"
    assert resets == [coord.device, coord.rollout_device] * len(phases)
    assert split["rollout_device_memory"]["sync"]["reserved_mib"] == 4


def test_reference_rollout_offloads_weights_before_training(monkeypatch):
    from unittest.mock import Mock

    from worker.rollout.reference import ReferenceRolloutAdapter

    device = torch.device("cuda:0")
    rollout = ReferenceRolloutAdapter(device)
    model = Mock()
    rollout._model = model
    monkeypatch.setattr(torch.cuda, "synchronize", Mock())
    empty_cache = Mock()
    monkeypatch.setattr(torch.cuda, "empty_cache", empty_cache)
    rollout.drain()
    rollout.sleep()
    model.to.assert_called_once_with("cpu")
    empty_cache.assert_called_once()
    rollout.wake_weights()
    assert model.to.call_args.args == (device,)


def test_split_layout_rejects_missing_second_cuda_device(monkeypatch, capsys):
    import pytest

    from worker.run_loop import main

    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    monkeypatch.setattr(torch.cuda, "device_count", lambda: 1)
    with pytest.raises(SystemExit) as error:
        main(["--device", "cuda-split", "--steps", "1"])
    assert error.value.code == 2
    assert "two CUDA devices" in capsys.readouterr().err


def test_offline_worker_honors_checkpoint_request_and_leaves_restorable_state(tmp_path):
    import json
    import time

    from worker.run_loop import main

    request = tmp_path / "request"
    request.write_text(
        json.dumps(
            {"id": "req-1", "attempt": "attempt-0", "deadline": int(time.time()) + 60}
        ),
        encoding="utf-8",
    )
    store_dir = tmp_path / "store"
    result = main(
        [
            "--device",
            "cpu",
            "--workload",
            "OfflineTrain",
            "--steps",
            "3",
            "--store-dir",
            str(store_dir),
            "--job-id",
            "preempt-test",
            "--checkpoint-request",
            str(request),
            "--attempt",
            "attempt-0",
        ]
    )
    assert result == 75
    store = CheckpointStore(store_dir)
    assert store.latest_committed("preempt-test") == 1
    assert store.restore("preempt-test")["step"] == 1


def test_kl_resume_requires_original_reference_policy(tmp_path):
    import pytest

    coord = _coord(tmp_path, kl_coef=0.02, checkpoint_every_steps=1)
    coord.run(1)
    resumed = _coord(tmp_path, kl_coef=0.02)
    assert resumed.restore_from_checkpoint()["restored_step"] == 1
    assert resumed.run(1)[0]["published_version"] == 2
    assert all(
        not parameter.requires_grad
        for parameter in resumed.trainer._ref_model.parameters()
    )
    with pytest.raises(RuntimeError, match="KL reference"):
        Coordinator(
            job_uid=coord.job_uid,
            store=coord.store,
            config=JobConfig(seed=43, kl_coef=0.02),
        ).restore_from_checkpoint()
    with pytest.raises(RuntimeError, match="KL reference"):
        _coord(tmp_path).restore_from_checkpoint()
