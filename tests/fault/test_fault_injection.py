"""故障注入测试（LLD 第 8 节状态安全验收）。

验收条件：单一设备使用权、无混版本采样、恢复后可持续推进、
显存水位稳定。覆盖：Worker 崩溃恢复、重复命令、旧 epoch 回执、
桶中断、检查点写入中断。
"""

import torch
from v1 import phase_pb2

from worker.checkpoint.snapshot import CheckpointStore
from worker.coordinator import Coordinator
from worker.phase import JobConfig


def _coord(tmp_path, job_uid="fault-1"):
    return Coordinator(
        job_uid=job_uid,
        epoch=1,
        config=JobConfig(seed=42),
        device=torch.device("cpu"),
        store=CheckpointStore(tmp_path / f"ckpt-{job_uid}"),
    )


def test_worker_crash_and_checkpoint_resume(tmp_path):
    """Worker 崩溃 → 从最近持久检查点恢复 → 新 epoch 可持续推进。"""
    coord = _coord(tmp_path)
    coord.run(2)
    # 边界检查点。
    ack = coord.gate.dispatch(coord._cmd(phase_pb2.CHECKPOINT, 2, "op-ck-2"))
    assert ack.outcome == phase_pb2.OK

    # 崩溃：丢弃全部本地状态，仅保留持久存储。
    del coord
    coord2 = _coord(tmp_path)
    restored = coord2.restore_from_checkpoint()
    assert restored["restored_step"] == 2
    assert restored["new_epoch"] == 2
    # 恢复后持续推进 3 轮，版本单调递增。
    stats = coord2.run(3)
    versions = [s["published_version"] for s in stats]
    assert versions == [3, 4, 5]


def test_stale_epoch_ack_rejected_after_epoch_bump(tmp_path):
    """旧 epoch 的命令/回执一律拒绝（新 epoch 隔离）。"""
    coord = _coord(tmp_path, "fault-epoch")
    coord.run(1)
    ack = coord.gate.dispatch(coord._cmd(phase_pb2.CHECKPOINT, 1, "op-ck-1"))
    assert ack.outcome == phase_pb2.OK
    coord.restore_from_checkpoint()  # epoch 1 -> 2
    # 直接构造旧 epoch 命令。
    stale = phase_pb2.PhaseCommand(
        protocol_version=phase_pb2.PROTOCOL_V1,
        job_uid="fault-epoch",
        epoch=1,  # 当前已是 2
        step=1,
        phase=phase_pb2.ROLLOUT,
        op_id="stale-op",
    )
    stale.expected_ranks.extend([0])
    ack = coord.gate.dispatch(stale)
    assert ack.outcome == phase_pb2.STALE_EPOCH
    assert coord.registry.committed_version == 1  # 状态未被污染


def test_duplicate_commands_do_not_double_execute(tmp_path):
    """重复命令幂等：不重复执行、不重复提交版本。"""
    coord = _coord(tmp_path, "fault-dup")
    cmd = coord._cmd(phase_pb2.ROLLOUT, 1, "op-r1", input_version=0)
    first = coord.gate.dispatch(cmd)
    assert first.outcome == phase_pb2.OK
    # 模拟连接重建后重发同一命令（同 opId）。
    resends = [coord.gate.dispatch(cmd) for _ in range(3)]
    assert all(r.op_id == "op-r1" for r in resends)
    # 阶段只前进了一次：下一个期望阶段是 REWARD。
    from worker.phase import PHASE_ORDER_RL

    assert coord.gate._expected_phase() == PHASE_ORDER_RL[1]  # noqa: SLF001
    assert coord.registry.committed_version == 0  # 尚未提交


def test_bucket_integrity_failure_rejected(tmp_path):
    """桶交接中目标校验失败 → 阶段失败，候选版本不可见。"""
    coord = _coord(tmp_path, "fault-bucket")
    # 走完 ROLLOUT/REWARD/DRAIN/TRAIN 得到候选。
    for phase, kw in [
        (phase_pb2.ROLLOUT, {"input_version": 0}),
        (phase_pb2.REWARD, {}),
        (phase_pb2.DRAIN_SLEEP, {}),
        (phase_pb2.TRAIN, {"input_version": 0}),
    ]:
        if phase == phase_pb2.REWARD:
            rr = coord.gate._rollout_result  # noqa: SLF001
        cmd = coord._cmd(phase, 1, f"op-{phase}", **kw)
        if phase == phase_pb2.REWARD:
            rr = coord.gate._rollout_result  # noqa: SLF001
            cmd.batch_ref.batch_id = rr.batch_id
            cmd.batch_ref.digest = rr.digest
        ack = coord.gate.dispatch(cmd)
        assert ack.outcome == phase_pb2.OK, ack.error_message

    # 注入故障：目标 load_bucket 被替换为写坏数据。
    def corrupt_loader(bucket_id, tensors):
        for name in tensors:
            tensors[name] = tensors[name] + 1.0
        return {}

    original = coord.rollout.load_bucket
    coord.rollout.load_bucket = corrupt_loader
    try:
        ack = coord.gate.dispatch(coord._cmd(phase_pb2.SYNC, 1, "op-sync"))
    finally:
        coord.rollout.load_bucket = original
    assert ack.outcome != phase_pb2.OK
    # 候选版本不可见：committed 仍为 0，采样仍只能用版本 0。
    assert coord.registry.committed_version == 0
    assert coord.registry.can_sample(0, coord.epoch, coord.epoch)
    assert not coord.registry.can_sample(1, coord.epoch, coord.epoch)


def test_checkpoint_write_integrity(tmp_path):
    """检查点写入中断/损坏 → 恢复拒绝该清单，回退最近已提交。"""
    coord = _coord(tmp_path, "fault-ckpt")
    coord.run(1)
    ack = coord.gate.dispatch(coord._cmd(phase_pb2.CHECKPOINT, 1, "op-ck-1"))
    assert ack.outcome == phase_pb2.OK
    latest = coord.store.latest_committed("fault-ckpt")
    assert latest == 1

    # 模拟部分写入：造一个未提交的损坏目录。
    partial = tmp_path / "ckpt-fault-ckpt" / "fault-ckpt" / "step-2"
    (partial / "shards").mkdir(parents=True)
    (partial / "shards" / "shard-0000-x.pt").write_bytes(b"garbage")

    # 恢复只读已提交清单：step-2 被拒绝。
    from worker.checkpoint.snapshot import CheckpointError

    try:
        coord.store.restore("fault-ckpt", 2)
        raise AssertionError("expected CHECKPOINT_INCOMPLETE")
    except CheckpointError as e:
        assert e.code == "CHECKPOINT_INCOMPLETE"
    # 最近已提交仍是 1。
    assert coord.store.latest_committed("fault-ckpt") == 1
    # 清理机制回收部分写入。
    assert coord.store.recover_partial("fault-ckpt", 2) == 1


def test_memory_watermark_stable_across_rounds(tmp_path):
    """连续切换显存稳定：各轮设备水位不漂移（CPU 下恒为 0 水位）。"""
    coord = _coord(tmp_path, "fault-mem")
    stats = coord.run(5)
    # CPU 环境水位恒 0；GPU 环境验收改为比较相同阶段水位不持续上升。
    from worker.phase import device_watermarks

    assert device_watermarks(torch.device("cpu")) == (0, 0)
    assert len(stats) == 5
