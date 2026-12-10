"""阶段门禁单元测试：去重、epoch 封锁、阶段顺序、版本门禁、设备所有权。

对应 LLD 第 8 节状态安全验收：重复命令、旧 epoch 回执、混版本采样
与单一设备使用权。
"""

import pytest
import torch
from v1 import phase_pb2

from worker.checkpoint.snapshot import CheckpointStore
from worker.phase import JobConfig, PhaseGate
from worker.reward.rule import RuleRewardAdapter
from worker.rollout.reference import Policy, ReferenceRolloutAdapter
from worker.train.reference import ReferenceTrainerAdapter, TrainConfig
from worker.versions import VersionRegistry


@pytest.fixture
def setup(tmp_path):
    torch.manual_seed(42)
    device = torch.device("cpu")
    cfg = JobConfig()
    weights = Policy(cfg.vocab_size, cfg.hidden).state_dict()
    rollout = ReferenceRolloutAdapter(device, cfg.vocab_size, cfg.hidden)
    rollout.initialize(weights, policy_version=0)
    trainer = ReferenceTrainerAdapter(
        device, TrainConfig(), vocab_size=cfg.vocab_size, hidden=cfg.hidden
    )
    trainer.initialize(weights)
    reward = RuleRewardAdapter()
    reward.initialize(
        vocab_size=cfg.vocab_size, response_length=cfg.max_response_tokens
    )
    registry = VersionRegistry("job", initial_version=0)
    gate = PhaseGate(
        job_uid="job",
        epoch=1,
        config=cfg,
        rollout=rollout,
        trainer=trainer,
        reward=reward,
        registry=registry,
        device=device,
        store=CheckpointStore(tmp_path / "ckpt"),
    )
    return gate, cfg


def _cmd(gate, phase, step=1, op_id="op-1", **kw):
    cmd = phase_pb2.PhaseCommand(
        protocol_version=phase_pb2.PROTOCOL_V1,
        job_uid=gate.job_uid,
        epoch=gate.epoch,
        step=step,
        phase=phase,
        op_id=op_id,
    )
    cmd.expected_ranks.extend([0])
    for k, v in kw.items():
        if hasattr(v, "DESCRIPTOR"):
            getattr(cmd, k).CopyFrom(v)
        else:
            setattr(cmd, k, v)
    return cmd


def test_duplicate_command_returns_recorded_result(setup):
    gate, cfg = setup
    cmd = _cmd(gate, phase_pb2.ROLLOUT, op_id="op-r1", input_version=0)
    first = gate.dispatch(cmd)
    assert first.outcome == phase_pb2.OK
    second = gate.dispatch(cmd)  # 连接重建重发同一命令
    assert second.op_id == first.op_id
    assert second.outcome == first.outcome
    assert second.rank == first.rank


def test_stale_epoch_rejected(setup):
    gate, cfg = setup
    cmd = _cmd(gate, phase_pb2.ROLLOUT, op_id="op-r1")
    cmd.epoch = 99  # 旧/未来 epoch
    ack = gate.dispatch(cmd)
    assert ack.outcome == phase_pb2.STALE_EPOCH


def test_out_of_order_phase_rejected(setup):
    gate, cfg = setup
    # 期望 ROLLOUT，直接投递 TRAIN → 未来阶段丢弃。
    ack = gate.dispatch(_cmd(gate, phase_pb2.TRAIN, op_id="op-t1"))
    assert ack.outcome == phase_pb2.WRONG_VERSION
    # 被拒绝的命令不执行：下一步 ROLLOUT 仍可用新 opId 执行。
    ack = gate.dispatch(_cmd(gate, phase_pb2.ROLLOUT, op_id="op-r1", input_version=0))
    assert ack.outcome == phase_pb2.OK


def test_sampling_gate_rejects_uncommitted_version(setup):
    gate, cfg = setup
    # 采样只接受已提交版本：committed=0，尝试版本 1。
    ack = gate.dispatch(_cmd(gate, phase_pb2.ROLLOUT, op_id="op-r1", input_version=1))
    assert ack.outcome == phase_pb2.WRONG_VERSION
    assert "sampling gate" in ack.error_message


def test_job_identity_mismatch_rejected(setup):
    gate, cfg = setup
    ack = gate.dispatch(_cmd(gate, phase_pb2.ROLLOUT, op_id="op-r1"))
    # 另一个 job 的命令：
    cmd = _cmd(gate, phase_pb2.ROLLOUT, op_id="other")
    cmd.job_uid = "other-job"
    ack = gate.dispatch(cmd)
    assert ack.outcome == phase_pb2.INVALID_SPEC


def test_unsupported_protocol_version_rejected(setup):
    gate, cfg = setup
    cmd = _cmd(gate, phase_pb2.ROLLOUT, op_id="op-r1")
    cmd.protocol_version = phase_pb2.PROTOCOL_VERSION_UNSPECIFIED
    ack = gate.dispatch(cmd)
    assert ack.outcome == phase_pb2.UNSUPPORTED_CAPABILITY


def test_device_ownership_transitions(setup):
    """单一设备使用权：ROLLOUT 归 rollout，DRAIN_SLEEP 后归 trainer。"""
    gate, cfg = setup
    assert gate._device_owner == "rollout"  # noqa: SLF001
    gate.dispatch(_cmd(gate, phase_pb2.ROLLOUT, op_id="op-1", input_version=0))
    gate.dispatch(_cmd(gate, phase_pb2.REWARD, op_id="op-2"))
    assert gate._device_owner == "rollout"  # noqa: SLF001
    gate.dispatch(_cmd(gate, phase_pb2.DRAIN_SLEEP, op_id="op-3"))
    assert gate._device_owner == "trainer"  # noqa: SLF001


def test_full_rl_round_via_gate(setup):
    """完整一轮：版本 0 -> 1，逐张量交接校验由门禁强制执行。"""
    gate, cfg = setup
    ops = [
        (phase_pb2.ROLLOUT, "op-1", {"input_version": 0}),
        (phase_pb2.REWARD, "op-2", {}),
        (phase_pb2.DRAIN_SLEEP, "op-3", {}),
        (phase_pb2.TRAIN, "op-4", {"input_version": 0}),
        (phase_pb2.SYNC, "op-5", {}),
        (phase_pb2.WARMUP_COMMIT, "op-6", {"candidate_version": 1}),
    ]
    for phase, op_id, fields in ops:
        cmd = _cmd(gate, phase, step=1, op_id=op_id, **fields)
        if phase == phase_pb2.REWARD:
            # 协调器从 rollout 结果构造 batch_ref（digest 校验）。
            rr = gate._rollout_result  # noqa: SLF001
            cmd.batch_ref.batch_id = rr.batch_id
            cmd.batch_ref.digest = rr.digest
        ack = gate.dispatch(cmd)
        assert ack.outcome == phase_pb2.OK, f"{phase}: {ack.error_message}"
    assert gate.registry.committed_version == 1
    assert gate.last_weights_changed


def test_failed_command_not_reexecuted(setup):
    """同一 opId 失败后重发：返回已记录结果，不重复执行。"""
    gate, cfg = setup
    # 构造必然失败的 ROLLOUT（版本未提交）。
    cmd = _cmd(gate, phase_pb2.ROLLOUT, op_id="op-bad", input_version=7)
    first = gate.dispatch(cmd)
    assert first.outcome == phase_pb2.WRONG_VERSION
    second = gate.dispatch(cmd)
    assert second.outcome == phase_pb2.WRONG_VERSION
    # 状态未推进：正确的 ROLLOUT 仍可执行。
    ok = gate.dispatch(_cmd(gate, phase_pb2.ROLLOUT, op_id="op-good", input_version=0))
    assert ok.outcome == phase_pb2.OK
