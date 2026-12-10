"""训练适配器单元测试：批校验、组归一化、KL 配置约束、指标、快照恢复。"""

import pytest
import torch

from worker.reward.rule import RuleRewardAdapter
from worker.rollout.reference import Policy
from worker.train.reference import ReferenceTrainerAdapter, TrainConfig
from worker.types import RolloutResult


def _make_batch(vocab=8, group=4, resp=3, seed=1):
    torch.manual_seed(seed)
    prompts = torch.arange(vocab).repeat_interleave(group)
    tokens = prompts[:, None]
    old_lp = []
    for _ in range(resp):
        tokens = torch.cat(
            (tokens, torch.randint(0, vocab, (tokens.shape[0], 1))), dim=1
        )
        old_lp.append(torch.randn(tokens.shape[0]))
    bsz, seq = tokens.shape
    mask = torch.zeros(bsz, seq)
    mask[:, 1:] = 1.0
    return RolloutResult(
        job_uid="j",
        epoch=1,
        step=1,
        batch_id="b1",
        policy_version=0,
        tokens=tokens,
        response_mask=mask,
        old_log_probs=torch.stack(old_lp, dim=1),
        sample_ids=tuple(f"s{i}" for i in range(bsz)),
        group_ids=tuple(f"grp-{i // group}" for i in range(bsz)),
        stop_reasons=tuple("length" for _ in range(bsz)),
        sampling={"group_size": group},
    )


def _setup(config=None):
    torch.manual_seed(7)
    device = torch.device("cpu")
    w = Policy(8, 32).state_dict()
    trainer = ReferenceTrainerAdapter(device, config or TrainConfig())
    trainer.initialize(w)
    return trainer, w


def test_update_produces_candidate_and_metrics():
    trainer, w = _setup()
    batch = _make_batch()
    reward = RuleRewardAdapter()
    reward.initialize(vocab_size=8, response_length=3)
    res = trainer.update(batch, reward.score(batch))
    assert torch.isfinite(torch.tensor(res.loss))
    assert res.valid_tokens > 0
    assert res.group_variance >= 0
    assert set(res.candidate_weights) == set(w)
    # 训练确实改动了权重（lr=0.25，两轮更新）。
    assert any(not torch.equal(res.candidate_weights[k], w[k]) for k in w)


def test_kl_requires_reference_model():
    """kl_coef>0 且未提供参考模型：入场即拒绝（INVALID_SPEC）。"""
    torch.manual_seed(7)
    w = Policy(8, 32).state_dict()
    trainer = ReferenceTrainerAdapter(torch.device("cpu"), TrainConfig(kl_coef=0.1))
    with pytest.raises(RuntimeError) as e:
        trainer.initialize(w)
    assert "kl" in str(e.value).lower()


def test_kl_zero_minimal_config_has_no_reference():
    """KL 为零的最小配置可无参考模型。"""
    trainer, w = _setup(TrainConfig(kl_coef=0.0))
    assert trainer._ref_model is None  # noqa: SLF001
    res = trainer.update(_make_batch(), _reward_for(_make_batch()))
    assert torch.isfinite(torch.tensor(res.loss))


def test_kl_with_reference_adds_nonnegative_grpo_penalty():
    torch.manual_seed(3)
    base = Policy(8, 32).state_dict()
    torch.manual_seed(99)
    other = Policy(8, 32).state_dict()  # 不同的参考模型
    t0 = ReferenceTrainerAdapter(
        torch.device("cpu"), TrainConfig(kl_coef=0.0, update_epochs=1)
    )
    t0.initialize(base)
    t1 = ReferenceTrainerAdapter(
        torch.device("cpu"), TrainConfig(kl_coef=0.5, update_epochs=1)
    )
    t1.initialize(base, ref_weights=other)
    batch = _make_batch(seed=11)
    rewards = _reward_for(batch)
    with torch.no_grad():
        positions = batch.tokens[:, 1:, None]
        policy = t1._model(batch.tokens[:, :-1]).log_softmax(-1).gather(-1, positions)
        reference = (
            t1._ref_model(batch.tokens[:, :-1]).log_softmax(-1).gather(-1, positions)
        )
        ratio = (reference - policy).exp()
        expected = 0.5 * (ratio - ratio.log() - 1).mean().item()
    assert expected > 0
    baseline = t0.update(batch, rewards).loss
    actual = t1.update(batch, rewards).loss
    assert actual - baseline == pytest.approx(expected, abs=1e-6)


def test_empty_batch_rejected():
    trainer, _ = _setup()
    empty = RolloutResult(
        job_uid="j",
        epoch=1,
        step=1,
        batch_id="b1",
        policy_version=0,
        tokens=torch.empty(0, 2, dtype=torch.long),
        response_mask=torch.empty(0, 2),
        old_log_probs=torch.empty(0, 1),
        sample_ids=(),
        group_ids=(),
        stop_reasons=(),
    )
    with pytest.raises(RuntimeError) as e:
        trainer.update(empty, _reward_for(empty))
    assert "BATCH_INCOMPLETE" in str(e.value)


def test_batch_id_mismatch_rejected():
    trainer, _ = _setup()
    batch = _make_batch()
    r = RuleRewardAdapter()
    r.initialize(vocab_size=8, response_length=3)
    rewards = r.score(batch)
    from worker.types import RewardResult

    bad = RewardResult(
        batch_id="other", rule_version="rule-v1", rewards=rewards.rewards
    )
    with pytest.raises(RuntimeError) as e:
        trainer.update(batch, bad)
    assert "BATCH_INCOMPLETE" in str(e.value)


def test_snapshot_restore_roundtrip():
    trainer, _ = _setup()
    batch = _make_batch()
    r = RuleRewardAdapter()
    r.initialize(vocab_size=8, response_length=3)
    trainer.update(batch, r.score(batch))
    snap = trainer.snapshot()
    before = trainer.export_shards()

    trainer2 = ReferenceTrainerAdapter(torch.device("cpu"), TrainConfig())
    trainer2.restore(snap)
    after = trainer2.export_shards()
    for k in before:
        assert torch.equal(before[k], after[k]), k
    assert trainer2._step == 1  # noqa: SLF001


def _reward_for(batch):
    r = RuleRewardAdapter()
    r.initialize(vocab_size=8, response_length=batch.tokens.shape[1] - 1)
    return r.score(batch)
