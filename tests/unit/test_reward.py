"""规则奖励适配器单元测试。"""

import torch

from worker.reward.rule import RULE_VERSION, RuleRewardAdapter
from worker.types import RolloutResult


def _batch(tokens, sample_ids, group_ids):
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
        old_log_probs=torch.zeros(bsz, seq - 1),
        sample_ids=tuple(sample_ids),
        group_ids=tuple(group_ids),
        stop_reasons=tuple("length" for _ in sample_ids),
    )


def test_reward_is_fraction_of_correct_continuation():
    r = RuleRewardAdapter()
    r.initialize(vocab_size=8, response_length=3)
    # prompt=0，目标响应 = 1,2,3。全对 → 1.0；错一个 → 2/3。
    tokens = torch.tensor([[0, 1, 2, 3], [0, 1, 5, 3]])
    res = r.score(_batch(tokens, ["s0", "s1"], ["g0", "g1"]))
    assert res.rule_version == RULE_VERSION
    assert torch.isclose(res.rewards[0], torch.tensor(1.0))
    assert torch.isclose(res.rewards[1], torch.tensor(2.0 / 3.0))
    assert res.action == "ok"


def test_invalid_sample_policy_drop_group():
    r = RuleRewardAdapter(on_invalid_sample="drop_group")
    r.initialize(vocab_size=8, response_length=2)
    tokens = torch.tensor([[0, 1, 2]])
    b = _batch(tokens, ["s0"], ["g0"])
    # 制造不完整 mask：最后一列清零 → 判定无效样本。
    mask = b.response_mask.clone()
    mask[0, -1] = 0.0
    b2 = RolloutResult(
        job_uid="j",
        epoch=1,
        step=1,
        batch_id="b1",
        policy_version=0,
        tokens=b.tokens,
        response_mask=mask,
        old_log_probs=b.old_log_probs,
        sample_ids=b.sample_ids,
        group_ids=b.group_ids,
        stop_reasons=b.stop_reasons,
    )
    res = r.score(b2)
    assert res.invalid_sample_ids == ("s0",)
    assert res.action == "drop_group"


def test_invalid_sample_policy_fail_round():
    r = RuleRewardAdapter(on_invalid_sample="fail_round")
    r.initialize(vocab_size=8, response_length=2)
    tokens = torch.tensor([[0, 1, 2]])
    mask = torch.zeros(1, 3)
    mask[0, 1] = 1.0  # 不完整
    b = RolloutResult(
        job_uid="j",
        epoch=1,
        step=1,
        batch_id="b1",
        policy_version=0,
        tokens=tokens,
        response_mask=mask,
        old_log_probs=torch.zeros(1, 2),
        sample_ids=("s0",),
        group_ids=("g0",),
        stop_reasons=("length",),
    )
    assert r.score(b).action == "fail_round"


def test_empty_batch():
    r = RuleRewardAdapter()
    r.initialize(vocab_size=8, response_length=1)
    tokens = torch.empty(0, 2, dtype=torch.long)
    b = RolloutResult(
        job_uid="j",
        epoch=1,
        step=1,
        batch_id="b1",
        policy_version=0,
        tokens=tokens,
        response_mask=torch.empty(0, 2),
        old_log_probs=torch.empty(0, 1),
        sample_ids=(),
        group_ids=(),
        stop_reasons=(),
    )
    res = r.score(b)
    assert res.rewards.numel() == 0 and res.action == "ok"
