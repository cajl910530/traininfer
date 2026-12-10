"""同步规则奖励适配器。

首发规则奖励：合成任务为"按序续写"——响应第 i 个 token 应等于
(prompt 首 token + i) % VOCAB。奖励为逐样本正确率标量。
服务化后以 batchId 去重并校验结果完整（M3+）。
"""

from __future__ import annotations

import torch

from worker.types import RewardResult, RolloutResult

RULE_VERSION = "rule-v1"


class RuleRewardAdapter:
    def __init__(self, on_invalid_sample: str = "drop_group"):
        """on_invalid_sample: drop_group（整组丢弃）或 fail_round（判本轮失败）。"""
        if on_invalid_sample not in ("drop_group", "fail_round"):
            raise ValueError(f"invalid on_invalid_sample: {on_invalid_sample}")
        self._on_invalid = on_invalid_sample

    @property
    def capabilities(self) -> dict:
        return {"type": "rule", "rule_version": RULE_VERSION, "sync": True}

    def initialize(self, *, vocab_size: int, response_length: int) -> None:
        self._vocab = vocab_size
        self._response_length = response_length

    def score(self, batch: RolloutResult) -> RewardResult:
        if batch.num_samples == 0:
            return RewardResult(
                batch_id=batch.batch_id,
                rule_version=RULE_VERSION,
                rewards=torch.empty(0),
                invalid_sample_ids=(),
                action="ok",
            )

        tokens = batch.tokens
        prompt_first = tokens[:, 0]
        # 目标序列：第 i 个响应 token = (prompt + i) % VOCAB，i = 1..L-1
        arange = torch.arange(1, tokens.shape[1], device=tokens.device)
        targets = (prompt_first[:, None] + arange) % self._vocab
        correct = (tokens[:, 1:] == targets).float()
        rewards = correct.mean(dim=1)

        # 无效样本判定：全零奖励且 mask 不完整的样本。
        mask_sum = batch.response_mask.sum(dim=1)
        invalid = [
            batch.sample_ids[i]
            for i in range(batch.num_samples)
            if (mask_sum[i].item() != tokens.shape[1] - 1)
        ]
        action = "ok"
        if invalid:
            action = self._on_invalid
        return RewardResult(
            batch_id=batch.batch_id,
            rule_version=RULE_VERSION,
            rewards=rewards,
            invalid_sample_ids=tuple(invalid),
            action=action,
        )

    def shutdown(self) -> None:
        pass
