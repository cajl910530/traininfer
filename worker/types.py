"""运行时共享数据类型。

大对象（tokens、权重）保持张量在数据通道内流动，控制消息只携带
引用与摘要（规格 v1.2 第 2 节：所有大对象绕开控制面）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import torch


@dataclass(frozen=True)
class RolloutResult:
    """采样批。清单提交后方可训练（规格 5.1）。"""

    job_uid: str
    epoch: int
    step: int
    batch_id: str
    policy_version: int
    # (B, L) token ids；L = prompt_len + response_len
    tokens: torch.Tensor
    # (B, L) 1.0 表示响应位置，0 表示 prompt/padding
    response_mask: torch.Tensor
    # (B, L-1) 旧策略逐 token log probability
    old_log_probs: torch.Tensor
    sample_ids: tuple[str, ...]
    group_ids: tuple[str, ...]
    stop_reasons: tuple[str, ...]
    sampling: dict[str, Any] = field(default_factory=dict)
    # 数据对象校验摘要（批完整性校验用）
    digest: str = ""

    @property
    def num_samples(self) -> int:
        return int(self.tokens.shape[0])


@dataclass(frozen=True)
class RewardResult:
    """规则奖励输出。无效样本按配置整组丢弃或判本轮失败。"""

    batch_id: str
    rule_version: str
    rewards: torch.Tensor  # (B,)
    invalid_sample_ids: tuple[str, ...] = ()
    action: str = "ok"  # ok / drop_group / fail_round


@dataclass(frozen=True)
class TrainResult:
    """训练阶段输出：候选权重 + 指标。"""

    candidate_version: int
    loss: float
    grad_norm: float
    valid_tokens: int
    group_variance: float
    # 候选权重（CPU 上的 state dict 视图；同步计划消费）
    candidate_weights: dict[str, torch.Tensor]
    # 训练计算耗时 ms（用于切换开销统计，排除训练计算本身）
    compute_ms: float


@dataclass(frozen=True)
class SyncResult:
    """同步执行结果（rank 级）。"""

    rank: int
    completed_buckets: int
    completed_bytes: int
    duration_ms: float
    plan_hash: str
    # 峰值在途字节（CPU 交接路径记录）
    peak_inflight_bytes: int


@dataclass
class PhaseTimings:
    """单轮各阶段耗时（ms），用于切换开销比例统计。

    非 frozen：门禁侧作为跨轮累加器使用（协调器取差值得单轮值）。
    """

    rollout: float = 0.0
    reward: float = 0.0
    drain_sleep: float = 0.0
    train: float = 0.0
    sync: float = 0.0
    warmup_commit: float = 0.0
    train_compute: float = 0.0

    @property
    def switch_overhead_ms(self) -> float:
        """关键路径切换耗时并集：休眠排空、训练收尾/恢复(非计算)、同步、唤醒提交。"""
        train_overhead = max(0.0, self.train - self.train_compute)
        return self.drain_sleep + train_overhead + self.sync + self.warmup_commit
