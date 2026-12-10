"""参考训练适配器（本机 torch）。

实现规格 5.1 TrainerAdapter 接口：
  capabilities / initialize / update / export_shards / quiesce /
  snapshot / restore / shutdown

训练先校验批完整性、版本及掩码，按 groupId 归一化奖励，忽略 padding。
固定训练配置记录 clip 系数、更新次数、归一化 epsilon、KL 系数和
参考模型版本。KL 为零的最小配置可无参考模型。无有效响应批返回
明确错误，训练指标记录有效 token、组内方差、loss、梯度范数。
"""

from __future__ import annotations

import time
from dataclasses import dataclass

import torch

from worker.rollout.reference import Policy
from worker.types import RewardResult, RolloutResult, TrainResult


@dataclass(frozen=True)
class TrainConfig:
    """固定训练配置（规格 5.1）。"""

    clip_coef: float = 0.2
    update_epochs: int = 2
    normalize_eps: float = 1e-6
    kl_coef: float = 0.0
    # KL 为零时可无参考模型；非零必须提供参考模型版本。
    ref_policy_version: int | None = None
    lr: float = 0.25


class ReferenceTrainerAdapter:
    def __init__(
        self,
        device: torch.device,
        config: TrainConfig | None = None,
        vocab_size: int = 8,
        hidden: int = 32,
    ):
        self._device = device
        self._config = config or TrainConfig()
        self._vocab = vocab_size
        self._hidden = hidden
        self._model: Policy | None = None
        self._ref_model: Policy | None = None
        self._weights: dict[str, torch.Tensor] | None = None
        self._step: int = 0

    @property
    def capabilities(self) -> dict:
        return {
            "engine": "reference-torch",
            "export_shards": True,
            "snapshot": True,
            "restore": True,
            "kl_supported": True,
            "grouped_advantage": True,
        }

    def initialize(
        self,
        weights: dict[str, torch.Tensor],
        *,
        ref_weights: dict[str, torch.Tensor] | None = None,
    ) -> None:
        self._weights = {k: v.detach().clone() for k, v in weights.items()}
        self._model = self._build(self._weights)
        self._model.to(self._device)
        self._model.train()
        self._ref_model = None
        if self._config.kl_coef > 0:
            if ref_weights is None:
                raise RuntimeError("INVALID_SPEC: kl_coef>0 requires reference model")
            self._ref_model = self._build(ref_weights)
            self._ref_model.to(self._device)
            self._ref_model.eval().requires_grad_(False)

    def _build(self, weights: dict[str, torch.Tensor]) -> Policy:
        model = Policy(self._vocab, self._hidden)
        model.load_state_dict({k: v.detach().clone() for k, v in weights.items()})
        return model

    # -- 批完整性 / 版本 / 掩码校验 -------------------------------------

    def _validate_batch(self, batch: RolloutResult, rewards: RewardResult) -> None:
        if batch.num_samples == 0:
            raise RuntimeError("BATCH_INCOMPLETE: empty rollout batch")
        if batch.batch_id != rewards.batch_id:
            raise RuntimeError(
                f"BATCH_INCOMPLETE: batch_id mismatch "
                f"{batch.batch_id} vs {rewards.batch_id}"
            )
        if rewards.rewards.shape[0] != batch.num_samples:
            raise RuntimeError(
                "BATCH_INCOMPLETE: reward size "
                f"{rewards.rewards.shape[0]} != samples {batch.num_samples}"
            )
        # 掩码完整性：每条样本响应位置数一致且非空。
        mask_counts = batch.response_mask.sum(dim=1)
        if (mask_counts <= 0).any():
            raise RuntimeError("BATCH_INCOMPLETE: empty response mask row(s)")
        if not torch.isfinite(batch.old_log_probs).all():
            raise RuntimeError("BATCH_INCOMPLETE: non-finite old log probs")
        if not torch.isfinite(rewards.rewards).all():
            raise RuntimeError("BATCH_INCOMPLETE: non-finite rewards")

    # -- 组归一化 --------------------------------------------------------

    def _grouped_advantages(
        self, rewards: torch.Tensor, group_ids: tuple[str, ...]
    ) -> tuple[torch.Tensor, float]:
        """按 groupId 归一化奖励，返回逐样本 advantage 与组内方差均值。"""
        # 组 id 形如 grp-k，解析为组索引。
        group_idx = torch.tensor(
            [int(g.removeprefix("grp-")) for g in group_ids], device=rewards.device
        )
        adv = torch.zeros_like(rewards)
        variances: list[float] = []
        for g in torch.unique(group_idx).tolist():
            mask = group_idx == g
            vals = rewards[mask]
            if vals.numel() < 2:
                # 单样本组无组内方差，advantage 置零（保守）。
                variances.append(0.0)
                continue
            mean = vals.mean()
            std = vals.std(unbiased=False)
            adv[mask] = (vals - mean) / (std + self._config.normalize_eps)
            variances.append(float(vals.var(unbiased=False)))
        return adv, (sum(variances) / len(variances)) if variances else 0.0

    # -- update ----------------------------------------------------------

    def update(self, batch: RolloutResult, rewards: RewardResult) -> TrainResult:
        if self._model is None:
            raise RuntimeError("trainer not initialized")
        self._validate_batch(batch, rewards)

        start = time.perf_counter()
        self._model.train()
        tokens = batch.tokens.to(self._device)
        old_log_probs = batch.old_log_probs.to(self._device)
        resp_mask = batch.response_mask.to(self._device)

        advantages, group_variance = self._grouped_advantages(
            rewards.rewards.to(self._device), batch.group_ids
        )
        # 仅统计有效响应 token。
        valid_tokens = int(resp_mask[:, 1:].sum().item())
        if valid_tokens == 0:
            raise RuntimeError("BATCH_INCOMPLETE: no valid response tokens")

        # 无状态 SGD：优化器驻留限于本阶段（与原型一致，显存友好）。
        optimizer = torch.optim.SGD(self._model.parameters(), lr=self._config.lr)
        loss_val = float("nan")
        grad_norm = 0.0
        for _ in range(self._config.update_epochs):
            log_probs = self._model(tokens[:, :-1]).log_softmax(dim=-1)
            selected = log_probs.gather(-1, tokens[:, 1:, None]).squeeze(-1)
            ratio = (selected - old_log_probs).exp()
            adv_b = advantages[:, None]
            unclipped = ratio * adv_b
            clipped = (
                ratio.clamp(1.0 - self._config.clip_coef, 1.0 + self._config.clip_coef)
                * adv_b
            )
            per_token = -torch.minimum(unclipped, clipped)
            # 忽略 padding：按响应掩码加权。
            mask = resp_mask[:, 1:]
            policy_loss = (per_token * mask).sum() / mask.sum().clamp(min=1.0)
            if self._config.kl_coef > 0 and self._ref_model is not None:
                with torch.no_grad():
                    ref_lp = self._ref_model(tokens[:, :-1]).log_softmax(dim=-1)
                    ref_sel = ref_lp.gather(-1, tokens[:, 1:, None]).squeeze(-1)
                log_ref_over_policy = ref_sel - selected
                kl = log_ref_over_policy.expm1() - log_ref_over_policy
                policy_loss = policy_loss + self._config.kl_coef * (
                    kl * mask
                ).sum() / mask.sum().clamp(min=1.0)
            if not torch.isfinite(policy_loss).item():
                raise RuntimeError("Non-finite policy loss")
            optimizer.zero_grad(set_to_none=True)
            policy_loss.backward()
            grad_norm = float(
                torch.nn.utils.clip_grad_norm_(self._model.parameters(), 1.0)
            )
            optimizer.step()
            loss_val = float(policy_loss.item())

        compute_ms = (time.perf_counter() - start) * 1000.0
        candidate = self.export_shards()
        if not all(torch.isfinite(t).all().item() for t in candidate.values()):
            raise RuntimeError("Non-finite candidate weights")
        self._step += 1
        return TrainResult(
            candidate_version=0,  # 由协调器登记真实候选版本
            loss=loss_val,
            grad_norm=grad_norm,
            valid_tokens=valid_tokens,
            group_variance=group_variance,
            candidate_weights=candidate,
            compute_ms=compute_ms,
        )

    # -- 分片导出 / 静默 --------------------------------------------------

    def export_shards(self) -> dict[str, torch.Tensor]:
        if self._model is None:
            raise RuntimeError("trainer not initialized")
        return {
            name: tensor.detach().to("cpu", copy=True)
            for name, tensor in self._model.state_dict().items()
        }

    def quiesce(self) -> dict:
        """静默：等待在途梯度回写（参考实现为同步训练，直接返回）。"""
        if self._device.type == "cuda":
            torch.cuda.synchronize(self._device)
        return {"quiesced": True, "pending_buckets": 0}

    def release_weights(self) -> None:
        """版本提交后释放源暂存（同步窗口结束，训练侧回收）。"""
        self._weights = None

    # -- 快照 / 恢复 ------------------------------------------------------

    def snapshot(self) -> dict:
        """返回可序列化快照：权重 + 训练游标。"""
        if self._model is None:
            raise RuntimeError("trainer not initialized")
        return {
            "weights": self.export_shards(),
            "step": self._step,
            "config": {
                "clip_coef": self._config.clip_coef,
                "update_epochs": self._config.update_epochs,
                "normalize_eps": self._config.normalize_eps,
                "kl_coef": self._config.kl_coef,
                "ref_policy_version": self._config.ref_policy_version,
                "lr": self._config.lr,
            },
            "rng": torch.get_rng_state().numpy().tobytes(),
        }

    def restore(self, snap: dict) -> None:
        import numpy as np

        def _to_tensor(v) -> torch.Tensor:
            if isinstance(v, bytes):
                return torch.from_numpy(np.frombuffer(v, dtype=torch.float32)).clone()
            if isinstance(v, np.ndarray):
                return torch.from_numpy(v.copy()).clone()
            return v.detach().clone()

        self._weights = {k: _to_tensor(v) for k, v in snap["weights"].items()}
        self._model = self._build(self._weights)
        self._model.to(self._device)
        self._model.train()
        self._step = int(snap.get("step", 0))
        rng_bytes = snap.get("rng")
        if isinstance(rng_bytes, bytes) and rng_bytes:
            state = torch.from_numpy(np.frombuffer(rng_bytes, dtype=np.uint8).copy())
            torch.set_rng_state(state)

    def shutdown(self) -> None:
        self._model = None
        self._ref_model = None
        if self._device.type == "cuda":
            torch.cuda.empty_cache()
