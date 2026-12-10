"""显存预算门禁（规格 v1.2 第 5.2 节）。

每 rank 分四类预算：常驻、训练、推理、同步。
同步预算显式包括训练源、目标权重、桶租借和非托管分配。
启动前用权重规模与实测安全余量校验，通过阶段观测检查偏差。
"""

from __future__ import annotations

from dataclasses import dataclass, replace


@dataclass(frozen=True)
class RankBudget:
    """单 rank 四类预算（字节）。"""

    resident: int
    train: int
    inference: int
    sync: int
    # 同步预算的显式构成（可观测性要求）
    sync_source_weights: int = 0
    sync_target_weights: int = 0
    sync_bucket_borrow: int = 0
    sync_unmanaged: int = 0
    # 实测安全余量（字节）
    safety_margin: int = 0

    @property
    def total(self) -> int:
        return self.resident + self.train + self.inference + self.sync

    def validate_sync_composition(self) -> None:
        parts = (
            self.sync_source_weights
            + self.sync_target_weights
            + self.sync_bucket_borrow
            + self.sync_unmanaged
        )
        if parts > self.sync:
            raise BudgetError(
                f"sync composition {parts} exceeds sync budget {self.sync}"
            )


@dataclass(frozen=True)
class PhaseObservation:
    """阶段观测：实际占用与预算偏差检查。"""

    phase: str
    active_bytes: int
    reserved_bytes: int
    # 该阶段允许使用的预算类别
    budget: RankBudget
    kind: str  # "inference" | "train" | "sync" | "resident"
    # 允许的相对偏差（启动前校验后由阶段观测检查）
    tolerance: float = 0.10

    def limit(self) -> int:
        return {
            "inference": self.budget.inference,
            "train": self.budget.train,
            "sync": self.budget.sync,
            "resident": self.budget.resident,
        }[self.kind]

    def deviation(self) -> float:
        limit = self.limit()
        if limit <= 0:
            return 0.0
        return (self.active_bytes - limit) / limit


class BudgetError(RuntimeError):
    pass


def validate_startup(
    *,
    total_device_bytes: int,
    weights_bytes: int,
    measured_overhead_bytes: int,
    sync_peak_bytes: int,
    min_margin_ratio: float = 0.02,
) -> RankBudget:
    """启动前准入：用权重规模与实测余量构造预算并校验。

    80GiB 卡起始测算比例（LLD 3.1）：
      常驻 2GiB、动态池 76GiB、安全余量 2GiB。
      Rollout 权重/KV/工作区 20%/70%/10%；
      Train 权重/梯度/激活/设备侧优化器 20%/20%/45%/15%。
    这里按权重规模反推最小可行设备容量，低于则拒绝入场。
    """
    if total_device_bytes <= 0:
        raise BudgetError("device capacity must be positive")
    min_required = weights_bytes * 2 + sync_peak_bytes + measured_overhead_bytes
    if min_required > total_device_bytes:
        raise BudgetError(
            f"minimum required {min_required} exceeds device {total_device_bytes}"
        )
    margin = int(total_device_bytes * min_margin_ratio)
    resident = min(measured_overhead_bytes, int(total_device_bytes * 0.05))
    # 同步窗口允许两侧权重同时驻留（LLD 3.1 共置合计峰值准入）。
    sync = max(sync_peak_bytes, weights_bytes * 2)
    dynamic = total_device_bytes - resident - sync - margin
    if dynamic <= 0:
        raise BudgetError(
            f"no dynamic pool left: device={total_device_bytes} "
            f"resident={resident} sync={sync} margin={margin}"
        )
    # 推理与训练各占动态池一半初值；推理侧必须能驻留完整权重。
    inference = dynamic // 2
    train = dynamic - inference
    if inference < weights_bytes:
        raise BudgetError(
            f"inference pool {inference} cannot hold full weights {weights_bytes}"
        )
    budget = RankBudget(
        resident=resident,
        train=train,
        inference=inference,
        sync=sync,
        sync_source_weights=weights_bytes,
        sync_target_weights=weights_bytes,
        sync_bucket_borrow=max(0, sync_peak_bytes - weights_bytes * 2),
        sync_unmanaged=0,
        safety_margin=margin,
    )
    budget.validate_sync_composition()
    if budget.total + budget.safety_margin > total_device_bytes:
        raise BudgetError("budget composition exceeds device capacity")
    return budget


def check_observation(obs: PhaseObservation) -> bool:
    """阶段观测偏差检查：偏差超过容差返回 False（触发预算复核告警）。"""
    return obs.deviation() <= obs.tolerance


def with_overhead(budget: RankBudget, extra_unmanaged_bytes: int) -> RankBudget:
    """把第三方/非托管分配计入同步预算（唤醒 OOM 排查项，LLD 7 节）。"""
    if extra_unmanaged_bytes <= 0:
        return budget
    return replace(
        budget,
        sync=budget.sync + extra_unmanaged_bytes,
        sync_unmanaged=budget.sync_unmanaged + extra_unmanaged_bytes,
    )
