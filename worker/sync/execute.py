"""同步计划执行（规格 v1.2 第 6 节第 4-5 条）。

首发简单路径使用 CPU 交接：源张量按计划桶（目标张量的连续元素区间）
搬到主机，按确定顺序写入目标，逐张量校验，记录实际耗时与峰值在途
字节。VMM 句柄交接与 NCCL 跨卡传输为 M2/M4 能力。
"""

from __future__ import annotations

import time
from typing import Callable

import torch
from v1 import shard_pb2

from worker.types import SyncResult


def execute_plan(
    plan: shard_pb2.ShardPlan,
    source: dict[str, torch.Tensor],
    target_loader: Callable[[str, dict[str, torch.Tensor]], dict],
    *,
    rank: int = 0,
) -> SyncResult:
    """按确定顺序执行计划。

    每个目标张量按其所属桶（升序 target_offset）组装完整张量后，
    以 (bucket_id, {name: tensor}) 交付 target_loader，并逐张量
    torch.equal 校验。峰值在途字节 = 单次交付的最大字节数。
    """
    start = time.perf_counter()
    peak_inflight = 0
    completed_bytes = 0
    completed_buckets = 0

    # 按目标张名聚合桶（保持计划内顺序），逐张量组装。
    tensors: dict[str, torch.Tensor] = {}
    for bucket in plan.buckets:
        name = bucket.target_canonical_name
        if name not in tensors:
            src_full = source[name]
            tensors[name] = torch.empty_like(src_full)
        flat_dst = tensors[name].reshape(-1)
        for sl in bucket.sources:
            if sl.canonical_name != name:
                raise RuntimeError(f"cross-tensor slice {sl.canonical_name} for {name}")
            chunk = source[name].reshape(-1)[sl.offset : sl.offset + sl.element_count]
            flat_dst[
                bucket.target_offset : bucket.target_offset + bucket.element_count
            ] = chunk
        completed_buckets += 1

    # 逐张量交付与校验（计划顺序）。
    names_in_order: list[str] = []
    for bucket in plan.buckets:
        if bucket.target_canonical_name not in names_in_order:
            names_in_order.append(bucket.target_canonical_name)
    for name in names_in_order:
        full = tensors[name]
        if not torch.isfinite(full).all():
            raise RuntimeError(f"non-finite assembled tensor: {name}")
        if not torch.equal(full, source[name]):
            raise RuntimeError(f"Weight verification failed: {name}")
        inflight = int(full.numel() * full.element_size())
        peak_inflight = max(peak_inflight, inflight)
        completed_bytes += inflight
        target_loader(f"t:{name}", {name: full})

    duration_ms = (time.perf_counter() - start) * 1000.0
    return SyncResult(
        rank=rank,
        completed_buckets=completed_buckets,
        completed_bytes=completed_bytes,
        duration_ms=duration_ms,
        plan_hash=plan.plan_hash,
        peak_inflight_bytes=peak_inflight,
    )
