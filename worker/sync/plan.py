"""分片计划编译器（规格 v1.2 第 6 节第 1-3 条）。

- 为每个目标分片枚举相交源片，选择唯一 DP 副本，
  按目标 rank、参数名及偏移固定顺序。
- 普通张量直接交集；QKV、MoE、共享权重、量化通过明确的适配器规则
  （M1 参考实现仅支持 CONTIGUOUS，未知布局提前拒绝）。
- 验证完整覆盖、禁止重复写和越界。
- BucketPlan 记录桶序、源/目标 rank、字节范围、转换、传输模式、
  预期字节与 planHash。512 MiB 为示例上限，以阶段显存预算约束切桶。
"""

from __future__ import annotations

import hashlib
from typing import Iterable

import torch
from v1 import shard_pb2


class PlanError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


#: 支持的布局（M1 参考实现）。其余布局必须由引擎注册转换规则，
#: 未注册时提前拒绝（UNSUPPORTED_CAPABILITY）。
SUPPORTED_LAYOUTS = {shard_pb2.CONTIGUOUS}

DEFAULT_BUCKET_MAX_BYTES = 512 * 1024 * 1024  # 512 MiB 示例上限


def _numel(shape: Iterable[int]) -> int:
    n = 1
    for d in shape:
        n *= int(d)
    return n


def _dtype_name(dtype: torch.dtype) -> str:
    return str(dtype).removeprefix("torch.")


def _canonical(manifest: shard_pb2.ShardManifest) -> bytes:
    """稳定序列化：按参数名排序 entries 后序列化（摘要用）。"""
    saved = list(manifest.entries)
    order = sorted(range(len(saved)), key=lambda i: saved[i].canonical_name)
    del manifest.entries[:]
    for i in order:
        manifest.entries.add().CopyFrom(saved[i])
    data = manifest.SerializeToString(deterministic=True)
    del manifest.entries[:]
    for e in saved:
        manifest.entries.add().CopyFrom(e)
    return data


def manifest_hash(manifest: shard_pb2.ShardManifest) -> str:
    """manifest 内容摘要（不含 hash 字段本身）。"""
    saved = manifest.manifest_hash
    manifest.manifest_hash = ""
    try:
        return hashlib.sha256(_canonical(manifest)).hexdigest()
    finally:
        manifest.manifest_hash = saved


def plan_hash(plan: shard_pb2.ShardPlan) -> str:
    saved = plan.plan_hash
    plan.plan_hash = ""
    try:
        data = plan.SerializeToString(deterministic=True)
    finally:
        plan.plan_hash = saved
    return hashlib.sha256(data).hexdigest()


def manifest_from_state_dict(
    *,
    job_uid: str,
    epoch: int,
    state_dict: dict[str, torch.Tensor],
    engine_id: str,
    rank: int = 0,
    device_uuid: str = "cpu",
    model_digest: str = "",
) -> shard_pb2.ShardManifest:
    """从 state dict 生成分片上报（每张量一个连续分片）。"""
    manifest = shard_pb2.ShardManifest(
        job_uid=job_uid,
        epoch=epoch,
        engine_id=engine_id,
        topology_digest=f"world=1;rank0={device_uuid}",
    )
    manifest.model_digest = model_digest or _state_digest(state_dict)
    for name in sorted(state_dict):
        tensor = state_dict[name]
        shape = [int(d) for d in tensor.shape]
        entry = manifest.entries.add()
        entry.canonical_name = name
        entry.shape.extend(shape)
        entry.dtype = _dtype_name(tensor.dtype)
        entry.layout = shard_pb2.CONTIGUOUS
        # 单 rank 全量覆盖：每维 [0, dim)
        entry.shard_start.extend([0] * len(shape))
        entry.shard_end.extend(shape)
        entry.rank = rank
        entry.device_uuid = device_uuid
        entry.replica_group = f"{name}:g0"
        entry.physical_name = name
        entry.byte_size = int(tensor.numel() * tensor.element_size())
    manifest.manifest_hash = manifest_hash(manifest)
    return manifest


def _state_digest(state_dict: dict[str, torch.Tensor]) -> str:
    h = hashlib.sha256()
    for name in sorted(state_dict):
        t = state_dict[name]
        h.update(name.encode())
        h.update(str(tuple(t.shape)).encode())
        h.update(_dtype_name(t.dtype).encode())
    return h.hexdigest()


def _pick_sender(candidates: list[shard_pb2.ShardEntry]) -> int:
    """同一逻辑范围的 DP 副本中选择唯一发送 rank：
    按 (rank, device_uuid) 字典序取最小者，保证确定性。"""
    return min(candidates, key=lambda e: (e.rank, e.device_uuid)).rank


def compile_plan(
    source: shard_pb2.ShardManifest,
    target: shard_pb2.ShardManifest,
    *,
    max_bucket_bytes: int = DEFAULT_BUCKET_MAX_BYTES,
    transfer_mode: shard_pb2.TransferMode = shard_pb2.CPU_HANDOFF,
) -> shard_pb2.ShardPlan:
    """编译同步计划。

    M1 参考实现的布局规则：
      - 两端参数集合必须完全一致（逐张量同名同形同 dtype）；
      - 每对 (源片, 目标片) 逻辑范围相同 → 直接交集拷贝；
      - 唯一 DP 副本选择：同一 replica_group 内按 (rank, device_uuid)
        字典序取最小者作为发送 rank。
    """
    src_by_name = {e.canonical_name: e for e in source.entries}
    dst_by_name = {e.canonical_name: e for e in target.entries}
    missing = sorted(set(dst_by_name) - set(src_by_name))
    extra = sorted(set(src_by_name) - set(dst_by_name))
    if missing or extra:
        raise PlanError(
            "UNSUPPORTED_CAPABILITY",
            f"layout mismatch: missing={missing} extra={extra}",
        )

    buckets: list[shard_pb2.Bucket] = []
    # 固定顺序：目标 rank、参数名、偏移
    ordered = sorted(dst_by_name.values(), key=lambda e: (e.rank, e.canonical_name, 0))

    for dst in ordered:
        if dst.layout not in SUPPORTED_LAYOUTS:
            raise PlanError(
                "UNSUPPORTED_CAPABILITY",
                f"unknown layout for {dst.canonical_name}: {dst.layout}",
            )
        src = src_by_name[dst.canonical_name]
        if list(src.shape) != list(dst.shape):
            raise PlanError(
                "INVALID_SPEC",
                f"shape mismatch for {dst.canonical_name}: "
                f"{list(src.shape)} vs {list(dst.shape)}",
            )
        if src.dtype != dst.dtype:
            # dtype 转换必须由显式转换规则声明；M1 参考实现不支持隐式转换。
            raise PlanError(
                "UNSUPPORTED_CAPABILITY",
                f"dtype mismatch for {dst.canonical_name} without transform rule: "
                f"{src.dtype} vs {dst.dtype}",
            )
        sender = _pick_sender([src])
        total = _numel(dst.shape)
        entry_bytes = int(dst.byte_size)
        bytes_per_elem = max(1, entry_bytes // total)

        # 按字节上限切桶：每个桶对应目标张量的一个连续元素区间；
        # 超过上限的张量拆成多个桶（同目标不同 target_offset）。
        pos = 0
        while pos < total:
            max_elems = max(1, max_bucket_bytes // bytes_per_elem)
            count = min(max_elems, total - pos)
            chunk_bytes = count * bytes_per_elem
            bucket = shard_pb2.Bucket(
                target_canonical_name=dst.canonical_name,
                target_rank=dst.rank,
                target_offset=pos,
                element_count=count,
                transfer_mode=transfer_mode,
            )
            sl = bucket.sources.add()
            sl.canonical_name = dst.canonical_name
            sl.source_rank = src.rank
            sl.sender_rank = sender
            sl.offset = pos  # M1 同布局：源区间与目标区间一致
            sl.element_count = count
            sl.replica_group = src.replica_group
            bucket.expected_bytes = chunk_bytes
            buckets.append(bucket)
            pos += count

    if not buckets:
        raise PlanError("INVALID_SPEC", "empty plan: no target shards")

    plan = shard_pb2.ShardPlan(
        job_uid=source.job_uid,
        epoch=source.epoch,
        source_manifest_hash=source.manifest_hash,
        target_manifest_hash=target.manifest_hash,
        engine_id=source.engine_id,
        topology_digest=target.topology_digest,
    )
    for i, b in enumerate(buckets):
        b.bucket_id = f"b{i:04d}"
        plan.buckets.add().CopyFrom(b)
    # 校验：完整覆盖、无重复写、无越界
    _validate_coverage(plan, target)
    plan.plan_hash = plan_hash(plan)
    return plan


def _validate_coverage(
    plan: shard_pb2.ShardPlan, target: shard_pb2.ShardManifest
) -> None:
    """验证：每个目标分片被完整覆盖、无重复写、无越界（跨桶按目标张量聚合）。"""
    dst_by_name = {e.canonical_name: e for e in target.entries}
    spans_by_tensor: dict[str, list[tuple[int, int]]] = {}
    for bucket in plan.buckets:
        name = bucket.target_canonical_name
        dst = dst_by_name.get(name)
        if dst is None:
            raise PlanError("INVALID_SPEC", f"bucket targets unknown shard {name}")
        total = _numel(dst.shape)
        if bucket.target_offset < 0 or bucket.element_count <= 0:
            raise PlanError("INVALID_SPEC", f"bad bucket range for {name}")
        end = bucket.target_offset + bucket.element_count
        if end > total:
            raise PlanError(
                "INVALID_SPEC",
                f"bucket out of bounds for {name}: {end} > {total}",
            )
        if bucket.expected_bytes <= 0:
            raise PlanError("INVALID_SPEC", f"zero expected bytes for {name}")
        for sl in bucket.sources:
            # M1 同布局直接映射：源片与桶区间一致；
            # 重分片规则（M2+）由引擎注册的转换规则扩展此校验。
            if sl.canonical_name != name:
                raise PlanError(
                    "UNSUPPORTED_CAPABILITY",
                    f"cross-tensor slice {sl.canonical_name} in bucket for {name}",
                )
            if (
                sl.offset != bucket.target_offset
                or sl.element_count != bucket.element_count
            ):
                raise PlanError(
                    "INVALID_SPEC",
                    f"slice mismatch for {name}: slice [{sl.offset},{sl.offset + sl.element_count}) "
                    f"vs bucket [{bucket.target_offset},{end})",
                )
            if sl.offset + sl.element_count > total:
                raise PlanError("INVALID_SPEC", f"slice out of bounds for {name}")
        spans = spans_by_tensor.setdefault(name, [])
        for lo, hi in spans:
            if bucket.target_offset < hi and end > lo:
                raise PlanError(
                    "INVALID_SPEC",
                    f"duplicate write for {name} [{bucket.target_offset},{end})",
                )
        spans.append((bucket.target_offset, end))
    # 完整覆盖检查。
    for name, dst in dst_by_name.items():
        total = _numel(dst.shape)
        spans = sorted(spans_by_tensor.get(name, []))
        cursor = 0
        for lo, hi in spans:
            if lo > cursor:
                break
            cursor = max(cursor, hi)
        if cursor != total:
            raise PlanError(
                "INVALID_SPEC",
                f"incomplete coverage for {name}: {cursor}/{total}",
            )
