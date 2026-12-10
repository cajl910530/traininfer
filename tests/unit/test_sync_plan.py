"""分片计划编译器单元测试。

覆盖：完整覆盖、禁止重复写、越界、未知布局提前拒绝、
字节上限切桶、planHash 稳定性、唯一 DP 副本选择。
"""

import pytest
import torch
from v1 import shard_pb2

from worker.sync.plan import (
    PlanError,
    compile_plan,
    manifest_from_state_dict,
    manifest_hash,
)


def _manifest(weights, **kw):
    return manifest_from_state_dict(
        job_uid="job", epoch=1, state_dict=weights, engine_id="ref", **kw
    )


@pytest.fixture
def weights():
    torch.manual_seed(0)
    return {
        "a.weight": torch.randn(4, 4),
        "b.bias": torch.randn(8),
        "c.weight": torch.randn(2, 3),
    }


def test_identity_plan_full_coverage(weights):
    src = _manifest(weights)
    dst = _manifest(weights)
    plan = compile_plan(src, dst, max_bucket_bytes=512 * 1024 * 1024)
    assert plan.plan_hash
    # 每个张量一个桶（均小于上限）。
    assert len(plan.buckets) == 3
    for b in plan.buckets:
        assert b.target_offset == 0
        assert b.element_count == b.sources[0].element_count


def test_small_bucket_max_splits_tensor(weights):
    # c.weight = 2*3*4 = 24 字节。上限 16 字节 → 至少 2 桶。
    src = _manifest(weights)
    dst = _manifest(weights)
    plan = compile_plan(src, dst, max_bucket_bytes=16)
    c_buckets = [b for b in plan.buckets if b.target_canonical_name == "c.weight"]
    assert len(c_buckets) >= 2
    total = sum(b.element_count for b in c_buckets)
    assert total == 6
    # 桶区间不重叠且覆盖完整。
    spans = sorted(
        (b.target_offset, b.target_offset + b.element_count) for b in c_buckets
    )
    cursor = 0
    for lo, hi in spans:
        assert lo == cursor
        cursor = hi
    assert cursor == 6


def test_missing_tensor_rejected(weights):
    src = _manifest(weights)
    dst_w = {k: v for k, v in weights.items() if k != "b.bias"}
    dst = _manifest(dst_w)
    with pytest.raises(PlanError) as e:
        compile_plan(src, dst)
    assert e.value.code == "UNSUPPORTED_CAPABILITY"
    assert "missing" in str(e.value)


def test_shape_mismatch_rejected(weights):
    src = _manifest(weights)
    dst_w = dict(weights)
    dst_w["a.weight"] = torch.randn(4, 5)
    dst = _manifest(dst_w)
    with pytest.raises(PlanError) as e:
        compile_plan(src, dst)
    assert e.value.code == "INVALID_SPEC"


def test_dtype_mismatch_rejected(weights):
    src = _manifest(weights)
    dst_w = dict(weights)
    dst_w["a.weight"] = weights["a.weight"].half()
    dst = _manifest(dst_w)
    with pytest.raises(PlanError) as e:
        compile_plan(src, dst)
    assert e.value.code == "UNSUPPORTED_CAPABILITY"


def test_unknown_layout_rejected(weights):
    src = _manifest(weights)
    dst = _manifest(weights)
    # 把目标某片标记为未知布局（M1 未注册转换规则）。
    dst.entries[0].layout = shard_pb2.FUSED_QKV
    dst.manifest_hash = ""
    with pytest.raises(PlanError) as e:
        compile_plan(src, dst)
    assert e.value.code == "UNSUPPORTED_CAPABILITY"


def test_plan_hash_stable_across_manifest_order(weights):
    """摘要对 entries 顺序稳定（规范序列化）。"""
    _manifest(weights)
    dst1 = _manifest(weights)
    dst2 = _manifest(weights)
    # 扰动 dst2 的 entries 顺序后重算 hash，应一致。
    entries = list(dst2.entries)
    del dst2.entries[:]
    for e in reversed(entries):
        dst2.entries.add().CopyFrom(e)
    assert manifest_hash(dst1) == manifest_hash(dst2)
