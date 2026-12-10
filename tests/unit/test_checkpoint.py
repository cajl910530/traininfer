"""检查点快照/恢复/保留/清理单元测试。"""

import pytest
import torch

from worker.checkpoint.snapshot import (
    CheckpointError,
    CheckpointStore,
)


def _data(seed=0):
    torch.manual_seed(seed)
    return {
        "tensors": {"w1": torch.randn(4, 4), "w2": torch.randn(3)},
        "optimizer_state": b"",
        "lr_scheduler": {"lr": 0.25, "step": seed},
        "rng_state": torch.get_rng_state().numpy().tobytes(),
        "data_cursor": seed,
    }


def test_snapshot_and_restore_roundtrip(tmp_path):
    store = CheckpointStore(tmp_path)
    res = store.snapshot(
        job_uid="j",
        epoch=1,
        step=5,
        weight_version=5,
        data=_data(5),
        data_cursor=5,
        topology_digest="world=1;device=cpu",
        engine_id="ref",
    )
    assert not res.timed_out
    assert res.shard_count >= 2
    restored = store.restore("j", 5)
    assert restored["step"] == 5
    assert restored["weight_version"] == 5
    assert torch.equal(restored["tensors"]["w1"], _data(5)["tensors"]["w1"])
    assert restored["meta"]["data_cursor"] == 5
    assert isinstance(restored["meta"]["rng_state"], bytes)


def test_restore_only_committed(tmp_path):
    store = CheckpointStore(tmp_path)
    store.snapshot(
        job_uid="j",
        epoch=1,
        step=1,
        weight_version=1,
        data=_data(1),
        data_cursor=1,
        topology_digest="t",
        engine_id="ref",
    )
    # 未提交步不可恢复：直接造一个无 committed 标记的目录。
    partial = tmp_path / "j" / "step-2" / "shards"
    partial.mkdir(parents=True)
    with pytest.raises(CheckpointError):
        store.restore("j", 2)
    assert store.latest_committed("j") == 1


def test_idempotent_commit(tmp_path):
    """条件写 committed：重复快照同步步幂等，latest 不前进。"""
    store = CheckpointStore(tmp_path)
    store.snapshot(
        job_uid="j",
        epoch=1,
        step=3,
        weight_version=3,
        data=_data(3),
        data_cursor=3,
        topology_digest="t",
        engine_id="ref",
    )
    latest = tmp_path / "j" / "latest.json"
    assert latest.exists()
    store.snapshot(
        job_uid="j",
        epoch=1,
        step=3,
        weight_version=3,
        data=_data(3),
        data_cursor=3,
        topology_digest="t",
        engine_id="ref",
    )
    import json

    assert json.loads(latest.read_text())["step"] == 3


def test_retention_keeps_recent_and_active(tmp_path):
    store = CheckpointStore(tmp_path)
    for s in (1, 2, 3, 4, 5):
        store.snapshot(
            job_uid="j",
            epoch=1,
            step=s,
            weight_version=s,
            data=_data(s),
            data_cursor=s,
            topology_digest="t",
            engine_id="ref",
        )
    deleted = store.retain("j", retention=2, active_steps={4})
    remaining = store.list_committed("j")
    assert 5 in remaining and 4 in remaining
    assert 3 not in remaining
    assert set(deleted) == {1, 2, 3}


def test_recover_partial_skips_committed(tmp_path):
    store = CheckpointStore(tmp_path)
    store.snapshot(
        job_uid="j",
        epoch=1,
        step=1,
        weight_version=1,
        data=_data(1),
        data_cursor=1,
        topology_digest="t",
        engine_id="ref",
    )
    partial = tmp_path / "j" / "step-2"
    partial.mkdir(parents=True)
    (partial / "shards").mkdir()
    (partial / "shards" / "shard-0000-x.pt").write_bytes(b"partial")
    removed = store.recover_partial("j")
    assert removed == 1
    assert not (partial).exists()
    # 已提交步不受影响。
    assert store.list_committed("j") == [1]


def test_corrupt_shard_detected(tmp_path):
    store = CheckpointStore(tmp_path)
    store.snapshot(
        job_uid="j",
        epoch=1,
        step=1,
        weight_version=1,
        data=_data(1),
        data_cursor=1,
        topology_digest="t",
        engine_id="ref",
    )
    # 篡改一个分片字节。
    shard_file = tmp_path / "j" / "step-1" / "shards" / "shard-0000-w1.pt"
    raw = bytearray(shard_file.read_bytes())
    raw[-1] ^= 0xFF
    shard_file.write_bytes(bytes(raw))
    with pytest.raises(CheckpointError) as e:
        store.restore("j", 1)
    assert e.value.code == "CHECKPOINT_INCOMPLETE"
    assert "corrupt" in str(e.value)
