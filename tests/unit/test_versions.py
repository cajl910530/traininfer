"""版本门禁（单一提交点）单元测试。"""

import pytest

from worker.versions import VersionGateError, VersionProof, VersionRegistry


def test_initial_committed_and_sampling_gate():
    r = VersionRegistry("job", initial_version=0)
    assert r.committed_version == 0
    assert r.can_sample(0, epoch=1, current_epoch=1)
    # 非当前 epoch 拒绝采样。
    assert not r.can_sample(0, epoch=2, current_epoch=1)
    # 未登记版本拒绝。
    assert not r.can_sample(1, epoch=1, current_epoch=1)


def test_register_candidate_must_be_committed_plus_one():
    r = VersionRegistry("job", initial_version=3)
    with pytest.raises(VersionGateError) as e:
        r.register_candidate(5)
    assert e.value.code == "WRONG_VERSION"
    r.register_candidate(4)
    assert r.committed_version == 3  # 登记不改变 committed


def test_commit_requires_all_proofs():
    r = VersionRegistry("job", initial_version=0)
    r.register_candidate(1)
    r.record_proof(1, VersionProof("sync_complete", True))
    with pytest.raises(VersionGateError) as e:
        r.commit(1)  # 缺 KV/预热/探针证明
    assert "not ready" in str(e.value)
    _prove_all(r, 1)
    assert r.commit(1) == 1
    assert r.committed_version == 1
    assert r.can_sample(1, epoch=1, current_epoch=1)
    # 旧版本不再可采样（只接受当前提交版本）。
    assert not r.can_sample(0, epoch=1, current_epoch=1)


def _prove_all(r, version, **overrides):
    from worker.versions import DEFAULT_REQUIRED_PROOFS

    for name in DEFAULT_REQUIRED_PROOFS:
        r.record_proof(version, VersionProof(name, overrides.get(name, (True, ""))[0]))


def test_commit_is_idempotent_on_retry():
    """发布回执丢失时按提交结果重试开门。"""
    r = VersionRegistry("job", initial_version=0)
    r.register_candidate(1)
    _prove_all(r, 1)
    r.commit(1)
    # 重复提交同版本：幂等返回现状。
    assert r.commit(1) == 1


def test_cas_rejects_skipping():
    r = VersionRegistry("job", initial_version=0)
    r.register_candidate(1)
    _prove_all(r, 1)
    r.commit(1)
    r.register_candidate(2)
    _prove_all(r, 2)
    r.commit(2)
    # 试图提交旧版本（非当前）：拒绝。
    with pytest.raises(VersionGateError):
        r.commit(1)


def test_failing_proof_blocks_commit():
    r = VersionRegistry("job", initial_version=0)
    r.register_candidate(1)
    _prove_all(r, 1, probe=(False, "non-finite logits"))
    with pytest.raises(VersionGateError):
        r.commit(1)
    # 错误权重拒绝发布后，同名证明可更新重测。
    r.record_proof(1, VersionProof("probe", True))
    assert r.commit(1) == 1


def test_custom_required_proofs():
    """最小配置（如离线作业）可声明更小的必需证明集合。"""
    r = VersionRegistry("job", initial_version=0, required_proofs=("sync_complete",))
    r.register_candidate(1)
    r.record_proof(1, VersionProof("sync_complete", True))
    assert r.commit(1) == 1
