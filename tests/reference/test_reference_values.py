"""参考数值与布局校验（LLD 第 8 节"数值与布局"验收的 CPU 层）。

- 用独立参考权重校验训练源/推理目标同步后的逐张量一致。
- 固定输入 logits 对比：提交后推理模型与独立重建的参考模型
  在固定输入上的 logits 逐元素一致（M1 同布局的数值验收形式）。
- 错误权重拒绝发布（版本门禁证明未过 → 不可采样）。
"""

import torch

from worker.checkpoint.snapshot import CheckpointStore
from worker.coordinator import Coordinator
from worker.phase import JobConfig
from worker.rollout.reference import Policy


def _fixed_input_logits(policy: Policy, device: torch.device) -> torch.Tensor:
    """固定输入 logits：token 0 序列长度 4，eval 模式。"""
    policy.to(device).eval()
    x = torch.zeros(2, 4, dtype=torch.long, device=device)
    with torch.no_grad():
        return policy(x).cpu()


def test_synced_target_matches_independent_reference(tmp_path):
    """首轮训练源/推理目标权重一致：独立重建参考模型逐张量对比。"""
    torch.manual_seed(42)
    initial = Policy(8, 32).state_dict()
    torch.set_num_threads(1)
    coord = Coordinator(
        job_uid="ref-1",
        epoch=1,
        config=JobConfig(seed=42),
        device=torch.device("cpu"),
        store=CheckpointStore(tmp_path / "ckpt"),
        initial_weights={k: v.clone() for k, v in initial.items()},
    )
    coord.run(3)
    # 独立重建参考模型（不走同步路径），加载同一已提交权重。
    committed = coord.rollout.manifest_weights()
    reference = Policy(8, 32)
    reference.load_state_dict({k: v.clone() for k, v in committed.items()})
    # 逐张量一致。
    for name in committed:
        assert torch.equal(committed[name], reference.state_dict()[name]), name
    # 固定输入 logits 逐元素一致。
    a = _fixed_input_logits(coord.rollout._model, torch.device("cpu"))  # noqa: SLF001
    b = _fixed_input_logits(reference, torch.device("cpu"))
    assert torch.equal(a, b)


def test_logits_change_across_versions(tmp_path):
    """版本推进后固定输入 logits 改变（权重确实更新且已生效）。"""
    torch.manual_seed(42)
    torch.set_num_threads(1)
    coord = Coordinator(
        job_uid="ref-2",
        epoch=1,
        config=JobConfig(seed=42),
        device=torch.device("cpu"),
        store=CheckpointStore(tmp_path / "ckpt"),
    )
    v0 = _fixed_input_logits(coord.rollout._model, torch.device("cpu"))  # noqa: SLF001
    coord.run(1)
    v1 = _fixed_input_logits(coord.rollout._model, torch.device("cpu"))  # noqa: SLF001
    assert not torch.equal(v0, v1)


def test_bad_weights_cannot_publish(tmp_path):
    """错误权重拒绝发布：探针证明未过 → 版本不可采样。"""
    from worker.versions import VersionProof, VersionRegistry

    r = VersionRegistry("ref-3", initial_version=0)
    r.register_candidate(1)
    # 同步完成但探针失败（非有限 logits）。
    r.record_proof(1, VersionProof("sync_complete", True))
    r.record_proof(1, VersionProof("kv_initialized", True))
    r.record_proof(1, VersionProof("warmup_done", True))
    r.record_proof(1, VersionProof("probe", False, "non-finite logits"))
    try:
        r.commit(1)
        raise AssertionError("bad weights must not publish")
    except Exception as e:
        assert "not ready" in str(e)
    # 未发布：版本 1 不可采样，版本 0 仍有效。
    assert not r.can_sample(1, epoch=1, current_epoch=1)
    assert r.can_sample(0, epoch=1, current_epoch=1)
