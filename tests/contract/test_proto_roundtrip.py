"""跨语言契约测试（Python 侧）：proto 序列化往返与字段完整性。

Go 侧对应 tests/contract（operator 仓库 gen/v1 生成代码）；
两侧由 contracts/proto 同一来源生成，保证字段一致。
"""

from v1 import checkpoint_pb2, phase_pb2, service_pb2, shard_pb2


def test_phase_command_roundtrip():
    cmd = phase_pb2.PhaseCommand(
        protocol_version=phase_pb2.PROTOCOL_V1,
        job_uid="job-1",
        epoch=3,
        step=7,
        phase=phase_pb2.SYNC,
        op_id="op-7-sync",
        deadline="2026-11-23T12:00:00+00:00",
        input_version=5,
        candidate_version=6,
        plan_hash="ab" * 32,
    )
    cmd.expected_ranks.extend([0, 1, 2])
    cmd.batch_ref.batch_id = "b000007"
    cmd.batch_ref.digest = "cd" * 32
    cmd.batch_ref.byte_size = 12345
    cmd.params.group_size = 16
    cmd.params.max_response_tokens = 128

    data = cmd.SerializeToString(deterministic=True)
    back = phase_pb2.PhaseCommand.FromString(data)
    assert back == cmd
    assert back.phase == phase_pb2.SYNC
    assert list(back.expected_ranks) == [0, 1, 2]
    assert back.batch_ref.digest == "cd" * 32
    assert back.params.group_size == 16


def test_phase_ack_roundtrip_and_outcomes():
    for outcome in phase_pb2.Outcome.values():
        ack = phase_pb2.PhaseAck(
            protocol_version=phase_pb2.PROTOCOL_V1,
            job_uid="j",
            epoch=1,
            step=1,
            phase=phase_pb2.ROLLOUT,
            op_id="op",
            rank=0,
            outcome=outcome,
        )
        ack.counters["valid_tokens"] = 512
        back = phase_pb2.PhaseAck.FromString(ack.SerializeToString())
        assert back.outcome == outcome
        assert back.counters["valid_tokens"] == 512


def test_shard_plan_roundtrip():
    plan = shard_pb2.ShardPlan(
        job_uid="j",
        epoch=1,
        source_manifest_hash="11" * 32,
        target_manifest_hash="22" * 32,
        plan_hash="33" * 32,
        engine_id="reference-torch/2.11.0",
        topology_digest="world=1;rank0=cpu",
    )
    b = plan.buckets.add()
    b.bucket_id = "b0000"
    b.target_canonical_name = "a.weight"
    b.target_rank = 0
    b.target_offset = 0
    b.element_count = 128
    b.transfer_mode = shard_pb2.CPU_HANDOFF
    b.expected_bytes = 512
    sl = b.sources.add()
    sl.canonical_name = "a.weight"
    sl.source_rank = 0
    sl.sender_rank = 0
    sl.offset = 0
    sl.element_count = 128
    sl.replica_group = "a.weight:g0"

    back = shard_pb2.ShardPlan.FromString(plan.SerializeToString())
    assert back == plan
    assert back.buckets[0].sources[0].sender_rank == 0
    assert back.buckets[0].transfer_mode == shard_pb2.CPU_HANDOFF


def test_checkpoint_manifest_roundtrip():
    m = checkpoint_pb2.CheckpointManifest(
        job_uid="j",
        step=10,
        weight_version=10,
        created_at="2026-11-23T12:00:00+00:00",
        data_cursor="10",
        topology_digest="world=1",
        engine_id="ref",
        manifest_hash="44" * 32,
        committed=True,
    )
    s = m.shards.add()
    s.shard_id = "model-0000"
    s.rank = "0"
    s.file_name = "shards/shard-0000-w1.pt"
    s.byte_size = 1024
    s.sha256 = "55" * 32
    s.kind = checkpoint_pb2.CheckpointShard.MODEL_WEIGHTS

    back = checkpoint_pb2.CheckpointManifest.FromString(m.SerializeToString())
    assert back == m
    assert back.shards[0].kind == checkpoint_pb2.CheckpointShard.MODEL_WEIGHTS


def test_service_messages_roundtrip():
    ref = service_pb2.OperationRef(
        job_uid="j", epoch=1, step=1, phase=phase_pb2.TRAIN, op_id="op"
    )
    back = service_pb2.OperationRef.FromString(ref.SerializeToString())
    assert back == ref

    commit = service_pb2.CommitRequest(
        job_uid="j", epoch=1, candidate_version=2, plan_hash="66" * 32
    )
    commit.proofs.extend(["sync_complete", "probe"])
    back = service_pb2.CommitRequest.FromString(commit.SerializeToString())
    assert list(back.proofs) == ["sync_complete", "probe"]


def test_enum_names_stable():
    """枚举名是跨语言日志/事件用语，必须稳定。"""
    assert phase_pb2.Phase.Name(phase_pb2.DRAIN_SLEEP) == "DRAIN_SLEEP"
    assert (
        phase_pb2.Outcome.Name(phase_pb2.CHECKPOINT_INCOMPLETE)
        == "CHECKPOINT_INCOMPLETE"
    )
    assert shard_pb2.TransferMode.Name(shard_pb2.VMM_HANDLE) == "VMM_HANDLE"
    assert shard_pb2.TensorLayout.Name(shard_pb2.MOE_EXPERTS) == "MOE_EXPERTS"
