"""gRPC 控制链路端到端测试（M1）：控制器与协调器经 localhost 套接字分工。

- 控制器（测试侧）独立构造 PhaseCommand，经 gRPC 通道投递
  （JobCoordinator.DispatchPhase / BroadcastPhase / GetOperationStatus /
  ReportHeartbeat）。
- 协调器（gRPC 服务端）包装 Coordinator 驱动 PhaseGate。
- 协调器侧经 ControllerIngest 向控制器上报回执与版本提交
  （InMemoryControllerIngest 为控制器侧内存参考实现）。

说明：REWARD 命令的 batch_ref.digest 取自协调器侧采样产出
（M2 中由 worker 上报、控制器回显）；本测试与协调器同进程，
可直接读取，传输与命令/回执契约仍全部经 gRPC。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import grpc
import pytest
from google.protobuf.message import Message
from v1 import phase_pb2, service_pb2, service_pb2_grpc

from worker.coordinator import Coordinator
from worker.grpc_service import (
    InMemoryControllerIngest,
    serve_controller_ingest,
    serve_job_coordinator,
)


class GrcpEnv:
    """一个协调器 + 两侧 gRPC 服务 + 客户端桩。"""

    def __init__(self):
        import torch

        self.co = Coordinator(job_uid="grpc-job", device=torch.device("cpu"))
        self.ingest = InMemoryControllerIngest()
        self._servers = []
        self._channels = []

        srv, port = serve_job_coordinator(self.co)
        self._servers.append(srv)
        ch = grpc.insecure_channel(f"127.0.0.1:{port}")
        self._channels.append(ch)
        self.job = service_pb2_grpc.JobCoordinatorStub(ch)

        srv2, port2 = serve_controller_ingest(self.ingest)
        self._servers.append(srv2)
        ch2 = grpc.insecure_channel(f"127.0.0.1:{port2}")
        self._channels.append(ch2)
        self.ingest_stub = service_pb2_grpc.ControllerIngestStub(ch2)

    def close(self):
        for ch in self._channels:
            ch.close()
        for srv in self._servers:
            srv.stop(grace=None)


# -- 控制器侧命令构造（独立于 worker 内部，契约即接口） ----------------------


def deadline_iso(seconds: float = 300) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def build_cmd(
    co, phase: int, step: int, op_id: str, **fields
) -> phase_pb2.PhaseCommand:
    cmd = phase_pb2.PhaseCommand(
        protocol_version=phase_pb2.PROTOCOL_V1,
        job_uid=co.job_uid,
        epoch=co.epoch,
        step=step,
        phase=phase,
        op_id=op_id,
        deadline=deadline_iso(),
    )
    cmd.expected_ranks.extend([0])
    for k, v in fields.items():
        if isinstance(v, Message):
            getattr(cmd, k).CopyFrom(v)
        else:
            setattr(cmd, k, v)
    return cmd


def rollout_params(co) -> phase_pb2.PhaseParams:
    return phase_pb2.PhaseParams(
        seed=co.config.seed,
        group_size=co.config.group_size,
        max_response_tokens=co.config.max_response_tokens,
        update_epochs=co.config.train_update_epochs,
        clip_coef=co.config.train_clip_coef,
        normalize_eps=1e-6,
        kl_coef=co.config.kl_coef,
    )


def run_round(env: GrcpEnv, step: int, committed: int) -> int:
    """控制器驱动一整轮 RL（全经 gRPC）。返回提交后版本。"""
    co = env.co
    # ROLLOUT
    ack = env.job.DispatchPhase(
        build_cmd(
            co,
            phase_pb2.ROLLOUT,
            step,
            f"op-{step}-ROLLOUT",
            input_version=committed,
            params=rollout_params(co),
        )
    )
    assert ack.outcome == phase_pb2.OK, f"ROLLOUT: {ack.error_message}"
    # REWARD（digest 取自采样产出；M2 中由 worker 上报）
    rr = co.gate._rollout_result
    ack = env.job.DispatchPhase(
        build_cmd(
            co,
            phase_pb2.REWARD,
            step,
            f"op-{step}-REWARD",
            batch_ref=phase_pb2.BatchRef(
                batch_id=rr.batch_id,
                object_uri=f"local://{rr.batch_id}",
                digest=rr.digest,
                byte_size=int(rr.tokens.numel() * rr.tokens.element_size()),
            ),
        )
    )
    assert ack.outcome == phase_pb2.OK, f"REWARD: {ack.error_message}"
    # DRAIN_SLEEP
    ack = env.job.DispatchPhase(
        build_cmd(co, phase_pb2.DRAIN_SLEEP, step, f"op-{step}-DRAIN_SLEEP")
    )
    assert ack.outcome == phase_pb2.OK, f"DRAIN_SLEEP: {ack.error_message}"
    # TRAIN
    ack = env.job.DispatchPhase(
        build_cmd(
            co, phase_pb2.TRAIN, step, f"op-{step}-TRAIN", input_version=committed
        )
    )
    assert ack.outcome == phase_pb2.OK, f"TRAIN: {ack.error_message}"
    # SYNC
    ack = env.job.DispatchPhase(build_cmd(co, phase_pb2.SYNC, step, f"op-{step}-SYNC"))
    assert ack.outcome == phase_pb2.OK, f"SYNC: {ack.error_message}"
    env.ingest_stub.IngestAck(ack)
    # WARMUP_COMMIT：worker 侧门禁完成 4 证明与本地 CAS（单一提交点）。
    ack = env.job.DispatchPhase(
        build_cmd(
            co,
            phase_pb2.WARMUP_COMMIT,
            step,
            f"op-{step}-WARMUP_COMMIT",
            candidate_version=committed + 1,
        )
    )
    assert ack.outcome == phase_pb2.OK, f"WARMUP_COMMIT: {ack.error_message}"
    # 协调器向控制器上报提交（CRD 指针 CAS）。
    req = service_pb2.CommitRequest(
        job_uid=co.job_uid,
        epoch=co.epoch,
        candidate_version=committed + 1,
        plan_hash="",
    )
    req.proofs.extend(["sync_complete", "kv_initialized", "warmup_done", "probe"])
    commit = env.ingest_stub.CommitWeightVersion(req)
    assert commit.accepted and commit.committed_version == committed + 1
    return committed + 1


@pytest.fixture()
def env():
    e = GrcpEnv()
    yield e
    e.close()


def test_grpc_closed_loop_versions_increment(env):
    committed = 0
    for step in range(1, 4):
        committed = run_round(env, step, committed)
    assert committed == 3
    assert env.co.registry.committed_version == 3
    assert env.ingest.committed_version == 3
    # 每轮同步计数随 SYNC ack 上报（M1 参考模型 7 桶）。
    sync_ack = env.job.GetOperationStatus(
        service_pb2.OperationRef(
            job_uid=env.co.job_uid,
            epoch=env.co.epoch,
            step=3,
            phase=phase_pb2.SYNC,
            op_id="op-3-SYNC",
        )
    )
    assert sync_ack.state == "COMPLETED"
    assert sync_ack.acks[0].counters["completed_buckets"] == 7
    assert env.co.gate.last_weights_changed


def test_duplicate_command_returns_recorded_result(env):
    committed = run_round(env, 1, 0)
    assert committed == 1
    # 重发第 1 轮的 ROLLOUT 命令（同 opId/step，连接重建场景）：
    # 返回已记录结果，不重复执行、不推进门禁。
    dup = env.job.DispatchPhase(
        build_cmd(
            env.co,
            phase_pb2.ROLLOUT,
            1,
            "op-1-ROLLOUT",
            input_version=0,
            params=rollout_params(env.co),
        )
    )
    assert dup.outcome == phase_pb2.OK
    assert dup.op_id == "op-1-ROLLOUT"
    # 门禁仍在步 2 的 ROLLOUT 入口：新 opId 的 ROLLOUT step 2 合法。
    nxt = env.job.DispatchPhase(
        build_cmd(
            env.co,
            phase_pb2.ROLLOUT,
            2,
            "op-2-ROLLOUT",
            input_version=1,
            params=rollout_params(env.co),
        )
    )
    assert nxt.outcome == phase_pb2.OK
    assert env.co.gate.step == 2
    # 跳过 REWARD 直接 TRAIN step 2：阶段序拒绝。
    out_of_order = env.job.DispatchPhase(
        build_cmd(env.co, phase_pb2.TRAIN, 2, "op-2-TRAIN", input_version=1)
    )
    assert out_of_order.outcome == phase_pb2.WRONG_VERSION


def test_stale_epoch_rejected(env):
    cmd = build_cmd(
        env.co,
        phase_pb2.ROLLOUT,
        1,
        "op-stale",
        input_version=0,
        params=rollout_params(env.co),
    )
    cmd.epoch = env.co.epoch + 5
    ack = env.job.DispatchPhase(cmd)
    assert ack.outcome == phase_pb2.STALE_EPOCH
    # 状态查询对已拒绝操作返回 FAILED。
    st = env.job.GetOperationStatus(
        service_pb2.OperationRef(
            job_uid=env.co.job_uid,
            epoch=cmd.epoch,
            step=1,
            phase=phase_pb2.ROLLOUT,
            op_id="op-stale",
        )
    )
    assert st.state == "FAILED"
    assert st.outcome == phase_pb2.STALE_EPOCH


def test_corrupt_batch_digest_rejected_and_retry_with_new_op(env):
    co = env.co
    ack = env.job.DispatchPhase(
        build_cmd(
            co,
            phase_pb2.ROLLOUT,
            1,
            "op-1-ROLLOUT",
            input_version=0,
            params=rollout_params(co),
        )
    )
    assert ack.outcome == phase_pb2.OK
    bad = env.job.DispatchPhase(
        build_cmd(
            co,
            phase_pb2.REWARD,
            1,
            "op-1-REWARD-bad",
            batch_ref=phase_pb2.BatchRef(batch_id="b000001", digest="0" * 64),
        )
    )
    assert bad.outcome == phase_pb2.BATCH_INCOMPLETE
    # 失败回执同样计入去重：同一 opId 返回已记录失败，不重新执行。
    again = env.job.DispatchPhase(
        build_cmd(
            co,
            phase_pb2.REWARD,
            1,
            "op-1-REWARD-bad",
            batch_ref=phase_pb2.BatchRef(batch_id="b000001", digest="0" * 64),
        )
    )
    assert again.outcome == phase_pb2.BATCH_INCOMPLETE
    # 控制器以新 opId + 正确 digest 重试成功。
    rr = co.gate._rollout_result
    retry = env.job.DispatchPhase(
        build_cmd(
            co,
            phase_pb2.REWARD,
            1,
            "op-1-REWARD-retry",
            batch_ref=phase_pb2.BatchRef(batch_id=rr.batch_id, digest=rr.digest),
        )
    )
    assert retry.outcome == phase_pb2.OK


def test_ingest_commit_cas(env):
    # 乱序/跳号提交被拒绝（单一提交点 CAS）。
    skip = env.ingest_stub.CommitWeightVersion(
        service_pb2.CommitRequest(
            job_uid=env.co.job_uid,
            epoch=env.co.epoch,
            candidate_version=2,
        )
    )
    assert not skip.accepted
    ok1 = env.ingest_stub.CommitWeightVersion(
        service_pb2.CommitRequest(
            job_uid=env.co.job_uid,
            epoch=env.co.epoch,
            candidate_version=1,
        )
    )
    assert ok1.accepted and ok1.committed_version == 1
    skip3 = env.ingest_stub.CommitWeightVersion(
        service_pb2.CommitRequest(
            job_uid=env.co.job_uid,
            epoch=env.co.epoch,
            candidate_version=3,
        )
    )
    assert not skip3.accepted
    # 重复回执只计一次。
    a1 = env.ingest_stub.IngestAck(phase_pb2.PhaseAck(op_id="x", rank=0))
    a2 = env.ingest_stub.IngestAck(phase_pb2.PhaseAck(op_id="x", rank=0))
    assert a1.counted and not a2.counted


def test_heartbeat_epoch_validation(env):
    bad = env.job.ReportHeartbeat(
        phase_pb2.Heartbeat(
            job_uid=env.co.job_uid,
            epoch=env.co.epoch + 1,
            rank=0,
            device_owner="rollout",
        )
    )
    assert not bad.accepted
    good = env.job.ReportHeartbeat(
        phase_pb2.Heartbeat(
            job_uid=env.co.job_uid,
            epoch=env.co.epoch,
            rank=0,
            device_owner="rollout",
        )
    )
    assert good.accepted


def test_broadcast_single_rank_semantics(env):
    ok = env.job.BroadcastPhase(
        build_cmd(
            env.co,
            phase_pb2.ROLLOUT,
            1,
            "op-bc-0",
            input_version=0,
            params=rollout_params(env.co),
        )
    )
    assert ok.complete and len(ok.acks) == 1
    assert ok.acks[0].outcome == phase_pb2.OK
    # REWARD（digest 留空 => 跳过 digest 校验，仅验证扇出路径）。
    partial = env.job.BroadcastPhase(
        build_cmd(
            env.co,
            phase_pb2.REWARD,
            1,
            "op-bc-1",
            batch_ref=phase_pb2.BatchRef(batch_id="x"),
        )
    )
    assert partial.complete and partial.acks[0].outcome == phase_pb2.OK
    # 显式 expected_ranks=[0,1]：M1 单进程只服务 rank 0，
    # 其余成员标记 missing，结果不 complete。
    cmd = build_cmd(env.co, phase_pb2.DRAIN_SLEEP, 1, "op-bc-2")
    cmd.expected_ranks.append(1)
    res = env.job.BroadcastPhase(cmd)
    assert not res.complete
    assert list(res.missing_ranks) == [1]
    assert len(res.acks) == 1
