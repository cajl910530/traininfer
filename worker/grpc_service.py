"""gRPC 服务层：控制器与 Python 作业协调器之间的控制链路。

规格 v1.2 第 2 节："控制指令通过 gRPC 投递给 Python 作业协调器"。

- ``JobCoordinatorServicer``：协调器侧实现（控制器 -> 协调器）。
  DispatchPhase/BroadcastPhase 驱动 PhaseGate；GetOperationStatus 返回
  已记录结果（重复命令语义与门禁去重表一致）；ReportHeartbeat 校验
  job/epoch。
- ``InMemoryControllerIngest``：控制器侧 ingest 的内存参考实现
  （协调器 -> 控制器）。M2 由 Go 控制器实现同等语义（回执去重、
  版本提交 CAS、检查点指针推进）。

M1 单机：门禁即 rank 0；BroadcastPhase 对非 0 成员标记 missing
（M2 经 Ray 扇出后收齐全部 expected_ranks 才 complete）。
"""

from __future__ import annotations

import threading
from concurrent import futures

import grpc
from v1 import phase_pb2, service_pb2, service_pb2_grpc


class JobCoordinatorServicer(service_pb2_grpc.JobCoordinatorServicer):
    """协调器侧：接收控制器投递的阶段命令。

    阶段命令串行化（门禁单提交点与去重表非线程安全）；gRPC 线程池
    仅并发承载心跳/状态查询类调用。
    """

    def __init__(self, coordinator):
        self._co = coordinator
        self._lock = threading.Lock()
        self._ops: dict[str, phase_pb2.PhaseAck] = {}
        self._last_heartbeat = None

    # -- JobCoordinator ----------------------------------------------------

    def DispatchPhase(self, request, context):
        with self._lock:
            ack = self._co.gate.dispatch(request)
            self._ops[request.op_id] = ack
        return ack

    def BroadcastPhase(self, request, context):
        with self._lock:
            result = service_pb2.BroadcastPhaseResult()
            ranks = list(request.expected_ranks)
            if 0 in ranks:
                # M1 单 rank：本进程即 rank 0。
                ack = self._co.gate.dispatch(request)
                self._ops[request.op_id] = ack
                result.acks.add().CopyFrom(ack)
            for r in ranks:
                if r != 0:
                    result.missing_ranks.append(r)
            result.complete = 0 in ranks and not result.missing_ranks
            return result

    def GetOperationStatus(self, request, context):
        with self._lock:
            status = service_pb2.OperationStatus()
            status.ref.CopyFrom(request)
            ack = self._ops.get(request.op_id)
            if ack is None:
                # 未知/在途操作：M1 同步派发下无独立运行态，
                # 以 RUNNING 标记（state 字段为权威）。
                status.state = "RUNNING"
                return status
            status.state = "COMPLETED" if ack.outcome == phase_pb2.OK else "FAILED"
            status.outcome = ack.outcome
            status.acks.add().CopyFrom(ack)
            status.completed_ranks = 1
            return status

    def ReportHeartbeat(self, request, context):
        with self._lock:
            self._last_heartbeat = request
            if request.job_uid != self._co.job_uid:
                return service_pb2.HeartbeatAck(
                    accepted=False, directive="job_uid mismatch"
                )
            if request.epoch != self._co.epoch:
                return service_pb2.HeartbeatAck(
                    accepted=False, directive=f"stale epoch {request.epoch}"
                )
        return service_pb2.HeartbeatAck(accepted=True)

    # -- 观测（测试/诊断） ---------------------------------------------------

    @property
    def last_heartbeat(self):
        return self._last_heartbeat

    def operation_status(self, op_id: str):
        with self._lock:
            return self._ops.get(op_id)


class InMemoryControllerIngest(service_pb2_grpc.ControllerIngestServicer):
    """控制器侧 ingest 的内存参考实现（M1 测试用；M2 为 Go 控制器）。

    语义与 Go 侧 ``statemachine.JobState.AcceptAck`` 对齐：
    重复回执（opId+rank）只计一次；版本提交为单一提交点 CAS。
    """

    def __init__(self, initial_committed: int = 0):
        self._lock = threading.Lock()
        self._counted: set[tuple] = set()
        self._committed_version = initial_committed
        self.commit_log: list[service_pb2.CommitResult] = []
        self.checkpoint_log: list[service_pb2.CheckpointCommitRequest] = []
        self.ack_log: list[phase_pb2.PhaseAck] = []

    def IngestAck(self, request, context):
        with self._lock:
            key = (request.op_id, request.rank)
            first = key not in self._counted
            self._counted.add(key)
            self.ack_log.append(request)
            return service_pb2.AckReceipt(counted=first)

    def CommitWeightVersion(self, request, context):
        with self._lock:
            if request.candidate_version == self._committed_version + 1:
                self._committed_version = request.candidate_version
                result = service_pb2.CommitResult(
                    committed_version=self._committed_version,
                    accepted=True,
                )
            else:
                result = service_pb2.CommitResult(
                    committed_version=self._committed_version,
                    accepted=False,
                    reason=(
                        f"CAS: expected {self._committed_version + 1}, "
                        f"got {request.candidate_version}"
                    ),
                )
            self.commit_log.append(result)
            return result

    def CommitCheckpoint(self, request, context):
        with self._lock:
            self.checkpoint_log.append(request)
            return service_pb2.CommitResult(
                accepted=True, reason="checkpoint pointer advanced"
            )

    @property
    def committed_version(self) -> int:
        with self._lock:
            return self._committed_version


def serve_job_coordinator(coordinator, max_workers: int = 4) -> tuple[grpc.Server, int]:
    """启动协调器侧 gRPC 服务（127.0.0.1 随机端口），返回 (server, port)。"""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))
    service_pb2_grpc.add_JobCoordinatorServicer_to_server(
        JobCoordinatorServicer(coordinator), server
    )
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    return server, port


def serve_controller_ingest(
    ingest: InMemoryControllerIngest,
) -> tuple[grpc.Server, int]:
    """启动控制器侧 ingest 服务（127.0.0.1 随机端口），返回 (server, port)。"""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    service_pb2_grpc.add_ControllerIngestServicer_to_server(ingest, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    return server, port
