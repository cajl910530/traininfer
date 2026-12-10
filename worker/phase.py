"""阶段命令分发与门禁（规格 v1.2 第 4 节、第 5 节）。

- Worker 校验身份、epoch 和设备所有权，以
  (jobUid, epoch, step, phase, opId) 去重；重复命令返回已记录结果。
- 仅在所需 GPU event 执行完成、通信已收尾、状态观测符合契约时写 PhaseAck。
- 采样入口只接受已提交版本和当前 epoch（版本门禁）。
- 回执集合随阶段定义：Sync 要求全部源与目标参与者报告结束，
  发布要求全部目标 rank 报告就绪。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timezone

import torch
from v1 import phase_pb2, shard_pb2

from worker.types import PhaseTimings
from worker.versions import VersionGateError

# RL Running 内部顺序（规格 4.1）
PHASE_ORDER_RL: list[int] = [
    phase_pb2.ROLLOUT,
    phase_pb2.REWARD,
    phase_pb2.DRAIN_SLEEP,
    phase_pb2.TRAIN,
    phase_pb2.SYNC,
    phase_pb2.WARMUP_COMMIT,
]
# OfflineTrain：Train -> Checkpoint -> Train
PHASE_ORDER_OFFLINE: list[int] = [phase_pb2.TRAIN, phase_pb2.CHECKPOINT]

DEFAULT_COMM_TIMEOUT_S = 30
DEFAULT_ROUND_TIMEOUT_S = 300


@dataclass
class JobConfig:
    """作业运行配置（来自 TrainInferJob.spec 的 M1 投影）。"""

    workload_kind: str = "RL"  # RL | OfflineTrain
    vocab_size: int = 8
    hidden: int = 32
    seed: int = 42
    group_size: int = 16
    max_response_tokens: int = 4
    train_clip_coef: float = 0.2
    train_update_epochs: int = 2
    train_lr: float = 0.25
    kl_coef: float = 0.0
    bucket_max_bytes: int = 512 * 1024 * 1024
    transfer_mode: int = shard_pb2.CPU_HANDOFF
    checkpoint_every_steps: int = 0  # 0 表示不在循环内快照
    comm_timeout_s: float = DEFAULT_COMM_TIMEOUT_S
    round_timeout_s: float = DEFAULT_ROUND_TIMEOUT_S
    # 数据游标：合成 prompt 流偏移（= 已完成轮数），恢复后重放依据。
    extra: dict = field(default_factory=dict)

    @property
    def phase_order(self) -> list[int]:
        if self.workload_kind == "OfflineTrain":
            return PHASE_ORDER_OFFLINE
        if self.workload_kind == "RL":
            return PHASE_ORDER_RL
        raise ValueError(f"unknown workload_kind: {self.workload_kind}")


class PhaseGateError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _deadline_ok(deadline: str, timeout_s: float) -> bool:
    """命令 deadline 校验：空 deadline 用默认超时窗口（dispatch 时刻起算）。"""
    if not deadline:
        return True
    try:
        dt = datetime.fromisoformat(deadline)
    except ValueError:
        return False
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    remaining = (dt - datetime.now(timezone.utc)).total_seconds()
    return remaining >= 0 or timeout_s <= 0


def device_watermarks(device: torch.device) -> tuple[int, int]:
    """(active_mib, reserved_mib)。CPU 环境为 (0, 0)。"""
    if device.type != "cuda":
        return 0, 0
    return (
        torch.cuda.memory_allocated(device) // (1024 * 1024),
        torch.cuda.memory_reserved(device) // (1024 * 1024),
    )


class PhaseGate:
    """单 rank 阶段门禁。

    协调器（M1 进程内 / M2 控制器）通过 dispatch() 投递 PhaseCommand，
    门禁校验后驱动适配器执行并返回 PhaseAck。
    """

    def __init__(
        self,
        *,
        job_uid: str,
        epoch: int,
        config: JobConfig,
        rollout,
        trainer,
        reward,
        registry,
        store=None,
        device: torch.device,
        kl_reference_sha256: str | None = None,
    ):
        self.job_uid = job_uid
        self.epoch = epoch
        self.config = config
        self.rollout = rollout
        self.trainer = trainer
        self.reward = reward
        self.registry = registry
        self.store = store
        self.device = device
        self.kl_reference_sha256 = kl_reference_sha256

        self.step = 0  # 已完成的轮数（数据游标）
        self._phase_pos = 0  # 当前步内下一个期望阶段
        self._dedup: dict[tuple, phase_pb2.PhaseAck] = {}
        # 初始设备所有权：RL 由 rollout 持有；OfflineTrain 由 trainer 持有。
        self._device_owner = "rollout" if config.workload_kind == "RL" else "trainer"
        # 阶段间传递的批状态（封存后训练可消费）
        self._rollout_result = None
        self._reward_result = None
        self._sealed = False
        self._candidate_weights: dict | None = None
        self._candidate_version: int | None = None
        self._plan = None
        self.timings = PhaseTimings()
        self._last_train_result = None
        self._last_sync_result = None
        self._last_weights_changed = False

    @property
    def last_train_result(self):
        return self._last_train_result

    @property
    def last_sync_result(self):
        return self._last_sync_result

    @property
    def last_weights_changed(self) -> bool:
        return self._last_weights_changed

    @property
    def last_reward_result(self):
        return self._reward_result

    # -- 状态查询 ----------------------------------------------------------

    @property
    def data_cursor(self) -> int:
        return self.step

    def _op_key(self, cmd: phase_pb2.PhaseCommand) -> tuple:
        return (cmd.job_uid, cmd.epoch, cmd.step, int(cmd.phase), cmd.op_id)

    def _expected_phase(self) -> int:
        order = self.config.phase_order
        # RL：WARMUP_COMMIT 之后进入下一步的 ROLLOUT。
        if self._phase_pos >= len(order):
            return order[0]
        return order[self._phase_pos]

    def _expected_step(self, phase: int) -> int:
        if phase == phase_pb2.ROLLOUT:
            return self.step + 1
        if phase == phase_pb2.TRAIN:
            return self.step if self.config.workload_kind == "RL" else self.step + 1
        return self.step

    # -- 分发 --------------------------------------------------------------

    def dispatch(self, cmd: phase_pb2.PhaseCommand) -> phase_pb2.PhaseAck:
        ack = self._validate(cmd)
        if ack is not None:
            # 拒绝类回执同样计入去重表：同一 opId 至多执行一次，
            # 控制器重试须使用新 opId（或新 epoch）。
            self._dedup[self._op_key(cmd)] = ack
            return ack
        t0 = time.perf_counter()
        try:
            self._execute(cmd)
        except PhaseGateError as e:
            return self._finish_error(cmd, e.code, str(e), t0)
        except (RuntimeError, VersionGateError) as e:
            code = e.code if isinstance(e, VersionGateError) else "INTERNAL"
            return self._finish_error(cmd, code, str(e), t0)
        duration_ms = int((time.perf_counter() - t0) * 1000)
        ack = self._ack(cmd, phase_pb2.OK, "", t0, duration_ms=duration_ms)
        self._dedup[self._op_key(cmd)] = ack
        return ack

    def _finish_error(
        self, cmd, code: str, message: str, t0: float
    ) -> phase_pb2.PhaseAck:
        ack = self._ack(cmd, _OUTCOME(code), message, t0)
        self._dedup[self._op_key(cmd)] = ack
        return ack

    # -- 校验 --------------------------------------------------------------

    def _validate(self, cmd: phase_pb2.PhaseCommand) -> phase_pb2.PhaseAck | None:
        """返回非 None 表示拒绝（不执行）。"""
        if cmd.protocol_version != phase_pb2.PROTOCOL_V1:
            return self._ack(
                cmd,
                phase_pb2.UNSUPPORTED_CAPABILITY,
                f"protocol_version={cmd.protocol_version}",
                time.perf_counter(),
            )
        if cmd.job_uid != self.job_uid:
            return self._ack(
                cmd, phase_pb2.INVALID_SPEC, "job_uid mismatch", time.perf_counter()
            )
        if cmd.epoch != self.epoch:
            return self._ack(
                cmd,
                phase_pb2.STALE_EPOCH,
                f"epoch {cmd.epoch} != {self.epoch}",
                time.perf_counter(),
            )

        key = self._op_key(cmd)
        if key in self._dedup:
            # 重复命令返回已记录结果（连接重建重发场景）。
            recorded = self._dedup[key]
            dup = phase_pb2.PhaseAck()
            dup.CopyFrom(recorded)
            return dup

        # RL 边界快照：CHECKPOINT 只在轮边界（phase_pos==0）由控制器注入，
        # 绑定已完成步，不推进阶段位置。OfflineTrain 的 CHECKPOINT 在序内。
        is_rl_boundary_checkpoint = (
            int(cmd.phase) == phase_pb2.CHECKPOINT and self.config.workload_kind == "RL"
        )
        if not is_rl_boundary_checkpoint:
            expected = self._expected_phase()
            if int(cmd.phase) != expected:
                return self._ack(
                    cmd,
                    phase_pb2.WRONG_VERSION,
                    f"phase out of order: got {cmd.phase}, expected {expected}",
                    time.perf_counter(),
                )
        elif self._phase_pos != 0 or self.step < 1:
            return self._ack(
                cmd,
                phase_pb2.WRONG_VERSION,
                "checkpoint only allowed at round boundary after a completed step",
                time.perf_counter(),
            )
        # 步号校验：ROLLOUT 开启新步；OfflineTrain 的 TRAIN 开启新步，
        # RL 的 TRAIN 在步内（ROLLOUT 已推进 step）。
        expected_step = self._expected_step(int(cmd.phase))
        if cmd.step != expected_step:
            return self._ack(
                cmd,
                phase_pb2.WRONG_VERSION,
                f"step out of order: got {cmd.step}, expected {expected_step}",
                time.perf_counter(),
            )
        if not _deadline_ok(cmd.deadline, self.config.comm_timeout_s):
            return self._ack(
                cmd, phase_pb2.TIMEOUT, "deadline exceeded", time.perf_counter()
            )
        return None

    # -- 执行 --------------------------------------------------------------

    def _execute(self, cmd: phase_pb2.PhaseCommand) -> None:
        phase = int(cmd.phase)
        if phase == phase_pb2.ROLLOUT:
            self._do_rollout(cmd)
        elif phase == phase_pb2.REWARD:
            self._do_reward(cmd)
        elif phase == phase_pb2.DRAIN_SLEEP:
            self._do_drain_sleep(cmd)
        elif phase == phase_pb2.TRAIN:
            self._do_train(cmd)
        elif phase == phase_pb2.SYNC:
            self._do_sync(cmd)
        elif phase == phase_pb2.WARMUP_COMMIT:
            self._do_warmup_commit(cmd)
        elif phase == phase_pb2.CHECKPOINT:
            self._do_checkpoint(cmd)
            if self.config.workload_kind == "RL":
                # 边界快照不推进阶段位置（下一命令仍是 ROLLOUT）。
                return
        else:
            raise PhaseGateError("UNSUPPORTED_CAPABILITY", f"phase {phase}")
        self._phase_pos += 1
        if self._phase_pos >= len(self.config.phase_order):
            # 仅在推进阶段位置；批状态保留到下一轮 ROLLOUT 开始时重置，
            # 以便协调器在本轮结束后仍能读取 reward/rollout 结果出统计。
            self._phase_pos = 0

    def _do_rollout(self, cmd: phase_pb2.PhaseCommand) -> None:
        # 新一轮开始：重置上一轮批状态。
        self._sealed = False
        self._rollout_result = None
        self._reward_result = None
        # 采样入口门禁：只接受已提交版本和当前 epoch。
        version = int(cmd.input_version)
        if not self.registry.can_sample(version, self.epoch, self.epoch):
            raise PhaseGateError(
                "WRONG_VERSION",
                f"sampling gate: version {version} not committable "
                f"(committed={self.registry.committed_version})",
            )
        self.step = int(cmd.step)
        batch_id = f"b{self.step:06d}"
        # 数据游标驱动的合成 prompt 流（恢复后可重放）。
        offset = self.step
        base = torch.arange(self.config.vocab_size)
        prompts = ((base + offset) % self.config.vocab_size).repeat_interleave(
            self.config.group_size
        )
        seed = (self.config.seed + self.step) % (2**32)
        self._rollout_result = self.rollout.generate(
            prompts=prompts,
            policy_version=version,
            seed=seed,
            group_size=self.config.group_size,
            response_length=self.config.max_response_tokens,
            batch_id=batch_id,
            job_uid=self.job_uid,
            epoch=self.epoch,
            step=self.step,
        )
        self._sealed = False

    def _do_reward(self, cmd: phase_pb2.PhaseCommand) -> None:
        if self._rollout_result is None:
            raise PhaseGateError("BATCH_INCOMPLETE", "no sealed rollout batch")
        # 批次引用校验：digest 必须与采样产出一致。
        if cmd.batch_ref.digest and cmd.batch_ref.digest != self._rollout_result.digest:
            raise PhaseGateError("BATCH_INCOMPLETE", "batch_ref digest mismatch")
        self._reward_result = self.reward.score(self._rollout_result)
        if self._reward_result.action == "fail_round":
            raise PhaseGateError("BATCH_INCOMPLETE", "round failed by reward policy")
        if (
            self._reward_result.action == "drop_group"
            and self._reward_result.invalid_sample_ids
        ):
            raise PhaseGateError(
                "BATCH_INCOMPLETE",
                f"invalid samples dropped: {self._reward_result.invalid_sample_ids}",
            )
        # 奖励完成后封存批次，停止接纳下一批。
        self._sealed = True

    def _do_drain_sleep(self, cmd: phase_pb2.PhaseCommand) -> None:
        if self._device_owner != "rollout":
            raise PhaseGateError("INVALID_SPEC", "device not owned by rollout")
        self.rollout.drain()
        self.rollout.sleep(level=1)
        # 设备使用权交给训练侧（同步窗口前）。
        self._device_owner = "trainer"

    def _do_train(self, cmd: phase_pb2.PhaseCommand) -> None:
        if self._device_owner != "trainer":
            raise PhaseGateError("INVALID_SPEC", "device not owned by trainer")
        if self.config.workload_kind == "RL" and not self._sealed:
            raise PhaseGateError("BATCH_INCOMPLETE", "batch not sealed")
        if self.config.workload_kind == "RL":
            version = int(cmd.input_version)
            if not self.registry.can_sample(version, self.epoch, self.epoch):
                raise PhaseGateError(
                    "WRONG_VERSION", "train input version not committed"
                )
            result = self.trainer.update(self._rollout_result, self._reward_result)
            self.timings.train_compute += result.compute_ms
        else:
            # OfflineTrain：无采样批，用游标驱动的合成批占位（M1 简化）。
            result = self._offline_train_step(cmd)
        self.trainer.quiesce()
        self._last_train_result = result
        if self.config.workload_kind == "RL":
            # OfflineTrain 无推理侧，权重版本经检查点推进，不登记同步候选。
            self._candidate_weights = result.candidate_weights
            self._candidate_version = self.registry.committed_version + 1
            self.registry.register_candidate(self._candidate_version)

    def _offline_train_step(self, cmd: phase_pb2.PhaseCommand) -> "object":
        from worker.types import RolloutResult

        # 合成一个确定性训练批（游标驱动），走与 RL 相同的校验路径。
        offset = self.step
        base = torch.arange(self.config.vocab_size)
        prompts = ((base + offset) % self.config.vocab_size).repeat_interleave(
            self.config.group_size
        )
        torch.manual_seed(self.config.seed + 7919 * (offset + 1))
        tokens = prompts[:, None]
        for _ in range(self.config.max_response_tokens):
            tokens = torch.cat(
                (tokens, (tokens[:, -1:] + 1) % self.config.vocab_size), dim=1
            )
        bsz = tokens.shape[0]
        mask = torch.zeros(bsz, tokens.shape[1])
        mask[:, 1:] = 1.0
        old_lp = torch.zeros(bsz, tokens.shape[1] - 1)
        batch = RolloutResult(
            job_uid=self.job_uid,
            epoch=self.epoch,
            step=offset + 1,
            batch_id=f"off{offset + 1:06d}",
            policy_version=self.registry.committed_version,
            tokens=tokens,
            response_mask=mask,
            old_log_probs=old_lp,
            sample_ids=tuple(f"off/{i}" for i in range(bsz)),
            group_ids=tuple(f"grp-{i // self.config.group_size}" for i in range(bsz)),
            stop_reasons=tuple("length" for _ in range(bsz)),
            sampling={"group_size": self.config.group_size},
            digest="",
        )
        rewards = self.reward.score(batch)
        result = self.trainer.update(batch, rewards)
        self.step = offset + 1
        self.timings.train_compute += result.compute_ms
        return result

    def _do_sync(self, cmd: phase_pb2.PhaseCommand) -> None:
        if self._candidate_weights is None:
            raise PhaseGateError("INVALID_SPEC", "no candidate weights to sync")
        from worker.sync.execute import execute_plan
        from worker.sync.plan import compile_plan, manifest_from_state_dict

        engine = "reference-torch"
        source_manifest = manifest_from_state_dict(
            job_uid=self.job_uid,
            epoch=self.epoch,
            state_dict=self._candidate_weights,
            engine_id=engine,
            device_uuid=self.device.type,
        )
        target_manifest = manifest_from_state_dict(
            job_uid=self.job_uid,
            epoch=self.epoch,
            state_dict=self.rollout.manifest_weights(),
            engine_id=engine,
            device_uuid=self.device.type,
        )
        self._plan = compile_plan(
            source_manifest,
            target_manifest,
            max_bucket_bytes=self.config.bucket_max_bytes,
            transfer_mode=self.config.transfer_mode,
        )
        if cmd.plan_hash and cmd.plan_hash != self._plan.plan_hash:
            raise PhaseGateError(
                "WRONG_VERSION", f"plan hash mismatch: {cmd.plan_hash}"
            )
        # 权重变化检测（验收：每轮逐张量交接校验 + 版本递增）。
        pre_weights = self.rollout.manifest_weights()
        self._last_weights_changed = any(
            not torch.equal(self._candidate_weights[name], pre_weights[name])
            for name in pre_weights
        )
        # 分阶段唤醒：先恢复权重分配。
        self.rollout.wake_weights()
        result = execute_plan(
            self._plan,
            self._candidate_weights,
            self.rollout.load_bucket,
            rank=0,
        )
        # 完整覆盖后刷新派生状态。
        self.rollout.finalize_weights(self._candidate_version)
        # 逐张量交接校验（目标端 vs 候选源）。
        for name, tensor in self.rollout.manifest_weights().items():
            if not torch.equal(tensor, self._candidate_weights[name]):
                raise RuntimeError(f"Weight verification failed: {name}")
        # 记录同步证明（提交前置条件）。
        self.registry.record_proof(
            self._candidate_version,
            _proof("sync_complete", True, f"buckets={result.completed_buckets}"),
        )
        self._last_sync_result = result

    def _do_warmup_commit(self, cmd: phase_pb2.PhaseCommand) -> None:
        version = int(cmd.candidate_version)
        if version != self._candidate_version:
            raise PhaseGateError(
                "WRONG_VERSION",
                f"commit target {version} != candidate {self._candidate_version}",
            )
        self.rollout.wake_kv()
        self.rollout.warmup()
        self.registry.record_proof(
            version,
            _proof("kv_initialized", True),
        )
        self.registry.record_proof(
            version,
            _proof("warmup_done", True),
        )
        # 探针：固定输入 logits 有限性（数值验收的 M1 形式）。
        probe_result = self.rollout.probe()
        if not probe_result.get("ok", False):
            self.registry.record_proof(
                version, _proof("probe", False, str(probe_result))
            )
            raise PhaseGateError("GPU_UNHEALTHY", f"probe failed: {probe_result}")
        self.registry.record_proof(version, _proof("probe", True))
        # 单一提交点：CAS 写入 committedWeightVersion。
        self.registry.commit(version)
        # 训练侧释放源分片，设备使用权归还 rollout。
        self.trainer.release_weights()
        self._device_owner = "rollout"
        self._candidate_weights = None
        self._candidate_version = None
        self._plan = None

    def _do_checkpoint(self, cmd: phase_pb2.PhaseCommand) -> None:
        if self.store is None:
            raise PhaseGateError("UNSUPPORTED_CAPABILITY", "no checkpoint store")
        snap = self.trainer.snapshot()
        # trainer 快照 -> 存储布局：权重进 tensors，其余进元数据分片。
        data = {
            "tensors": snap["weights"],
            "optimizer_state": b"",  # M1 无状态 SGD：无持久优化器状态
            "lr_scheduler": {
                **snap["config"],
                "kl_reference_sha256": self.kl_reference_sha256,
            },
            "rng_state": snap["rng"],
            "data_cursor": self.step,
        }
        result = self.store.snapshot(
            job_uid=self.job_uid,
            epoch=self.epoch,
            step=self.step,
            weight_version=self.registry.committed_version,
            data=data,
            data_cursor=self.step,
            topology_digest=f"world=1;device={self.device.type}",
            engine_id="reference-torch",
            deadline=cmd.deadline or None,  # 预抢占硬截止时间
        )
        if result.timed_out:
            raise PhaseGateError("CHECKPOINT_INCOMPLETE", "snapshot timed out")

    # -- 回执 --------------------------------------------------------------

    def _ack(
        self,
        cmd: phase_pb2.PhaseCommand,
        outcome,
        message: str,
        t0: float,
        duration_ms: int | None = None,
    ) -> phase_pb2.PhaseAck:
        ack = phase_pb2.PhaseAck(
            protocol_version=phase_pb2.PROTOCOL_V1,
            job_uid=cmd.job_uid,
            epoch=cmd.epoch,
            step=cmd.step,
            phase=cmd.phase,
            op_id=cmd.op_id,
            rank=0,
            outcome=outcome,
            error_message=message,
        )
        if duration_ms is None:
            duration_ms = int((time.perf_counter() - t0) * 1000)
        ack.duration_ms = duration_ms
        active, reserved = device_watermarks(self.device)
        ack.device_mem_active_mib = active
        ack.device_mem_reserved_mib = reserved
        if int(cmd.phase) == phase_pb2.SYNC and getattr(
            self, "_last_sync_result", None
        ):
            r = self._last_sync_result
            ack.counters["completed_buckets"] = r.completed_buckets
            ack.counters["completed_bytes"] = r.completed_bytes
        if int(cmd.phase) == phase_pb2.TRAIN and self._candidate_version is not None:
            ack.counters["candidate_version"] = self._candidate_version
        return ack


def _proof(name: str, ok: bool, detail: str = ""):
    from worker.versions import VersionProof

    return VersionProof(name=name, ok=ok, detail=detail)


def _OUTCOME(code: str):
    mapping = {
        "INVALID_SPEC": phase_pb2.INVALID_SPEC,
        "UNSUPPORTED_CAPABILITY": phase_pb2.UNSUPPORTED_CAPABILITY,
        "STALE_EPOCH": phase_pb2.STALE_EPOCH,
        "WRONG_VERSION": phase_pb2.WRONG_VERSION,
        "GPU_OOM": phase_pb2.GPU_OOM,
        "SYNC_TIMEOUT": phase_pb2.SYNC_TIMEOUT,
        "RANK_LOST": phase_pb2.RANK_LOST,
        "GPU_UNHEALTHY": phase_pb2.GPU_UNHEALTHY,
        "CHECKPOINT_INCOMPLETE": phase_pb2.CHECKPOINT_INCOMPLETE,
        "BATCH_INCOMPLETE": phase_pb2.BATCH_INCOMPLETE,
        "TIMEOUT": phase_pb2.TIMEOUT,
    }
    return mapping.get(code, phase_pb2.INTERNAL)
