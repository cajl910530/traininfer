"""作业协调器（M1 进程内单 rank）。

M2 起由 Go 控制器经 gRPC/Ray 投递 PhaseCommand；M1 单机闭环中
协调器进程内构造命令并驱动 PhaseGate，契约与回执路径一致。
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone

import torch
from v1 import phase_pb2

from worker.checkpoint.snapshot import CheckpointStore
from worker.phase import JobConfig, PhaseGate
from worker.reward.rule import RuleRewardAdapter
from worker.rollout.reference import Policy, ReferenceRolloutAdapter
from worker.train.reference import ReferenceTrainerAdapter, TrainConfig
from worker.types import PhaseTimings
from worker.versions import VersionRegistry


def _future_iso(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


class Coordinator:
    def __init__(
        self,
        *,
        job_uid: str = "local-job",
        epoch: int = 1,
        config: JobConfig | None = None,
        device=None,
        rollout_device=None,
        store: CheckpointStore | None = None,
        initial_weights: dict | None = None,
    ):
        self.device = device or torch.device("cpu")
        self.rollout_device = rollout_device or self.device
        self.config = config or JobConfig()
        self.job_uid = job_uid
        self.epoch = epoch

        if initial_weights is None:
            torch.manual_seed(self.config.seed)
            initial_weights = Policy(
                self.config.vocab_size, self.config.hidden
            ).state_dict()

        self.kl_reference_sha256 = None
        if self.config.kl_coef > 0:
            digest = hashlib.sha256()
            for name, tensor in sorted(initial_weights.items()):
                digest.update(
                    json.dumps([name, str(tensor.dtype), list(tensor.shape)]).encode()
                )
                digest.update(
                    tensor.detach()
                    .cpu()
                    .contiguous()
                    .view(torch.uint8)
                    .numpy()
                    .tobytes()
                )
            self.kl_reference_sha256 = digest.hexdigest()

        self.rollout = ReferenceRolloutAdapter(
            self.rollout_device,
            self.config.vocab_size,
            self.config.hidden,
            offload_on_sleep=self.rollout_device == self.device,
        )
        self.trainer = ReferenceTrainerAdapter(
            self.device,
            TrainConfig(
                clip_coef=self.config.train_clip_coef,
                update_epochs=self.config.train_update_epochs,
                lr=self.config.train_lr,
                kl_coef=self.config.kl_coef,
            ),
            vocab_size=self.config.vocab_size,
            hidden=self.config.hidden,
        )
        self.reward = RuleRewardAdapter()
        self.reward.initialize(
            vocab_size=self.config.vocab_size,
            response_length=self.config.max_response_tokens,
        )
        self.registry = VersionRegistry(job_uid, initial_version=0)
        self.store = store

        self.rollout.initialize(initial_weights, policy_version=0)
        self.trainer.initialize(
            initial_weights,
            ref_weights=initial_weights if self.kl_reference_sha256 else None,
        )
        self.gate = self._build_gate()
        self._committed_weights = {k: v.clone() for k, v in initial_weights.items()}
        self.timings = PhaseTimings()

    def _build_gate(self) -> PhaseGate:
        return PhaseGate(
            job_uid=self.job_uid,
            epoch=self.epoch,
            config=self.config,
            rollout=self.rollout,
            trainer=self.trainer,
            reward=self.reward,
            registry=self.registry,
            store=self.store,
            device=self.device,
            kl_reference_sha256=self.kl_reference_sha256,
        )

    # -- 命令构造 ----------------------------------------------------------

    def _cmd(self, phase, step: int, op_id: str, **fields) -> phase_pb2.PhaseCommand:
        cmd = phase_pb2.PhaseCommand(
            protocol_version=phase_pb2.PROTOCOL_V1,
            job_uid=self.job_uid,
            epoch=self.epoch,
            step=step,
            phase=phase,
            op_id=op_id,
            deadline=_future_iso(self.config.round_timeout_s),
        )
        cmd.expected_ranks.extend([0])
        from google.protobuf.message import Message

        for k, v in fields.items():
            if isinstance(v, Message):
                getattr(cmd, k).CopyFrom(v)
            else:
                setattr(cmd, k, v)
        return cmd

    # -- RL 单轮 -----------------------------------------------------------

    def run_step(self, step: int) -> dict:
        """执行一轮 ROLLOUT -> REWARD -> DRAIN_SLEEP -> TRAIN -> SYNC -> WARMUP_COMMIT。"""
        import time

        committed_before = self.registry.committed_version
        compute_before = self.gate.timings.train_compute
        t_start = time.perf_counter()
        phase_ms: dict[str, float] = {}
        phase_memory = {} if self.device.type == "cuda" else None
        rollout_memory = (
            {}
            if self.rollout_device.type == "cuda" and self.rollout_device != self.device
            else None
        )
        for phase in self.config.phase_order:
            op_id = f"op-{step}-{phase}"
            fields = {}
            if phase == phase_pb2.ROLLOUT:
                fields = {
                    "input_version": committed_before,
                    "params": _params(self.config),
                }
            elif phase == phase_pb2.REWARD:
                fields = {"batch_ref": _batch_ref(self.gate._rollout_result)}
            elif phase == phase_pb2.TRAIN:
                fields = {"input_version": committed_before}
            elif phase == phase_pb2.WARMUP_COMMIT:
                fields = {"candidate_version": committed_before + 1}
            cmd = self._cmd(phase, step, op_id, **fields)
            if phase_memory is not None:
                torch.cuda.reset_peak_memory_stats(self.device)
            if rollout_memory is not None:
                torch.cuda.reset_peak_memory_stats(self.rollout_device)
            t0 = time.perf_counter()
            ack = self.gate.dispatch(cmd)
            name = _phase_name(phase)
            phase_ms[name] = (time.perf_counter() - t0) * 1000.0
            if phase_memory is not None:
                free_bytes, _ = torch.cuda.mem_get_info(self.device)
                phase_memory[name] = {
                    "active_mib": ack.device_mem_active_mib,
                    "reserved_mib": ack.device_mem_reserved_mib,
                    "peak_active_mib": torch.cuda.max_memory_allocated(self.device)
                    // 2**20,
                    "device_free_mib": free_bytes // 2**20,
                }
            if rollout_memory is not None:
                device = self.rollout_device
                free_bytes, _ = torch.cuda.mem_get_info(device)
                rollout_memory[name] = {
                    "active_mib": torch.cuda.memory_allocated(device) // 2**20,
                    "reserved_mib": torch.cuda.memory_reserved(device) // 2**20,
                    "peak_active_mib": torch.cuda.max_memory_allocated(device) // 2**20,
                    "device_free_mib": free_bytes // 2**20,
                }
            if ack.outcome != phase_pb2.OK:
                raise RuntimeError(
                    f"phase {_phase_name(phase)} failed: "
                    f"{_outcome_name(ack.outcome)}: {ack.error_message}"
                )

        wall_ms = (time.perf_counter() - t_start) * 1000.0
        timings = PhaseTimings(
            rollout=phase_ms.get("rollout", 0.0),
            reward=phase_ms.get("reward", 0.0),
            drain_sleep=phase_ms.get("drain_sleep", 0.0),
            train=phase_ms.get("train", 0.0),
            sync=phase_ms.get("sync", 0.0),
            warmup_commit=phase_ms.get("warmup_commit", 0.0),
            train_compute=self.gate.timings.train_compute - compute_before,
        )
        overhead_ratio = timings.switch_overhead_ms / wall_ms if wall_ms > 0 else 0.0
        # 更新已提交权重缓存（下一轮对比用）。
        self._committed_weights = self.rollout.manifest_weights()
        stats = self._step_stats(step, committed_before, timings, phase_ms)
        stats["device_memory"] = phase_memory
        stats["memory_sample_device"] = (
            str(self.device) if phase_memory is not None else None
        )
        if rollout_memory is not None:
            stats["rollout_device_memory"] = rollout_memory
            stats["rollout_memory_sample_device"] = str(self.rollout_device)
        stats["wall_ms"] = wall_ms
        stats["overhead_ratio"] = overhead_ratio
        return stats

    def _step_stats(
        self, step: int, committed_before: int, timings: PhaseTimings, phase_ms: dict
    ) -> dict:
        train_result = self.gate.last_train_result
        sync_result = self.gate.last_sync_result
        stats = {
            "step": step,
            "rollout_version": committed_before,
            "published_version": self.registry.committed_version,
            "reward_mean": (
                float(self.gate.last_reward_result.rewards.mean())
                if self.gate.last_reward_result
                else None
            ),
            "loss": train_result.loss if train_result else None,
            "grad_norm": train_result.grad_norm if train_result else None,
            "group_variance": train_result.group_variance if train_result else None,
            "valid_tokens": train_result.valid_tokens if train_result else None,
            "weights_changed": self.gate.last_weights_changed,
            "switch_ms": timings.switch_overhead_ms,
            "wall_ms": None,
            "overhead_ratio": None,
            "phase_ms": phase_ms,
        }
        batch = self.gate._rollout_result
        reward = self.gate.last_reward_result
        if batch is not None and reward is not None:
            stats["rollout_trace"] = {
                "model": "Policy (Embedding → GRU → Linear)",
                "engine_version": self.rollout.capabilities["engine_version"],
                "vocab_size": self.config.vocab_size,
                "hidden_size": self.config.hidden,
                "rule_version": reward.rule_version,
                "candidates": [
                    {
                        "group": group,
                        "prompt": tokens[0],
                        "response": tokens[1:],
                        "reward": score,
                    }
                    for group, tokens, score in zip(
                        batch.group_ids,
                        batch.tokens.tolist(),
                        reward.rewards.tolist(),
                        strict=True,
                    )
                ],
            }
        if sync_result:
            stats["sync"] = {
                "buckets": sync_result.completed_buckets,
                "bytes": sync_result.completed_bytes,
                "peak_inflight_bytes": sync_result.peak_inflight_bytes,
                "duration_ms": sync_result.duration_ms,
            }
        return stats

    # -- 循环 --------------------------------------------------------------

    def run(self, steps: int, on_step=None) -> list[dict]:
        """RL 循环：每轮必须版本递增（验收要求）。步号从门禁游标续跑。"""
        all_stats = []
        for _ in range(steps):
            step = self.gate.step + 1
            stats = self.run_step(step)
            interval = self.config.checkpoint_every_steps
            if self.store is not None and interval > 0 and step % interval == 0:
                cmd = self._cmd(phase_pb2.CHECKPOINT, step, f"checkpoint-{step}")
                ack = self.gate.dispatch(cmd)
                if ack.outcome != phase_pb2.OK:
                    raise RuntimeError(f"checkpoint failed at step {step}: {ack}")
            if stats.get("published_version", 0) <= (
                all_stats[-1]["published_version"] if all_stats else 0
            ):
                raise RuntimeError("version did not increment")
            all_stats.append(stats)
            if on_step is not None:
                on_step(stats)
        return all_stats

    def run_offline(self, rounds: int, on_step=None) -> list[dict]:
        """OfflineTrain 循环：TRAIN -> CHECKPOINT，按检查点步号验收。"""
        if self.config.workload_kind != "OfflineTrain":
            raise RuntimeError("run_offline requires workload_kind=OfflineTrain")
        all_stats = []
        last_ckpt = -1
        for _ in range(rounds):
            stats = self.run_step(self.gate.step + 1)
            ckpt = self.store.latest_committed(self.job_uid) if self.store else None
            if self.config.checkpoint_every_steps > 0:
                if ckpt is not None and ckpt < last_ckpt:
                    raise RuntimeError("checkpoint step went backwards")
                last_ckpt = ckpt or last_ckpt
            all_stats.append(stats)
            if on_step is not None and on_step(stats) is False:
                break
        return all_stats

    # -- 检查点恢复（新 epoch 隔离旧样本） ---------------------------------

    def restore_from_checkpoint(self, step: int | None = None) -> dict:
        if self.store is None:
            raise RuntimeError("no checkpoint store configured")
        restored = self.store.restore(self.job_uid, step)
        tensors = restored["tensors"]
        meta = restored["meta"]
        training_config = meta.get("lr_scheduler", {})
        if (
            training_config.get("kl_reference_sha256") != self.kl_reference_sha256
            or training_config.get("kl_coef", 0.0) != self.config.kl_coef
        ):
            raise RuntimeError(
                "checkpoint KL reference or coefficient does not match this run"
            )
        # 新 epoch：与旧样本隔离（规格 7 节）。
        self.epoch += 1
        self.trainer.restore(
            {
                "weights": tensors,
                "step": restored["step"],
                "rng": meta.get("rng_state", b""),
            }
        )
        self.rollout.initialize(tensors, policy_version=restored["weight_version"])
        self.registry = VersionRegistry(
            self.job_uid, initial_version=restored["weight_version"]
        )
        self.gate = self._build_gate()
        self.gate.step = restored["data_cursor"]
        self._committed_weights = {k: v.clone() for k, v in tensors.items()}
        return {
            "restored_step": restored["step"],
            "weight_version": restored["weight_version"],
            "new_epoch": self.epoch,
            "data_cursor": restored["data_cursor"],
        }


def _params(config: JobConfig) -> phase_pb2.PhaseParams:
    p = phase_pb2.PhaseParams(
        seed=config.seed,
        group_size=config.group_size,
        max_response_tokens=config.max_response_tokens,
        update_epochs=config.train_update_epochs,
        clip_coef=config.train_clip_coef,
        normalize_eps=1e-6,
        kl_coef=config.kl_coef,
    )
    return p


def _batch_ref(result) -> phase_pb2.BatchRef:
    if result is None:
        return phase_pb2.BatchRef()
    return phase_pb2.BatchRef(
        batch_id=result.batch_id,
        object_uri=f"local://{result.batch_id}",
        digest=result.digest,
        byte_size=int(result.tokens.numel() * result.tokens.element_size()),
    )


def _phase_name(phase: int) -> str:
    return phase_pb2.Phase.Name(phase).lower()


def _outcome_name(outcome: int) -> str:
    return phase_pb2.Outcome.Name(outcome)
