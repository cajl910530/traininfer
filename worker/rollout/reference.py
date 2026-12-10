"""参考采样适配器。

与原型 scripts/single_gpu_loop.py 使用同一模型结构与采样逻辑，
数值可逐张量对比；同时实现规格 5.1 的完整 RolloutAdapter 接口，
使 M1 闭环可以走版本门禁与阶段交接。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

import torch
from torch import nn
from torch.distributions import Categorical

ENGINE_ID = "reference-torch"


def torch_engine_version() -> str:
    return f"{ENGINE_ID}/{torch.__version__}"


class Policy(nn.Module):
    """与原型一致的参考策略：embedding -> GRU -> head。"""

    def __init__(self, vocab_size: int = 8, hidden: int = 32):
        super().__init__()
        self.embedding = nn.Embedding(vocab_size, hidden)
        self.decoder = nn.GRU(hidden, hidden, batch_first=True)
        self.head = nn.Linear(hidden, vocab_size)

    def forward(self, tokens: torch.Tensor) -> torch.Tensor:
        hidden, _ = self.decoder(self.embedding(tokens))
        return self.head(hidden)


@dataclass(frozen=True)
class _SleepState:
    """休眠状态机：awake -> drained -> asleep -> waking -> awake。"""

    state: str = "awake"


class ReferenceRolloutAdapter:
    """单机参考引擎，支持 CUDA 权重卸载和逐版本发布。"""

    def __init__(
        self,
        device: torch.device,
        vocab_size: int = 8,
        hidden: int = 32,
        *,
        offload_on_sleep: bool = True,
    ):
        self._offload_on_sleep = offload_on_sleep
        self._device = device
        self._vocab = vocab_size
        self._hidden = hidden
        self._model: Policy | None = None
        self._policy_version: int | None = None
        self._sleep = _SleepState()
        self._kv_initialized: bool = False
        self._warmup_done: bool = False

    # -- 能力与生命周期 ---------------------------------------------------

    @property
    def capabilities(self) -> dict:
        return {
            "engine": ENGINE_ID,
            "engine_version": torch_engine_version(),
            "sleep_levels": [1],
            "weight_hot_swap": True,
            "kv_per_version": True,
            "cuda_graph_reuse": False,
            "bucket_load": True,
        }

    def initialize(self, weights: dict[str, torch.Tensor], policy_version: int) -> None:
        self._model = self._build(weights)
        self._model.to(self._device)
        self._model.eval()
        self._policy_version = policy_version
        self._sleep = _SleepState(state="awake")
        self._kv_initialized = False
        self._warmup_done = False

    def _build(self, weights: dict[str, torch.Tensor]) -> Policy:
        model = Policy(self._vocab, self._hidden)
        model.load_state_dict({k: v.detach().clone() for k, v in weights.items()})
        return model

    # -- 采样入口（版本门禁由协调器在调用前强制） -------------------------

    @torch.no_grad()
    def generate(
        self,
        *,
        prompts: torch.Tensor,
        policy_version: int,
        seed: int,
        group_size: int,
        response_length: int,
        batch_id: str,
        job_uid: str,
        epoch: int,
        step: int,
    ) -> "object":
        from worker.types import RolloutResult  # 延迟导入避免循环

        if self._model is None:
            raise RuntimeError("rollout not initialized")
        if policy_version != self._policy_version:
            raise RuntimeError(
                f"WRONG_VERSION: sampling on {policy_version}, "
                f"loaded {self._policy_version}"
            )
        torch.manual_seed(seed)
        self._model.eval()

        bsz = prompts.shape[0]
        tokens = prompts[:, None].to(self._device)
        old_log_probs: list[torch.Tensor] = []
        stop_reasons = ["length"] * bsz
        for _ in range(response_length):
            logits = self._model(tokens)[:, -1]
            dist = Categorical(logits=logits)
            action = dist.sample()
            old_log_probs.append(dist.log_prob(action).cpu())
            tokens = torch.cat((tokens, action[:, None]), dim=1)

        seq_len = tokens.shape[1]
        mask = torch.zeros(bsz, seq_len, dtype=torch.float32)
        mask[:, 1:] = 1.0  # 响应位置
        sample_ids = tuple(
            f"{job_uid}/e{epoch}/s{step}/b{batch_id}/{i}" for i in range(bsz)
        )
        # 组 id：prompt 按 group_size 划分，同组共享（GRPO 组归一化用）
        group_ids = tuple(f"grp-{i // group_size}" for i in range(bsz))
        digest = _batch_digest(tokens.cpu(), mask)
        return RolloutResult(
            job_uid=job_uid,
            epoch=epoch,
            step=step,
            batch_id=batch_id,
            policy_version=policy_version,
            tokens=tokens.cpu(),
            response_mask=mask,
            old_log_probs=torch.stack(old_log_probs, dim=1),
            sample_ids=sample_ids,
            group_ids=group_ids,
            stop_reasons=tuple(stop_reasons),
            sampling={
                "seed": seed,
                "group_size": group_size,
                "response_length": response_length,
                "temperature": 1.0,
            },
            digest=digest,
        )

    # -- 排空 / 休眠 / 唤醒 ------------------------------------------------

    def drain(self) -> dict:
        """排空在途请求。参考引擎为同步生成，排空即等待当前调用返回。"""
        if self._device.type == "cuda":
            torch.cuda.synchronize(self._device)
        self._sleep = _SleepState(state="drained")
        return {"state": self._sleep.state, "inflight": 0}

    def sleep(self, level: int = 1) -> dict:
        """休眠时将 CUDA 权重迁至主机，保留供同步比较的旧版本。"""
        if self._sleep.state not in ("drained", "asleep"):
            raise RuntimeError(f"cannot sleep from state {self._sleep.state}")
        self._kv_initialized = False
        self._warmup_done = False
        if (
            self._offload_on_sleep
            and self._device.type == "cuda"
            and self._model is not None
        ):
            self._model.to("cpu")
            torch.cuda.empty_cache()
        self._sleep = _SleepState(state="asleep")
        return {"state": "asleep", "level": level, "kv_freed": True}

    def wake_weights(self) -> dict:
        """将权重分配恢复到推理设备后，允许按桶覆盖。"""
        if self._model is None:
            raise RuntimeError("no weights loaded")
        if self._offload_on_sleep and self._device.type == "cuda":
            self._model.to(self._device)
        self._sleep = _SleepState(state="waking")
        return {"state": "waking", "weights_resident": True}

    def load_bucket(self, bucket_id: str, tensors: dict[str, torch.Tensor]) -> dict:
        """按计划桶写入权重分片（CPU 交接路径）。"""
        if self._model is None:
            raise RuntimeError("rollout not initialized")
        with torch.no_grad():
            for name, tensor in tensors.items():
                param = self._model.state_dict()[name]
                if tensor.shape != param.shape or tensor.dtype != param.dtype:
                    raise RuntimeError(
                        f"bucket {bucket_id}: layout mismatch for {name} "
                        f"({tuple(tensor.shape)}/{tensor.dtype} vs "
                        f"{tuple(param.shape)}/{param.dtype})"
                    )
                param.copy_(tensor.to(param.device, param.dtype))
        return {"bucket": bucket_id, "tensors": len(tensors)}

    def finalize_weights(self, new_version: int) -> dict:
        """写入完整覆盖的参数并刷新派生状态（参考引擎派生状态为空）。"""
        self._policy_version = new_version
        self._kv_initialized = False
        self._warmup_done = False
        self._sleep = _SleepState(state="awake")
        return {"state": "awake", "policy_version": new_version}

    def wake_kv(self) -> dict:
        """权重提交后分配 KV（参考引擎以标志位表示）。"""
        if self._sleep.state != "awake":
            raise RuntimeError(f"cannot wake_kv from state {self._sleep.state}")
        self._kv_initialized = True
        return {"kv_initialized": True}

    def warmup(self) -> dict:
        """预热：固定输入前向，验证数值有限性。"""
        if not self._kv_initialized:
            raise RuntimeError("kv not initialized; call wake_kv first")
        result = self.probe()
        if not result["ok"]:
            raise RuntimeError(f"warmup produced bad logits: {result}")
        self._warmup_done = True
        return {"warmup_done": True}

    def probe(self) -> dict:
        """健康探针：固定输入 logits 有限性检查。"""
        if self._model is None:
            return {"ok": False, "reason": "no model loaded"}
        probe = torch.zeros(1, 1, dtype=torch.long, device=self._device)
        with torch.no_grad():
            out = self._model(probe)
        if not torch.isfinite(out).all():
            return {"ok": False, "reason": "non-finite logits"}
        return {"ok": True, "probe": "logits-finite"}

    def shutdown(self) -> None:
        self._model = None
        self._policy_version = None
        if self._device.type == "cuda":
            torch.cuda.empty_cache()

    # -- 分片上报 ----------------------------------------------------------

    def manifest_weights(self) -> dict[str, torch.Tensor]:
        """当前加载权重的 CPU 视图（分片上报与逐张量校验用）。"""
        if self._model is None:
            raise RuntimeError("rollout not initialized")
        return {
            name: tensor.detach().to("cpu", copy=True)
            for name, tensor in self._model.state_dict().items()
        }

    @property
    def loaded_version(self) -> int | None:
        return self._policy_version


def _batch_digest(tokens: torch.Tensor, mask: torch.Tensor) -> str:
    h = hashlib.sha256()
    h.update(tokens.numpy().tobytes())
    h.update(mask.numpy().tobytes())
    return h.hexdigest()
