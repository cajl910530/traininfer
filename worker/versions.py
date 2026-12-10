"""版本门禁：单一提交点。

规格 v1.2 第 4.1 节第 5 条：
  发布具有单一提交点。候选权重加载、布局校验、后处理、KV 和探针全部
  通过后，CAS 写入 committedWeightVersion。采样入口只接受该版本和
  当前 epoch。发布回执丢失时按提交结果重试开门。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field


class VersionGateError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass
class VersionProof:
    """提交前检查项。全部通过才允许 CAS 提交。"""

    name: str
    ok: bool
    detail: str = ""


@dataclass
class _VersionState:
    version: int
    committed: bool
    proofs: list[VersionProof] = field(default_factory=list)


#: 发布前置证明集合（规格 4.1 第 5 条）：候选权重加载、布局校验
#: （同步完成）、KV 初始化、预热与健康探针。全部通过才准 CAS 提交。
DEFAULT_REQUIRED_PROOFS = (
    "sync_complete",
    "kv_initialized",
    "warmup_done",
    "probe",
)


class VersionRegistry:
    """权重版本注册表（进程内，控制器侧权威状态的本地投影）。

    committed_version 只能通过 commit() 的 CAS 语义推进：
    提交目标必须是当前 committed+1，且 required_proofs 中的证明
    全部存在且为通过状态。
    """

    def __init__(
        self,
        job_uid: str,
        initial_version: int = 0,
        required_proofs: tuple[str, ...] = DEFAULT_REQUIRED_PROOFS,
    ):
        self.job_uid = job_uid
        self.required_proofs = tuple(required_proofs)
        self._lock = threading.Lock()
        self._committed = initial_version
        self._next_candidate = initial_version + 1
        self._states: dict[int, _VersionState] = {
            initial_version: _VersionState(initial_version, committed=True),
        }

    @property
    def committed_version(self) -> int:
        return self._committed

    def register_candidate(self, version: int) -> None:
        """登记一个候选版本。版本必须等于 committed+1。"""
        with self._lock:
            if version != self._committed + 1:
                raise VersionGateError(
                    "WRONG_VERSION",
                    f"candidate {version} != committed+1 ({self._committed + 1})",
                )
            if version not in self._states:
                self._states[version] = _VersionState(version, committed=False)
            self._next_candidate = version + 1

    def record_proof(self, version: int, proof: VersionProof) -> None:
        with self._lock:
            state = self._states.get(version)
            if state is None:
                raise VersionGateError("WRONG_VERSION", f"unknown version {version}")
            if state.committed:
                raise VersionGateError(
                    "WRONG_VERSION", f"version {version} already committed"
                )
            # 同名证明只保留最后一次结果。
            state.proofs = [p for p in state.proofs if p.name != proof.name]
            state.proofs.append(proof)

    def commit(self, version: int) -> int:
        """单一提交点。返回提交后的 committed_version（幂等：重复提交同版本返回现状）。"""
        with self._lock:
            state = self._states.get(version)
            if state is None:
                raise VersionGateError("WRONG_VERSION", f"unknown version {version}")
            if state.committed:
                # 发布回执丢失后重试：按已提交结果开门。
                if version != self._committed:
                    raise VersionGateError(
                        "WRONG_VERSION",
                        f"version {version} committed but not current ({self._committed})",
                    )
                return self._committed
            by_name = {p.name: p for p in state.proofs}
            missing = [
                name
                for name in self.required_proofs
                if name not in by_name or not by_name[name].ok
            ]
            if missing:
                raise VersionGateError(
                    "WRONG_VERSION",
                    f"version {version} not ready: missing proofs {missing}",
                )
            if version != self._committed + 1:
                raise VersionGateError(
                    "WRONG_VERSION",
                    f"CAS failed: committing {version} over committed {self._committed}",
                )
            self._committed = version
            state.committed = True
            return self._committed

    # -- 采样入口门禁 ----------------------------------------------------

    def can_sample(self, version: int, epoch: int, current_epoch: int) -> bool:
        """采样入口只接受已提交版本和当前 epoch。"""
        with self._lock:
            state = self._states.get(version)
            return bool(
                state is not None
                and state.committed
                and version == self._committed
                and epoch == current_epoch
            )

    def proofs(self, version: int) -> list[VersionProof]:
        with self._lock:
            state = self._states.get(version)
            return list(state.proofs) if state else []
