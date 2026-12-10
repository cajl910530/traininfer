"""检查点存储与恢复。

- 每次快照绑定已完成训练步；保存模型、优化器、调度器、RNG、
  全局数据游标与拓扑。
- 以不可变对象写分片，生成每文件长度与 sha256 摘要。
- manifest 先写临时文件再原子改名发布；committed 标记以
  create-only 条件写推进（重复提交幂等）。恢复只读取已提交清单。
- 垃圾清理跳过活动 manifest 与正在写入的临时文件。
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import torch

SHARD_PREFIX = "shard-"
MANIFEST_NAME = "manifest.json"
MANIFEST_TMP = "manifest.json.tmp"
COMMITTED_MARKER = "committed"


class CheckpointError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class SnapshotResult:
    step: int
    shard_count: int
    total_bytes: int
    manifest_path: str
    duration_ms: float
    timed_out: bool = False


def _sha256_file(path: Path) -> tuple[str, int]:
    h = hashlib.sha256()
    size = 0
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
            size += len(chunk)
    return h.hexdigest(), size


def _atomic_write(path: Path, data: bytes) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class CheckpointStore:
    """文件系统检查点存储（共享持久存储的本地实现）。

    布局：
      {root}/{job_uid}/
        step-{N}/
          shard-*.pt        不可变分片
          manifest.json     原子发布的清单
          committed         条件写标记（create-only）
        latest.json         最近已提交步的指针（控制器提交后推进）
    """

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        # 活动快照：垃圾清理需跳过。
        self._active_steps: set[tuple[str, int]] = set()

    def _job_dir(self, job_uid: str) -> Path:
        d = self.root / job_uid
        d.mkdir(parents=True, exist_ok=True)
        return d

    # -- 快照 --------------------------------------------------------------

    def snapshot(
        self,
        *,
        job_uid: str,
        epoch: int,
        step: int,
        weight_version: int,
        data: dict,
        data_cursor: int,
        topology_digest: str,
        engine_id: str,
        deadline: str | None = None,
    ) -> SnapshotResult:
        """写快照：分片 → 校验 → 原子发布 manifest → 条件写 committed。

        data: 可包含 tensors（dict[str, Tensor]）与任意 JSON 可序列化
        元数据（优化器、调度器、RNG 字节、游标等）。
        """
        start = time.perf_counter()
        self._active_steps.add((job_uid, step))
        step_dir = self._job_dir(job_uid) / f"step-{step}"
        step_dir.mkdir(parents=True, exist_ok=True)
        shard_dir = step_dir / "shards"
        shard_dir.mkdir(exist_ok=True)

        shards: list[dict] = []
        total_bytes = 0
        try:
            tensors = data.get("tensors", {})
            for i, name in enumerate(sorted(tensors)):
                tensor = tensors[name]
                shard_file = shard_dir / f"{SHARD_PREFIX}{i:04d}-{name}.pt"
                torch.save(tensor.detach().cpu(), shard_file)
                digest, size = _sha256_file(shard_file)
                total_bytes += size
                shards.append(
                    {
                        "shard_id": f"model-{i:04d}",
                        "rank": "0",
                        "file_name": f"shards/{shard_file.name}",
                        "byte_size": size,
                        "sha256": digest,
                        "kind": "MODEL_WEIGHTS",
                        "canonical_name": name,
                    }
                )
            # 元数据分片（优化器/调度器/RNG/游标/拓扑）。
            meta = {k: v for k, v in data.items() if k != "tensors"}
            for j, (key, value) in enumerate(sorted(meta.items())):
                if isinstance(value, bytes):
                    blob = value
                    kind = "RNG_STATE"
                else:
                    blob = json.dumps(value, sort_keys=True).encode()
                    kind = _meta_kind(key)
                meta_file = shard_dir / f"{SHARD_PREFIX}meta-{j:02d}-{key}.json"
                _atomic_write(meta_file, blob)
                digest, size = _sha256_file(meta_file)
                total_bytes += size
                shards.append(
                    {
                        "shard_id": f"meta-{j:02d}",
                        "rank": "0",
                        "file_name": f"shards/{meta_file.name}",
                        "byte_size": size,
                        "sha256": digest,
                        "kind": kind,
                        "canonical_name": key,
                    }
                )

            manifest = {
                "job_uid": job_uid,
                "epoch": epoch,
                "step": step,
                "weight_version": weight_version,
                "created_at": _now_iso(),
                "shards": shards,
                "data_cursor": data_cursor,
                "topology_digest": topology_digest,
                "engine_id": engine_id,
                "manifest_hash": "",
                "committed": False,
            }
            manifest["manifest_hash"] = _manifest_hash(manifest)
            _atomic_write(
                step_dir / MANIFEST_NAME,
                json.dumps(manifest, sort_keys=True, indent=2).encode(),
            )

            # 条件写 committed 标记：create-only，重复提交幂等。
            marker = step_dir / COMMITTED_MARKER
            already = marker.exists()
            if not already:
                try:
                    fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                except FileExistsError:
                    already = True  # 并发竞争：对方已提交，按幂等处理。
                if not already:
                    with os.fdopen(fd, "w") as f:
                        f.write(_now_iso())
                    # 推进最新指针（仅当指针不存在或步号更小时）。
                    self._advance_latest(job_uid, step)
            duration_ms = (time.perf_counter() - start) * 1000.0
            return SnapshotResult(
                step=step,
                shard_count=len(shards),
                total_bytes=total_bytes,
                manifest_path=str(step_dir / MANIFEST_NAME),
                duration_ms=duration_ms,
                timed_out=False,
            )
        except Exception as e:  # noqa: BLE001 - 部分写入交给清理机制
            if _deadline_exceeded(deadline):
                self.recover_partial(job_uid, step)
                return SnapshotResult(
                    step=step,
                    shard_count=0,
                    total_bytes=0,
                    manifest_path="",
                    duration_ms=(time.perf_counter() - start) * 1000.0,
                    timed_out=True,
                )
            self.recover_partial(job_uid, step)
            raise CheckpointError("CHECKPOINT_INCOMPLETE", str(e)) from e
        finally:
            self._active_steps.discard((job_uid, step))

    def _advance_latest(self, job_uid: str, step: int) -> None:
        latest = self._job_dir(job_uid) / "latest.json"
        current = 0
        if latest.exists():
            try:
                current = int(json.loads(latest.read_text())["step"])
            except (ValueError, KeyError, json.JSONDecodeError):
                current = 0
        if step > current:
            _atomic_write(
                latest,
                json.dumps({"step": step, "updated_at": _now_iso()}).encode(),
            )

    # -- 恢复 --------------------------------------------------------------

    def list_committed(self, job_uid: str) -> list[int]:
        job_dir = self._job_dir(job_uid)
        steps = []
        for d in job_dir.glob("step-*"):
            if (d / COMMITTED_MARKER).exists() and (d / MANIFEST_NAME).exists():
                steps.append(int(d.name.removeprefix("step-")))
        return sorted(steps)

    def latest_committed(self, job_uid: str) -> int | None:
        steps = self.list_committed(job_uid)
        return steps[-1] if steps else None

    def restore(self, job_uid: str, step: int | None = None) -> dict:
        """只读取已提交清单；逐分片校验 sha256 后加载。"""
        if step is None:
            step = self.latest_committed(job_uid)
        if step is None:
            raise CheckpointError("CHECKPOINT_INCOMPLETE", "no committed snapshot")
        step_dir = self._job_dir(job_uid) / f"step-{step}"
        marker = step_dir / COMMITTED_MARKER
        manifest_file = step_dir / MANIFEST_NAME
        if not marker.exists() or not manifest_file.exists():
            raise CheckpointError("CHECKPOINT_INCOMPLETE", f"step {step} not committed")
        manifest = json.loads(manifest_file.read_text())
        if manifest["manifest_hash"] != _manifest_hash(
            {**manifest, "manifest_hash": ""}
        ):
            raise CheckpointError("CHECKPOINT_INCOMPLETE", "manifest hash mismatch")
        tensors: dict[str, torch.Tensor] = {}
        meta: dict = {}
        for shard in manifest["shards"]:
            path = step_dir / shard["file_name"]
            if not path.exists():
                raise CheckpointError(
                    "CHECKPOINT_INCOMPLETE", f"missing shard {shard['file_name']}"
                )
            digest, size = _sha256_file(path)
            if digest != shard["sha256"] or size != shard["byte_size"]:
                raise CheckpointError(
                    "CHECKPOINT_INCOMPLETE", f"shard corrupt: {shard['file_name']}"
                )
            if shard["kind"] == "MODEL_WEIGHTS":
                tensors[shard["canonical_name"]] = torch.load(path, weights_only=True)
            else:
                raw = path.read_bytes()
                if shard["kind"] == "RNG_STATE":
                    meta[shard["canonical_name"]] = raw
                else:
                    meta[shard["canonical_name"]] = json.loads(raw)
        return {
            "step": manifest["step"],
            "weight_version": manifest["weight_version"],
            "data_cursor": manifest["data_cursor"],
            "topology_digest": manifest["topology_digest"],
            "engine_id": manifest["engine_id"],
            "tensors": tensors,
            "meta": meta,
        }

    # -- 保留与清理 ----------------------------------------------------------

    def retain(
        self, job_uid: str, retention: int, active_steps: set[int] | None = None
    ) -> list[int]:
        """保留最近 retention 个已提交快照；跳过活动步。返回被删除步号。"""
        active = set(active_steps or ()) | {
            s for (j, s) in self._active_steps if j == job_uid
        }
        steps = self.list_committed(job_uid)
        keep = set(steps[-retention:]) if retention > 0 else set()
        deleted = []
        for step in steps:
            if step in keep or step in active:
                continue
            step_dir = self._job_dir(job_uid) / f"step-{step}"
            shutil.rmtree(step_dir, ignore_errors=True)
            deleted.append(step)
        return deleted

    def recover_partial(self, job_uid: str, step: int | None = None) -> int:
        """清理未提交/部分写入的快照目录。返回清理目录数。

        跳过：已 committed 的步、带 tmp 后缀的正在写入文件由
        下次原子写覆盖；本方法只删除无 committed 标记的 step 目录。
        """
        job_dir = self._job_dir(job_uid)
        candidates = (
            [job_dir / f"step-{step}"]
            if step is not None
            else list(job_dir.glob("step-*"))
        )
        removed = 0
        for d in candidates:
            if not d.exists():
                continue
            if (d / COMMITTED_MARKER).exists():
                continue
            if (job_uid, int(d.name.removeprefix("step-"))) in self._active_steps:
                continue
            shutil.rmtree(d, ignore_errors=True)
            removed += 1
        return removed


def _manifest_hash(manifest: dict) -> str:
    payload = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def _meta_kind(key: str) -> str:
    key = key.lower()
    if "rng" in key:
        return "RNG_STATE"
    if "optimizer" in key:
        return "OPTIMIZER_STATE"
    if "scheduler" in key or "lr" in key:
        return "LR_SCHEDULER"
    if "cursor" in key:
        return "DATA_CURSOR"
    if "topology" in key or "config" in key:
        return "TOPOLOGY"
    return "TOPOLOGY"


def _deadline_exceeded(deadline: str | None) -> bool:
    if not deadline:
        return False
    try:
        dt = datetime.fromisoformat(deadline)
    except ValueError:
        return False
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc) > dt
