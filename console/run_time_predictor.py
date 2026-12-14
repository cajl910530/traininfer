"""运行时长预测（P4-1）。

规划要求「按分辨率/帧数/步数/模型/精度/GPU 型号分桶，取历史 P95 起步」。
实现遵循三条硬规则：

1. **没有历史就明说没有**（``status="no_history"``、``p95=None``），绝不返回一
   个"每任务 30 秒"式的拍脑袋值。
2. 分桶样本不足时**逐级退化**并在结果里写明退化到哪一级，而不是悄悄混桶。
3. 只输出 P50/P95/样本数，不做点估计幻觉；回归模型要等样本足够（当前未启用，
   ``model="p95_bucket"``）。
"""

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

DEFAULT_MIN_SAMPLES = 3

#: Bucket dimensions, most specific first. Degradation drops one at a time.
BUCKET_FIELDS = ("gpuModel", "model", "precision", "resolution", "frames", "steps")

PAYLOAD_KEYS = {
    "resolution": ("resolution", "size", "wh"),
    "frames": ("frames", "num_frames", "length"),
    "steps": ("steps", "num_inference_steps", "num_steps"),
    "model": ("model", "modelName", "model_name", "checkpoint"),
    "precision": ("precision", "dtype"),
    "gpuModel": ("gpuModel", "gpu_model", "deviceModel"),
}


class PredictorError(ValueError):
    pass


def _percentile(values: Sequence[float], q: float) -> Optional[float]:
    data = sorted(v for v in values if v is not None)
    if not data:
        return None
    if len(data) == 1:
        return float(data[0])
    pos = q * (len(data) - 1)
    lower = int(pos)
    upper = min(lower + 1, len(data) - 1)
    weight = pos - lower
    return float(data[lower] * (1 - weight) + data[upper] * weight)


def _parse_payload(raw: Optional[str]) -> Dict[str, Any]:
    if not raw:
        return {}
    try:
        payload = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def extract_features(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Pull bucket dimensions out of a job payload, tolerating alias keys."""
    features: Dict[str, Any] = {}
    for field, aliases in PAYLOAD_KEYS.items():
        for alias in aliases:
            if alias in payload and payload[alias] not in (None, ""):
                features[field] = payload[alias]
                break
    resolution = features.get("resolution")
    if isinstance(resolution, (list, tuple)) and len(resolution) == 2:
        features["resolution"] = f"{resolution[0]}x{resolution[1]}"
    elif isinstance(resolution, dict) and {"width", "height"} <= set(resolution):
        features["resolution"] = f"{resolution['width']}x{resolution['height']}"
    return features


def load_completed_jobs(db_path: Path) -> List[Dict[str, Any]]:
    """Completed jobs with a usable duration, shortest first.

    Two sources are merged: ``work_queue`` rows that ran through the queue, and
    ``runtime_samples`` written directly (benchmark cells, one-off runs).
    """
    if db_path is None:
        return []
    db_path = Path(db_path)
    if not db_path.exists():
        return []

    jobs: List[Dict[str, Any]] = []
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        has_queue = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='work_queue'"
        ).fetchone()
        rows = (
            conn.execute(
                """
                SELECT work_id, work_type, payload, started_at, completed_at
                FROM work_queue
                WHERE status = 'completed'
                  AND started_at IS NOT NULL
                  AND completed_at IS NOT NULL
                """
            ).fetchall()
            if has_queue
            else []
        )
        for row in rows:
            try:
                start = datetime.fromisoformat(row["started_at"].replace("Z", "+00:00"))
                end = datetime.fromisoformat(row["completed_at"].replace("Z", "+00:00"))
            except (AttributeError, ValueError):
                continue
            seconds = (end - start).total_seconds()
            if seconds <= 0:
                continue
            jobs.append(
                {
                    "workId": row["work_id"],
                    "workType": row["work_type"],
                    "durationSeconds": seconds,
                    "features": extract_features(_parse_payload(row["payload"])),
                }
            )

        has_samples = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='runtime_samples'"
        ).fetchone()
        if has_samples:
            for row in conn.execute(
                "SELECT work_id, work_type, payload_json, duration_seconds FROM runtime_samples"
            ):
                seconds = float(row["duration_seconds"] or 0)
                if seconds <= 0:
                    continue
                jobs.append(
                    {
                        "workId": row["work_id"],
                        "workType": row["work_type"],
                        "durationSeconds": seconds,
                        "features": extract_features(_parse_payload(row["payload_json"])),
                    }
                )

    jobs.sort(key=lambda j: j["durationSeconds"])
    return jobs


def _bucket_ladder(target: Dict[str, Any], work_type: str) -> List[Tuple[str, Dict[str, Any]]]:
    """Buckets from most to least specific, skipping dimensions we lack."""
    ladder: List[Tuple[str, Dict[str, Any]]] = []
    known = [f for f in BUCKET_FIELDS if f in target]
    for drop in range(0, len(known) + 1):
        fields = known[: len(known) - drop]
        label = "exact" if drop == 0 else f"drop:{','.join(known[len(known) - drop:])}"
        bucket = {f: target[f] for f in fields}
        ladder.append((label, bucket))
    ladder.append(("work_type_only", {}))
    return ladder


def predict(
    work_type: str,
    payload: Optional[Dict[str, Any]] = None,
    queue_db: Optional[Path] = None,
    min_samples: int = DEFAULT_MIN_SAMPLES,
) -> Dict[str, Any]:
    """Predict a job's wall-clock duration.

    Returns ``status="no_history"`` when nothing can be said — callers must then
    refuse to compute a deadline instead of substituting a constant.
    """
    if min_samples < 1:
        raise PredictorError("min_samples 必须 >= 1")
    payload = payload or {}
    target = extract_features(payload)

    jobs = [j for j in load_completed_jobs(queue_db) if j["workType"] == work_type]
    if not jobs:
        return {
            "status": "no_history",
            "workType": work_type,
            "requestedBucket": target,
            "p50Seconds": None,
            "p95Seconds": None,
            "sampleCount": 0,
            "message": f"没有 {work_type} 类型的历史完成记录，无法给出运行时长；拒绝使用常数估算",
            "source": "measured",
        }

    for label, bucket in _bucket_ladder(target, work_type):
        matched = [
            j for j in jobs if all(j["features"].get(k) == v for k, v in bucket.items())
        ]
        if len(matched) < min_samples:
            continue
        durations = [j["durationSeconds"] for j in matched]
        return {
            "status": "ok",
            "workType": work_type,
            "requestedBucket": target,
            "matchedBucket": bucket,
            "bucketLevel": label,
            "degraded": label != "exact",
            "p50Seconds": round(_percentile(durations, 0.50) or 0.0, 2),
            "p95Seconds": round(_percentile(durations, 0.95) or 0.0, 2),
            "meanSeconds": round(sum(durations) / len(durations), 2),
            "sampleCount": len(matched),
            "model": "p95_bucket",
            "confidence": _confidence(len(matched), label),
            "source": "measured",
        }

    return {
        "status": "insufficient_samples",
        "workType": work_type,
        "requestedBucket": target,
        "p50Seconds": None,
        "p95Seconds": None,
        "sampleCount": len(jobs),
        "message": (
            f"仅有 {len(jobs)} 条 {work_type} 历史记录，且没有任何分桶达到 "
            f"{min_samples} 条样本，不足以给出 P95"
        ),
        "source": "measured",
    }


def _confidence(samples: int, bucket_level: str) -> float:
    base = min(1.0, samples / 20.0)
    if bucket_level != "exact":
        base *= 0.7
    if bucket_level == "work_type_only":
        base *= 0.6
    return round(max(0.05, base), 3)


def record_runtime_sample(
    work_id: str,
    work_type: str,
    payload: Dict[str, Any],
    duration_seconds: float,
    queue_db: Path,
) -> None:
    """Store an observed duration into the dedicated sample table.

    Jobs completed through ``work_queue`` are already visible, but ad-hoc runs
    (e.g. benchmark cells) need a place to land without faking a queue entry.
    """
    if duration_seconds <= 0:
        raise PredictorError("duration_seconds 必须为正")
    db_path = Path(queue_db)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS runtime_samples (
                sample_id TEXT PRIMARY KEY,
                work_id TEXT,
                work_type TEXT NOT NULL,
                payload_json TEXT,
                duration_seconds REAL NOT NULL,
                recorded_at TEXT NOT NULL,
                source TEXT NOT NULL DEFAULT 'measured'
            )
            """
        )
        conn.execute(
            """
            INSERT OR REPLACE INTO runtime_samples
            (sample_id, work_id, work_type, payload_json, duration_seconds, recorded_at, source)
            VALUES (?, ?, ?, ?, ?, ?, 'measured')
            """,
            (
                f"rt-{work_id}",
                work_id,
                work_type,
                json.dumps(payload, ensure_ascii=False, sort_keys=True),
                float(duration_seconds),
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        conn.commit()
