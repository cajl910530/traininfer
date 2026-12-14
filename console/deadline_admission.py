"""截止时间感知准入（P4-2）。

规划给出的完整公式：

    预计完成 = 当前时间 + 队列剩余执行时间 + 新任务预计耗时
              + 资源释放 + 文本恢复 + 安全余量

旧实现把「队列剩余执行时间」当成「排队位置 × 30 秒」，既不看任务实际时长，
也不看优先级和资源换手成本。这里把六项全部分解，并且**每一项都带来源**：
``measured``（历史实测）、``declared``（调用方显式给出）或 ``unknown``。

任何一项为 ``unknown`` 时不允许给出"能按时完成"的结论 —— 返回
``decision="defer"`` 且 ``blockedBy`` 指出缺什么。缺少证据时说"能"，是这个
平台过去最容易犯的错。
"""

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import run_time_predictor

#: Stage groups that make up a handoff, used for the two transfer costs.
RELEASE_STAGES = ("QUIESCE", "DRAIN", "RELEASE")
RECOVERY_STAGES = ("START", "VERIFY", "OPEN")

DEFAULT_SAFETY_MARGIN_SECONDS = 180.0


class AdmissionError(ValueError):
    pass


def _stage_percentile(events: List[Dict[str, Any]], stages, q: float = 0.95) -> Optional[Dict[str, Any]]:
    """P95 of the summed stage durations across completed operations."""
    operations: Dict[str, Dict[str, float]] = {}
    for event in events:
        phase = event.get("phase")
        if phase not in stages:
            continue
        duration = event.get("durationMs")
        if duration is None:
            continue
        op = event.get("operationId") or "unknown"
        operations.setdefault(op, {})[phase] = float(duration) / 1000.0

    if not operations:
        return None

    sums = []
    for stages_seen in operations.values():
        # Only operations that saw every stage give an honest total.
        if all(s in stages_seen for s in stages):
            sums.append(sum(stages_seen[s] for s in stages))
    if not sums:
        return None

    sums.sort()
    index = max(0, min(len(sums) - 1, int(round(q * (len(sums) - 1)))))
    return {"seconds": round(sums[index], 2), "samples": len(sums)}


def load_handoff_events(db_path) -> List[Dict[str, Any]]:
    if db_path is None:
        return []
    db_path = Path(db_path)
    if not db_path.exists():
        return []
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        try:
            rows = conn.execute("SELECT event_json FROM handoff_events ORDER BY seq").fetchall()
        except sqlite3.Error:
            return []
    events = []
    for row in rows:
        try:
            payload = json.loads(row["event_json"])
        except (TypeError, json.JSONDecodeError):
            continue
        events.append(payload)
    return events


def _pending_jobs(queue_db: Path, pool_id: str, priority: int) -> List[Dict[str, Any]]:
    """Queued jobs that will consume the GPU before this one."""
    queue_db = Path(queue_db)
    if not queue_db.exists():
        return []
    with sqlite3.connect(queue_db) as conn:
        conn.row_factory = sqlite3.Row
        if not conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='work_queue'"
        ).fetchone():
            return []
        rows = conn.execute(
            """
            SELECT work_id, work_type, payload, priority, submitted_at
            FROM work_queue
            WHERE pool_id = ? AND status IN ('queued', 'accepted', 'running')
            ORDER BY priority ASC, submitted_at ASC
            """,
            (pool_id,),
        ).fetchall()
    return [dict(row) for row in rows]


def estimate_completion(
    work_type: str,
    payload: Optional[Dict[str, Any]] = None,
    pool_id: str = "default",
    priority: int = 5,
    deadline_at: Optional[str] = None,
    queue_db: Optional[Path] = None,
    handoff_db: Optional[Path] = None,
    now: Optional[datetime] = None,
    safety_margin_seconds: float = DEFAULT_SAFETY_MARGIN_SECONDS,
    handoff_required: bool = True,
) -> Dict[str, Any]:
    """Break the deadline formula into auditable components."""
    now = now or datetime.now(timezone.utc)
    payload = payload or {}
    components: List[Dict[str, Any]] = []
    blocked_by: List[Dict[str, str]] = []

    # 1) 队列剩余执行时间：按前面每个任务的预测时长累加，不再用常数。
    queue_seconds = 0.0
    queue_unknown = 0
    ahead = _pending_jobs(queue_db, pool_id, priority) if queue_db else []
    for job in ahead:
        if (job.get("priority") or 5) > priority:
            continue
        prediction = run_time_predictor.predict(
            job["work_type"], run_time_predictor._parse_payload(job.get("payload")), queue_db
        )
        if prediction["status"] != "ok":
            queue_unknown += 1
            continue
        queue_seconds += prediction["p95Seconds"]
    if ahead and queue_unknown:
        components.append(
            {
                "name": "queueResidualSeconds",
                "seconds": round(queue_seconds, 2),
                "source": "measured_partial",
                "detail": f"{queue_unknown} 个排队任务缺少历史时长，未计入",
            }
        )
        blocked_by.append({"component": "queueResidualSeconds", "reason": f"{queue_unknown} 个排队任务无历史时长"})
    elif ahead:
        components.append(
            {
                "name": "queueResidualSeconds",
                "seconds": round(queue_seconds, 2),
                "source": "measured",
                "detail": f"{len(ahead)} 个排队任务，按各自历史 P95 累加",
            }
        )
    else:
        components.append(
            {"name": "queueResidualSeconds", "seconds": 0.0, "source": "measured", "detail": "队列为空"}
        )

    # 2) 新任务预计耗时
    prediction = run_time_predictor.predict(work_type, payload, queue_db)
    if prediction["status"] == "ok":
        components.append(
            {
                "name": "jobDurationSeconds",
                "seconds": prediction["p95Seconds"],
                "source": "measured",
                "detail": f"{prediction['sampleCount']} 个样本 · 分桶 {prediction.get('bucketLevel')}",
            }
        )
    else:
        components.append(
            {
                "name": "jobDurationSeconds",
                "seconds": None,
                "source": "unknown",
                "detail": prediction["message"],
            }
        )
        blocked_by.append({"component": "jobDurationSeconds", "reason": prediction["message"]})

    # 3) 资源释放 + 4) 文本恢复：来自交接事件真实阶段耗时
    release = recovery = None
    if handoff_required:
        events = load_handoff_events(handoff_db) if handoff_db else []
        release = _stage_percentile(events, RELEASE_STAGES)
        recovery = _stage_percentile(events, RECOVERY_STAGES)
        for name, value, label in (
            ("releaseSeconds", release, "资源释放"),
            ("recoverySeconds", recovery, "文本恢复"),
        ):
            if value:
                components.append(
                    {
                        "name": name,
                        "seconds": value["seconds"],
                        "source": "measured",
                        "detail": f"完成交接 {value['samples']} 次的 P95 阶段耗时之和（{label}）",
                    }
                )
            else:
                components.append(
                    {
                        "name": name,
                        "seconds": None,
                        "source": "unknown",
                        "detail": f"没有已完成交接的阶段耗时，无法估计{label}",
                    }
                )
                blocked_by.append({"component": name, "reason": f"缺少{label}的历史阶段耗时"})
    else:
        components.append(
            {"name": "releaseSeconds", "seconds": 0.0, "source": "declared", "detail": "本任务不需要交接"}
        )
        components.append(
            {"name": "recoverySeconds", "seconds": 0.0, "source": "declared", "detail": "本任务不需要交接"}
        )

    components.append(
        {
            "name": "safetyMarginSeconds",
            "seconds": float(safety_margin_seconds),
            "source": "declared",
            "detail": "调用方配置的安全余量",
        }
    )

    total = 0.0
    for component in components:
        if component["seconds"] is None:
            total = None
            continue
        if total is not None:
            total += component["seconds"]

    result: Dict[str, Any] = {
        "now": now.isoformat(),
        "workType": work_type,
        "poolId": pool_id,
        "priority": priority,
        "components": components,
        "estimatedCompletionSeconds": round(total, 2) if total is not None else None,
        "blockedBy": blocked_by,
        "source": "measured" if not blocked_by else "partial",
    }

    if total is None:
        result["estimatedCompletionAt"] = None
        result["decision"] = "defer"
        result["reason"] = "缺少关键耗时证据，不能承诺完成时间"
        return result

    completion = now + timedelta(seconds=total)
    result["estimatedCompletionAt"] = completion.isoformat()

    if not deadline_at:
        result["decision"] = "admit"
        result["reason"] = "未设截止时间，按估计耗时排入队列"
        return result

    try:
        deadline = datetime.fromisoformat(deadline_at.replace("Z", "+00:00"))
    except ValueError as exc:
        raise AdmissionError(f"deadline 格式非法：{deadline_at}") from exc

    slack = (deadline - completion).total_seconds()
    result["slackSeconds"] = round(slack, 2)
    if slack >= 0:
        result["decision"] = "admit"
        result["reason"] = f"预计提前 {slack:.0f}s 完成"
    elif blocked_by:
        result["decision"] = "defer"
        result["reason"] = f"预计超出 {abs(slack):.0f}s，且部分耗时缺少证据，不做乐观判断"
    else:
        result["decision"] = "reject"
        result["reason"] = f"预计超出截止时间 {abs(slack):.0f}s"
    return result
