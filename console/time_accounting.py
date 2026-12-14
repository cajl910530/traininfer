#!/usr/bin/env python3
"""GPU time accounting — the four-way daily split behind every revenue claim.

The platform's whole value proposition is "one card, two workloads, less idle
time".  That claim is only credible if the time split is measured rather than
assumed, so this module:

* attributes every sample interval to an owner (``text`` / ``video`` /
  ``train`` / ``transition`` / ``idle`` / ``unknown``) using the *sampler's*
  evidence-based owner, never a schedule;
* caps each interval at ``MAX_GAP_SECONDS`` so one stale sample cannot claim
  hours of GPU time;
* cross-checks the transition time measured from telemetry against the phase
  durations recorded by the handoff state machine, and reports the divergence
  instead of hiding it;
* keeps ``unknown`` as a first-class bucket.  Time that cannot be attributed
  is reported as unattributable — it is never quietly folded into "idle",
  because idle hours are what the savings story is built on.

Nothing here invents data: with no samples the result is ``status =
"no_samples"`` and every hour figure is ``null``.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from _timeutil import utc_now

# A gap longer than this is treated as missing coverage, not as ownership.
MAX_GAP_SECONDS = 300

RUNNING_OWNERS = ("text", "video", "train")

ACTIVE_HANDOFF_PHASES = {
    "PREFLIGHT",
    "QUIESCE",
    "DRAIN",
    "RELEASE",
    "START",
    "VERIFY",
    "OPEN",
}


class TimeAccountingError(RuntimeError):
    """Raised when the accounting inputs cannot be read."""


def _parse_ts(value: str) -> Optional[datetime]:
    if not value:
        return None
    text = str(value).replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def day_window(day: str) -> tuple[str, str]:
    """UTC window ``[day 00:00:00Z, day+1 00:00:00Z)`` as ISO strings."""
    start = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    return start.isoformat().replace("+00:00", "Z"), end.isoformat().replace("+00:00", "Z")


def _empty_hours() -> Dict[str, float]:
    return {
        "text": 0.0,
        "video": 0.0,
        "train": 0.0,
        "transition": 0.0,
        "idle": 0.0,
        "unknown": 0.0,
    }


def read_samples(
    db_path: Path, start: str, end: str, pool_id: Optional[str] = None
) -> List[Dict[str, Any]]:
    if not Path(db_path).exists():
        return []
    with sqlite3.connect(str(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT device_uuid, sample_at, owner, quality, busy_pct, power_w,
                   metadata_json
            FROM device_samples
            WHERE sample_at >= ? AND sample_at < ?
            ORDER BY sample_at ASC
            """,
            (start, end),
        ).fetchall()

    samples: List[Dict[str, Any]] = []
    for row in rows:
        metadata = {}
        raw = row["metadata_json"]
        if raw:
            try:
                metadata = json.loads(raw)
            except (TypeError, ValueError):
                metadata = {}
        if pool_id and metadata.get("poolId") not in (None, pool_id):
            continue
        samples.append(
            {
                "deviceUuid": row["device_uuid"],
                "sampleAt": row["sample_at"],
                "owner": row["owner"] or "unknown",
                "quality": row["quality"],
                "busyPct": row["busy_pct"],
                "powerW": row["power_w"],
                "metadata": metadata,
            }
        )
    return samples


def read_handoff_phase_durations(
    db_path: Path, start: str, end: str, pool_id: Optional[str] = None
) -> Dict[str, Any]:
    """Sum phase durations recorded by the state machine inside the window."""
    if not Path(db_path).exists():
        return {"available": False, "reason": "handoff_executor.db 不存在", "totalSeconds": None}

    try:
        with sqlite3.connect(str(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT event_json FROM handoff_events ORDER BY created_at ASC"
            ).fetchall()
    except sqlite3.Error as exc:
        return {"available": False, "reason": f"事件表读取失败: {exc}", "totalSeconds": None}

    total_ms = 0
    per_phase: Dict[str, int] = {}
    counted = 0
    for row in rows:
        try:
            event = json.loads(row["event_json"])
        except (TypeError, ValueError):
            continue
        if pool_id and event.get("poolId") not in (None, pool_id):
            continue
        at = _parse_ts(event.get("at", ""))
        window_start = _parse_ts(start)
        window_end = _parse_ts(end)
        if not at or not window_start or not window_end:
            continue
        if not (window_start <= at < window_end):
            continue
        duration = event.get("durationMs")
        if duration is None:
            continue
        phase = event.get("phase", "UNKNOWN")
        per_phase[phase] = per_phase.get(phase, 0) + int(duration)
        total_ms += int(duration)
        counted += 1

    return {
        "available": True,
        "eventsWithDuration": counted,
        "totalSeconds": round(total_ms / 1000.0, 3),
        "perPhaseSeconds": {k: round(v / 1000.0, 3) for k, v in sorted(per_phase.items())},
    }


def attribute_intervals(samples: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Turn ordered samples into per-owner seconds, capping long gaps."""
    seconds = _empty_hours()
    unknown_reasons: Dict[str, float] = {}
    gaps_over_cap = 0
    attributed = 0.0
    quality_counts: Dict[str, int] = {}

    parsed: List[tuple[datetime, Dict[str, Any]]] = []
    for sample in samples:
        at = _parse_ts(sample["sampleAt"])
        if at is None:
            continue
        parsed.append((at, sample))
    parsed.sort(key=lambda item: item[0])

    for index, (at, sample) in enumerate(parsed):
        quality_counts[sample["quality"]] = quality_counts.get(sample["quality"], 0) + 1
        if index + 1 >= len(parsed):
            break
        next_at = parsed[index + 1][0]
        delta = (next_at - at).total_seconds()
        if delta <= 0:
            continue
        if delta > MAX_GAP_SECONDS:
            gaps_over_cap += 1
            delta = MAX_GAP_SECONDS
        owner = sample["owner"] if sample["owner"] in seconds else "unknown"
        seconds[owner] += delta
        attributed += delta
        if owner == "unknown":
            reason = sample["metadata"].get("ownerReason", "未记录原因")
            unknown_reasons[reason] = unknown_reasons.get(reason, 0.0) + delta

    return {
        "seconds": seconds,
        "attributedSeconds": attributed,
        "gapsOverCap": gaps_over_cap,
        "qualityCounts": quality_counts,
        "unknownReasons": unknown_reasons,
        "sampleCount": len(parsed),
    }


def timeline(
    day: str,
    data_dir: Path,
    pool_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Owner segments for one day — the input of the 24h schedule timeline.

    Segments come from telemetry, so the timeline shows what actually owned the
    GPU, which is the only honest way to compare it against the plan.
    """
    data_dir = Path(data_dir)
    start, end = day_window(day)
    try:
        samples = read_samples(data_dir / "device_sampler.db", start, end, pool_id)
        read_status = "ok"
    except sqlite3.Error as exc:
        return {"day": day, "status": "read_failed", "error": str(exc), "segments": []}

    if not samples:
        return {
            "day": day,
            "window": {"start": start, "end": end},
            "poolId": pool_id,
            "status": "no_samples",
            "segments": [],
            "source": "measured",
        }

    parsed = []
    for sample in samples:
        at = _parse_ts(sample["sampleAt"])
        if at is not None:
            parsed.append((at, sample))
    parsed.sort(key=lambda item: item[0])

    segments: List[Dict[str, Any]] = []
    for index, (at, sample) in enumerate(parsed):
        if index + 1 >= len(parsed):
            break
        next_at = parsed[index + 1][0]
        delta = (next_at - at).total_seconds()
        if delta <= 0:
            continue
        capped = delta > MAX_GAP_SECONDS
        if capped:
            delta = MAX_GAP_SECONDS
        segments.append(
            {
                "start": at.isoformat().replace("+00:00", "Z"),
                "end": (at + timedelta(seconds=delta)).isoformat().replace("+00:00", "Z"),
                "owner": sample["owner"] if sample["owner"] in _empty_hours() else "unknown",
                "durationSeconds": round(delta, 3),
                "capped": capped,
                "reason": sample["metadata"].get("ownerReason"),
            }
        )

    return {
        "day": day,
        "window": {"start": start, "end": end},
        "poolId": pool_id,
        "status": read_status,
        "segments": segments,
        "sampleCount": len(parsed),
        "maxGapSeconds": MAX_GAP_SECONDS,
        "source": "measured",
    }


def daily_breakdown(
    day: str,
    data_dir: Path,
    pool_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Four-way time split for one UTC day, with an explicit honesty contract."""
    data_dir = Path(data_dir)
    start, end = day_window(day)

    device_db = data_dir / "device_sampler.db"
    handoff_db = data_dir / "handoff_executor.db"

    try:
        samples = read_samples(device_db, start, end, pool_id)
        read_status = "ok"
    except sqlite3.Error as exc:
        return {
            "day": day,
            "window": {"start": start, "end": end},
            "poolId": pool_id,
            "status": "read_failed",
            "error": str(exc),
            "hours": None,
        }

    if not samples:
        return {
            "day": day,
            "window": {"start": start, "end": end},
            "poolId": pool_id,
            "status": "no_samples",
            "message": "该日无采样记录；请确认 scripts/collect/gpu_sampler.py 已在 GPU 节点运行",
            "hours": None,
            "sampleCount": 0,
            "handoffPhases": read_handoff_phase_durations(handoff_db, start, end, pool_id),
        }

    attribution = attribute_intervals(samples)
    seconds = attribution["seconds"]
    total = attribution["attributedSeconds"]

    hours = {owner: round(value / 3600.0, 4) for owner, value in seconds.items()}
    running = sum(seconds[owner] for owner in RUNNING_OWNERS)

    handoff = read_handoff_phase_durations(handoff_db, start, end, pool_id)
    transition_from_events = handoff.get("totalSeconds")
    divergence = None
    if transition_from_events is not None:
        divergence = round(seconds["transition"] - transition_from_events, 3)

    window_seconds = (
        (_parse_ts(end) - _parse_ts(start)).total_seconds() if _parse_ts(end) and _parse_ts(start) else 0
    )
    coverage = (total / window_seconds * 100.0) if window_seconds else 0.0

    return {
        "day": day,
        "window": {"start": start, "end": end},
        "poolId": pool_id,
        "status": "ok",
        "sampleCount": attribution["sampleCount"],
        "qualityCounts": attribution["qualityCounts"],
        "hours": hours,
        "classes": {
            "running": round(running / 3600.0, 4),
            "switching": hours["transition"],
            "idle": hours["idle"],
            "unattributable": hours["unknown"],
        },
        "coveragePct": round(min(coverage, 100.0), 2),
        "gapsOverCap": attribution["gapsOverCap"],
        "maxGapSeconds": MAX_GAP_SECONDS,
        "unknownReasons": {
            reason: round(value / 3600.0, 4)
            for reason, value in attribution["unknownReasons"].items()
        },
        "handoffPhases": handoff,
        "transitionDivergenceSeconds": divergence,
        "source": "measured",
        "generatedAt": utc_now().isoformat() + "Z",
    }
