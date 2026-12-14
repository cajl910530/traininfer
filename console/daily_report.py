#!/usr/bin/env python3
"""Daily GPU-reuse report.

This is the deliverable the whole project is supposed to produce: "one card
served both workloads, here is the measured time split, here is what it cost,
here is what it saved".  The rules it follows:

* **Time comes from telemetry** (:mod:`time_accounting`), never from the
  schedule.  If the sampler did not run, the report says so.
* **Cost comes from the cost calculator**, which is fed with measured card
  hours.  No card hours, no cost.
* **Revenue is ``null`` unless a measured business source exists.**  Cost is
  not revenue, and an assumed revenue split is worse than no number.
* **Savings are ``null`` unless a baseline is configured or measured.**  The
  comparison "tidal vs dedicated" depends on how many cards the dedicated
  deployment would have reserved and for how long — that is an assumption, and
  it is reported as ``source='estimated'`` with the assumption attached.  A
  measured exclusive-deployment baseline (P2-4) overrides it when present.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any, Dict, List, Optional

import time_accounting
from _timeutil import utc_now

TERMINAL_PHASES = {"SUCCEEDED", "FAILED", "ROLLED_BACK", "CANCELLED", "BLOCKED"}


@dataclass
class BaselineAssumption:
    """How the dedicated deployment is assumed to be provisioned.

    ``cards`` is how many cards the non-tidal deployment would reserve;
    ``window_hours`` is how long each of them is reserved per day.  Both are
    assumptions — that is exactly why the resulting figure is labelled
    ``estimated``.
    """

    cards: int
    window_hours: float
    note: str = ""

    def card_hours(self) -> float:
        return float(self.cards) * float(self.window_hours)


def read_handoff_stats(
    db_path: Path, start: str, end: str, pool_id: Optional[str] = None
) -> Dict[str, Any]:
    """Handoff counts and outcomes for the window, straight from the state machine."""
    if not Path(db_path).exists():
        return {"available": False, "reason": "handoff_executor.db 不存在"}

    try:
        with sqlite3.connect(str(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT operation_id, pool_id, phase, outcome, started_at, finished_at,"
                " last_error, target FROM handoff_operations"
            ).fetchall()
    except sqlite3.Error as exc:
        return {"available": False, "reason": f"操作表读取失败: {exc}"}

    window_start = time_accounting._parse_ts(start)
    window_end = time_accounting._parse_ts(end)

    counts = {"total": 0, "succeeded": 0, "failed": 0, "blocked": 0, "inFlight": 0}
    operations: List[Dict[str, Any]] = []
    for row in rows:
        if pool_id and row["pool_id"] != pool_id:
            continue
        started = time_accounting._parse_ts(row["started_at"])
        if not started or not window_start or not window_end:
            continue
        if not (window_start <= started < window_end):
            continue
        phase = row["phase"]
        counts["total"] += 1
        if phase == "SUCCEEDED":
            counts["succeeded"] += 1
        elif phase == "BLOCKED":
            counts["blocked"] += 1
        elif phase in {"FAILED", "ROLLED_BACK", "CANCELLED"}:
            counts["failed"] += 1
        else:
            counts["inFlight"] += 1
        operations.append(
            {
                "operationId": row["operation_id"],
                "phase": phase,
                "outcome": row["outcome"],
                "target": row["target"],
                "startedAt": row["started_at"],
                "finishedAt": row["finished_at"],
                "lastError": row["last_error"],
            }
        )

    return {"available": True, "counts": counts, "operations": operations}


def read_measured_revenue(db_path: Path, day: str) -> Dict[str, Any]:
    """Measured revenue for the day, or an explicit statement that there is none."""
    if not Path(db_path).exists():
        return {"value": None, "status": "no_business_source", "source": None}
    try:
        import profiling_store

        rows = profiling_store.read_revenue_series(db_path)
    except Exception as exc:  # noqa: BLE001
        return {"value": None, "status": "read_failed", "error": str(exc), "source": None}

    for row in rows:
        if row.get("date") != day:
            continue
        if row.get("source") != "measured":
            return {
                "value": None,
                "status": "non_measured_rows_only",
                "source": row.get("source"),
            }
        return {
            "value": row.get("total_revenue"),
            "status": "ok",
            "source": "measured",
            "requestsCount": row.get("requests_count"),
        }
    return {"value": None, "status": "no_business_source", "source": None}


def _card_cost(card_hours: float, data_dir: Path) -> Dict[str, Any]:
    """Cost for ``card_hours`` using the active pricing config, if there is one."""
    try:
        import cost_calculator

        calculator = cost_calculator.get_cost_calculator(str(Path(data_dir) / "cost_calculator.db"))
        pricing = calculator.get_active_pricing_config()
    except Exception as exc:  # noqa: BLE001
        return {"value": None, "status": "read_failed", "error": str(exc), "source": None}
    if pricing is None:
        return {
            "value": None,
            "status": "no_pricing_config",
            "source": None,
            "message": "未配置卡时单价，无法计算成本；请在成本模块中保存 PricingConfig",
        }
    return {
        "value": round(pricing.calculate_card_cost(card_hours), 2),
        "status": "ok",
        "source": "measured",
        "currency": pricing.currency,
        "cardHourRate": pricing.card_hour_rate,
    }


def read_sla(db_path: Path, start: str, end: str) -> Dict[str, Any]:
    """Text SLA from measured business metrics — null when nothing was sampled.

    SLA used to be a permanent ``null`` because there was no source.  Now there
    is one (:mod:`scripts.collect.business_sampler`), so the value appears only
    when rows actually exist in the window; otherwise the reason is stated.
    """
    if not Path(db_path).exists():
        return {"value": None, "status": "no_business_source", "source": None}

    try:
        import profiling_store

        rows = profiling_store.read_service_metrics(db_path, limit=5000)
    except Exception as exc:  # noqa: BLE001
        return {"value": None, "status": "read_failed", "error": str(exc), "source": None}

    window_start = time_accounting._parse_ts(start)
    window_end = time_accounting._parse_ts(end)
    in_window = []
    for row in rows:
        at = time_accounting._parse_ts(row.get("measured_at", ""))
        if at and window_start and window_end and window_start <= at < window_end:
            in_window.append(row)

    text_rows = [row for row in in_window if row.get("workload") == "text"]
    if not text_rows:
        return {
            "value": None,
            "status": "no_business_source",
            "source": None,
            "message": "该窗口无业务侧采样；请运行 scripts/collect/business_sampler.py 接入 vLLM /metrics",
        }

    ttft = [row["ttft_p95_ms"] for row in text_rows if row.get("ttft_p95_ms") is not None]
    tpot = [row["tpot_p95_ms"] for row in text_rows if row.get("tpot_p95_ms") is not None]
    requests = [row["requests_total"] for row in text_rows if row.get("requests_total") is not None]
    errors = [row["errors_total"] for row in text_rows if row.get("errors_total") is not None]

    total_requests = max(requests) if requests else None
    total_errors = max(errors) if errors else None
    error_rate = None
    if total_requests and total_errors is not None and total_requests > 0:
        error_rate = round(total_errors / total_requests * 100.0, 3)

    return {
        "value": {
            "ttftP95Ms": max(ttft) if ttft else None,
            "tpotP95Ms": max(tpot) if tpot else None,
            "requestsTotal": total_requests,
            "errorsTotal": total_errors,
            "errorRatePct": error_rate,
            "samples": len(text_rows),
        },
        "status": "ok",
        "source": "measured",
        "note": "多项取窗口内最大值；这是实测口径，未做目标值判定",
    }


def read_baseline_comparison(db_path: Path, day: str) -> Dict[str, Any]:
    """Measured exclusive-vs-tidal comparison from ``card_comparison``.

    Both sides must be measured to produce a delta; with only one side present
    the report says which one is missing instead of comparing against a guess.
    """
    if not Path(db_path).exists():
        return {"status": "no_measurements", "rows": [], "deltas": []}
    try:
        with sqlite3.connect(str(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            rows = [
                dict(row)
                for row in conn.execute(
                    "SELECT mode, gpu_count, throughput, avg_latency, p95_latency, power_w,"
                    " test_date, model_name, source FROM card_comparison WHERE test_date = ?"
                    " ORDER BY id ASC",
                    (day,),
                )
            ]
    except sqlite3.Error as exc:
        return {"status": "read_failed", "error": str(exc), "rows": [], "deltas": []}

    if not rows:
        return {
            "status": "no_measurements",
            "rows": [],
            "deltas": [],
            "message": "该日没有实测基线；请运行 scripts/collect/exclusive_baseline.py",
        }

    by_kind: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for row in rows:
        mode = str(row["mode"])
        kind = mode.split("-")[-1]
        side = mode.split("-")[0]
        by_kind.setdefault(kind, {})[side] = row

    deltas: List[Dict[str, Any]] = []
    for kind, sides in by_kind.items():
        exclusive = sides.get("exclusive")
        tidal = sides.get("tidal")
        if not exclusive or not tidal:
            deltas.append(
                {
                    "kind": kind,
                    "status": "incomplete",
                    "missing": "tidal" if exclusive else "exclusive",
                }
            )
            continue
        throughput_delta = None
        if exclusive.get("throughput") and tidal.get("throughput"):
            throughput_delta = round(
                (tidal["throughput"] - exclusive["throughput"]) / exclusive["throughput"] * 100.0, 2
            )
        latency_delta = None
        if exclusive.get("avg_latency") and tidal.get("avg_latency"):
            latency_delta = round(
                (tidal["avg_latency"] - exclusive["avg_latency"]) / exclusive["avg_latency"] * 100.0, 2
            )
        deltas.append(
            {
                "kind": kind,
                "status": "ok",
                "source": "measured",
                "throughputChangePct": throughput_delta,
                "avgLatencyChangePct": latency_delta,
                "note": "以独占为基准；负数表示共享后变差",
            }
        )

    return {"status": "ok", "rows": rows, "deltas": deltas}


def build_daily_report(
    day: str,
    data_dir: Path,
    pool_id: Optional[str] = None,
    baseline: Optional[BaselineAssumption] = None,
) -> Dict[str, Any]:
    data_dir = Path(data_dir)
    start, end = time_accounting.day_window(day)

    accounting = time_accounting.daily_breakdown(day, data_dir, pool_id)
    handoffs = read_handoff_stats(data_dir / "handoff_executor.db", start, end, pool_id)
    revenue = read_measured_revenue(data_dir / "profiling.db", day)

    window_hours = 24.0
    measured = accounting.get("status") == "ok"

    # A card is paid for the whole window regardless of how it was used.
    tidal_card_hours = window_hours if measured else None

    cost: Dict[str, Any] = {"value": None, "status": "no_card_hours", "source": None}
    if measured:
        cost = _card_cost(tidal_card_hours, data_dir)

    savings: Dict[str, Any]
    if not measured:
        savings = {"value": None, "status": "no_measurements", "source": None}
    elif baseline is None:
        savings = {
            "value": None,
            "status": "baseline_not_configured",
            "source": None,
            "message": "未提供独占部署基线假设，无法计算节省；请配置 BaselineAssumption 或完成独占实测基线",
        }
    else:
        dedicated_hours = baseline.card_hours()
        saved_hours = dedicated_hours - tidal_card_hours
        saved_cost = _card_cost(saved_hours, data_dir)
        savings = {
            "value": saved_cost.get("value"),
            "status": saved_cost.get("status"),
            "source": "estimated",
            "savedCardHours": round(saved_hours, 4),
            "dedicatedCardHours": round(dedicated_hours, 4),
            "tidalCardHours": tidal_card_hours,
            "assumption": asdict(baseline),
            "currency": saved_cost.get("currency"),
        }

    return {
        "day": day,
        "window": {"start": start, "end": end},
        "poolId": pool_id,
        "generatedAt": utc_now().isoformat() + "Z",
        "status": accounting.get("status"),
        "timeAccounting": accounting,
        "handoffs": handoffs,
        "cost": cost,
        "revenue": revenue,
        "savings": savings,
        "sla": read_sla(data_dir / "profiling.db", start, end),
        "baselineComparison": read_baseline_comparison(data_dir / "profiling.db", day),
    }
