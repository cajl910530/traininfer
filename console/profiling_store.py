#!/usr/bin/env python3
"""Measured-data store for benchmark / revenue / GPU / training tables.

Why this module exists
----------------------
Historically the console shipped a set of "legacy" endpoints
(``/api/benchmark/results``, ``/api/revenue/data``, ``/api/gpu/usage``,
``/api/training/jobs``) that read ``console/data/profiling.db`` and fell back to
hard-coded numbers when the database was missing.  That database was populated
by ``init_profiling_db.py`` using ``random`` — so the UI rendered fabricated
values that looked like real measurements.

This module makes three guarantees:

1. **Single authoritative location** — every table lives in the console
   ``--data`` directory (``profiling.db``), next to the v2 module databases.
2. **No fallback numbers** — readers return empty lists; the HTTP layer reports
   ``status`` so the UI can distinguish "nothing recorded" from "read failed".
3. **Every row carries ``source``** — ``measured`` / ``estimated`` / ``demo``.
   The front-end renders ``demo`` rows with a visible watermark and refuses to
   treat them as measurements.

Demo rows are only ever written by an explicit call to :func:`seed_demo`
(``init_profiling_db.py --demo``); nothing in the request path can create them.
"""

from __future__ import annotations

import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

SOURCE_MEASURED = "measured"
SOURCE_ESTIMATED = "estimated"
SOURCE_DEMO = "demo"
VALID_SOURCES = (SOURCE_MEASURED, SOURCE_ESTIMATED, SOURCE_DEMO)

#: Tables owned by this module, with the columns that must exist for reads.
_TABLES = (
    "engine_comparison",
    "card_comparison",
    "revenue_data",
    "gpu_usage",
    "training_jobs",
    "service_metrics",
    "perf_runs",
    "device_capabilities",
)

_SCHEMA = {
    "engine_comparison": """
        CREATE TABLE IF NOT EXISTS engine_comparison (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            engine_name TEXT NOT NULL,
            throughput REAL,
            avg_latency REAL,
            p95_latency REAL,
            p99_latency REAL,
            memory_gb REAL,
            cost_value REAL,
            rating INTEGER,
            test_date TEXT NOT NULL,
            model_name TEXT,
            gpu_model TEXT,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
    "card_comparison": """
        CREATE TABLE IF NOT EXISTS card_comparison (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mode TEXT NOT NULL,
            gpu_count INTEGER,
            throughput REAL,
            avg_latency REAL,
            p95_latency REAL,
            memory_gb REAL,
            power_w REAL,
            cost_efficiency REAL,
            test_date TEXT NOT NULL,
            model_name TEXT,
            gpu_model TEXT,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
    "revenue_data": """
        CREATE TABLE IF NOT EXISTS revenue_data (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date TEXT NOT NULL UNIQUE,
            total_revenue REAL,
            inference_revenue REAL,
            training_revenue REAL,
            total_cost REAL,
            gpu_cost REAL,
            storage_cost REAL,
            network_cost REAL,
            profit REAL,
            gpu_hours REAL,
            requests_count INTEGER,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
    "gpu_usage": """
        CREATE TABLE IF NOT EXISTS gpu_usage (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT NOT NULL,
            gpu_id TEXT NOT NULL,
            gpu_model TEXT,
            utilization REAL,
            memory_used_gb REAL,
            memory_total_gb REAL,
            temperature REAL,
            power_w REAL,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
    "training_jobs": """
        CREATE TABLE IF NOT EXISTS training_jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_name TEXT NOT NULL,
            status TEXT NOT NULL,
            progress REAL,
            current_step INTEGER,
            total_steps INTEGER,
            loss REAL,
            reward REAL,
            entropy REAL,
            learning_rate REAL,
            start_time TEXT,
            end_time TEXT,
            model_name TEXT,
            base_model TEXT,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
    "service_metrics": """
        CREATE TABLE IF NOT EXISTS service_metrics (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            measured_at TEXT NOT NULL,
            workload TEXT NOT NULL,
            endpoint TEXT,
            model TEXT,
            requests_total INTEGER,
            errors_total INTEGER,
            ttft_p95_ms REAL,
            tpot_p95_ms REAL,
            goodput_rps REAL,
            window_seconds REAL,
            raw_json TEXT,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
    "perf_runs": """
        CREATE TABLE IF NOT EXISTS perf_runs (
            run_id TEXT PRIMARY KEY,
            workload TEXT NOT NULL,
            model TEXT,
            precision TEXT,
            engine TEXT,
            engine_version TEXT,
            device_model TEXT,
            device_uuid TEXT,
            gpu_count INTEGER,
            concurrency INTEGER NOT NULL,
            request_set_id TEXT NOT NULL,
            request_set_hash TEXT NOT NULL,
            fingerprint_hash TEXT,
            fingerprint_json TEXT,
            slo_json TEXT,
            throughput_rps REAL,
            output_tokens_per_second REAL,
            goodput_rps REAL,
            goodput_tokens_per_second REAL,
            slo_attainment REAL,
            error_rate_pct REAL,
            queue_p95_ms REAL,
            ttft_p50_ms REAL,
            ttft_p95_ms REAL,
            ttft_p99_ms REAL,
            tpot_p50_ms REAL,
            tpot_p95_ms REAL,
            request_count INTEGER,
            error_count INTEGER,
            output_tokens_total INTEGER,
            wall_seconds REAL,
            cost_cny REAL,
            cost_per_million_good_tokens REAL,
            started_at TEXT,
            source TEXT NOT NULL DEFAULT 'measured',
            notes TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
    "device_capabilities": """
        CREATE TABLE IF NOT EXISTS device_capabilities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            adapter_id TEXT NOT NULL,
            vendor TEXT,
            device_model TEXT,
            node TEXT,
            model TEXT,
            status TEXT NOT NULL,
            checks_json TEXT,
            perf_measured INTEGER NOT NULL DEFAULT 0,
            recorded_at TEXT,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
    "startup_profiles": """
        CREATE TABLE IF NOT EXISTS startup_profiles (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            measured_at TEXT NOT NULL,
            workload TEXT NOT NULL,
            arm TEXT NOT NULL,
            model TEXT,
            cache_state TEXT,
            scale_to_zero_seconds REAL,
            ready_seconds REAL,
            ready_to_first_success_seconds REAL,
            cold_total_seconds REAL,
            first_request_ms REAL,
            pre_first_success_failures INTEGER,
            warm_p50_ms REAL,
            warm_p95_ms REAL,
            cold_to_warm_ratio REAL,
            profile_json TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
    """,
}


class ProfilingStoreError(Exception):
    """Raised when the profiling store cannot be read or written."""


def default_db_path() -> Path:
    """Resolve the authoritative profiling database path.

    ``TRAININFER_DATA_DIR`` is set by ``server.py`` to the ``--data`` directory;
    standalone tools fall back to ``data/`` under the current working directory.
    """
    data_dir = Path(os.environ.get("TRAININFER_DATA_DIR", "data"))
    return data_dir / "profiling.db"


def _connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    return conn


def _relax_card_comparison_memory(conn: sqlite3.Connection) -> None:
    """Make ``card_comparison.memory_gb`` nullable.

    A benchmark that ran without a GPU sampler has no measured memory figure.
    The old ``NOT NULL`` forced callers to either drop the whole measurement or
    invent ``0.0`` — inventing was the wrong answer, so the column is relaxed and
    a missing value stays ``NULL``.
    """
    columns = {row["name"]: row for row in conn.execute("PRAGMA table_info(card_comparison)")}
    memory = columns.get("memory_gb")
    if memory is None or not memory["notnull"]:
        return

    conn.execute("ALTER TABLE card_comparison RENAME TO card_comparison_old")
    conn.execute(
        """
        CREATE TABLE card_comparison (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mode TEXT NOT NULL,
            gpu_count INTEGER,
            throughput REAL,
            avg_latency REAL,
            p95_latency REAL,
            memory_gb REAL,
            power_w REAL,
            cost_efficiency REAL,
            test_date TEXT NOT NULL,
            model_name TEXT,
            gpu_model TEXT,
            source TEXT NOT NULL DEFAULT 'measured',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
        """
    )
    conn.execute(
        """
        INSERT INTO card_comparison
        (id, mode, gpu_count, throughput, avg_latency, p95_latency, memory_gb, power_w,
         cost_efficiency, test_date, model_name, gpu_model, source, created_at)
        SELECT id, mode, gpu_count, throughput, avg_latency, p95_latency, memory_gb, power_w,
               cost_efficiency, test_date, model_name, gpu_model, source, created_at
        FROM card_comparison_old
        """
    )
    conn.execute("DROP TABLE card_comparison_old")


def ensure_schema(db_path: Optional[Path] = None) -> Path:
    """Create tables and migrate legacy databases that lack ``source``."""
    db_path = Path(db_path) if db_path else default_db_path()
    with _connect(db_path) as conn:
        for ddl in _SCHEMA.values():
            conn.execute(ddl)
        for table in _TABLES:
            columns = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
            if "source" not in columns:
                conn.execute(
                    f"ALTER TABLE {table} ADD COLUMN source TEXT NOT NULL DEFAULT 'measured'"
                )
        if "card_comparison" in _SCHEMA:
            _relax_card_comparison_memory(conn)
        conn.commit()
    return db_path


def _rows(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> List[Dict[str, Any]]:
    return [dict(row) for row in conn.execute(sql, params)]


# ---------------------------------------------------------------------------
# Readers — never fabricate, always expose ``source``
# ---------------------------------------------------------------------------

def read_engine_comparison(db_path: Optional[Path] = None) -> List[Dict[str, Any]]:
    db_path = Path(db_path) if db_path else default_db_path()
    if not db_path.exists():
        return []
    with _connect(db_path) as conn:
        return _rows(
            conn,
            """
            SELECT engine_name, throughput, avg_latency, p95_latency, p99_latency,
                   memory_gb, cost_value, rating, test_date, model_name, gpu_model, source
            FROM engine_comparison ORDER BY id ASC
            """,
        )


def read_card_comparison(db_path: Optional[Path] = None) -> List[Dict[str, Any]]:
    db_path = Path(db_path) if db_path else default_db_path()
    if not db_path.exists():
        return []
    with _connect(db_path) as conn:
        return _rows(
            conn,
            """
            SELECT mode, gpu_count, throughput, avg_latency, p95_latency, memory_gb,
                   power_w, cost_efficiency, test_date, model_name, gpu_model, source
            FROM card_comparison ORDER BY id ASC
            """,
        )


def read_revenue_series(db_path: Optional[Path] = None) -> List[Dict[str, Any]]:
    db_path = Path(db_path) if db_path else default_db_path()
    if not db_path.exists():
        return []
    with _connect(db_path) as conn:
        return _rows(
            conn,
            """
            SELECT date, total_revenue, inference_revenue, training_revenue, total_cost,
                   gpu_cost, storage_cost, network_cost, profit, gpu_hours,
                   requests_count, source
            FROM revenue_data ORDER BY date ASC
            """,
        )


def read_gpu_usage(db_path: Optional[Path] = None, limit: int = 100) -> List[Dict[str, Any]]:
    db_path = Path(db_path) if db_path else default_db_path()
    if not db_path.exists():
        return []
    with _connect(db_path) as conn:
        return _rows(
            conn,
            """
            SELECT timestamp, gpu_id, gpu_model, utilization, memory_used_gb,
                   memory_total_gb, temperature, power_w, source
            FROM gpu_usage ORDER BY timestamp DESC LIMIT ?
            """,
            (limit,),
        )


def read_training_jobs(db_path: Optional[Path] = None) -> List[Dict[str, Any]]:
    db_path = Path(db_path) if db_path else default_db_path()
    if not db_path.exists():
        return []
    with _connect(db_path) as conn:
        return _rows(
            conn,
            """
            SELECT job_name, status, progress, current_step, total_steps, loss, reward,
                   entropy, learning_rate, start_time, end_time, model_name,
                   base_model, source
            FROM training_jobs ORDER BY id ASC
            """,
        )


def read_service_metrics(
    db_path: Optional[Path] = None, limit: int = 500
) -> List[Dict[str, Any]]:
    db_path = Path(db_path) if db_path else default_db_path()
    if not db_path.exists():
        return []
    with _connect(db_path) as conn:
        return _rows(
            conn,
            """
            SELECT measured_at, workload, endpoint, model, requests_total, errors_total,
                   ttft_p95_ms, tpot_p95_ms, goodput_rps, window_seconds, source
            FROM service_metrics ORDER BY measured_at DESC LIMIT ?
            """,
            (limit,),
        )


# ---------------------------------------------------------------------------
# Writers — real pipelines only
# ---------------------------------------------------------------------------

def _check_source(source: str) -> str:
    if source not in VALID_SOURCES:
        raise ProfilingStoreError(f"invalid source {source!r}; expected one of {VALID_SOURCES}")
    return source


def record_engine_comparison(record: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    """Persist one engine benchmark row. ``record['source']`` defaults to measured."""
    db_path = ensure_schema(db_path)
    source = _check_source(record.get("source", SOURCE_MEASURED))
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO engine_comparison
            (engine_name, throughput, avg_latency, p95_latency, p99_latency, memory_gb,
             cost_value, rating, test_date, model_name, gpu_model, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record["engine_name"], record.get("throughput"), record.get("avg_latency"),
                record.get("p95_latency"), record.get("p99_latency"), record.get("memory_gb"),
                record.get("cost_value"), record.get("rating"),
                record.get("test_date") or datetime.now(timezone.utc).date().isoformat(),
                record.get("model_name"), record.get("gpu_model"), source,
            ),
        )
        conn.commit()


def record_card_comparison(record: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    db_path = ensure_schema(db_path)
    source = _check_source(record.get("source", SOURCE_MEASURED))
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO card_comparison
            (mode, gpu_count, throughput, avg_latency, p95_latency, memory_gb, power_w,
             cost_efficiency, test_date, model_name, gpu_model, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record["mode"], record.get("gpu_count"), record.get("throughput"),
                record.get("avg_latency"), record.get("p95_latency"), record.get("memory_gb"),
                record.get("power_w"), record.get("cost_efficiency"),
                record.get("test_date") or datetime.now(timezone.utc).date().isoformat(),
                record.get("model_name"), record.get("gpu_model"), source,
            ),
        )
        conn.commit()


def record_revenue_day(record: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    """Upsert one day of cost/revenue. Missing fields stay NULL — never 0."""
    db_path = ensure_schema(db_path)
    source = _check_source(record.get("source", SOURCE_MEASURED))
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO revenue_data
            (date, total_revenue, inference_revenue, training_revenue, total_cost, gpu_cost,
             storage_cost, network_cost, profit, gpu_hours, requests_count, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(date) DO UPDATE SET
                total_revenue=excluded.total_revenue,
                inference_revenue=excluded.inference_revenue,
                training_revenue=excluded.training_revenue,
                total_cost=excluded.total_cost,
                gpu_cost=excluded.gpu_cost,
                storage_cost=excluded.storage_cost,
                network_cost=excluded.network_cost,
                profit=excluded.profit,
                gpu_hours=excluded.gpu_hours,
                requests_count=excluded.requests_count,
                source=excluded.source
            """,
            (
                record["date"], record.get("total_revenue"), record.get("inference_revenue"),
                record.get("training_revenue"), record.get("total_cost"), record.get("gpu_cost"),
                record.get("storage_cost"), record.get("network_cost"), record.get("profit"),
                record.get("gpu_hours"), record.get("requests_count"), source,
            ),
        )
        conn.commit()


def record_gpu_usage(record: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    db_path = ensure_schema(db_path)
    source = _check_source(record.get("source", SOURCE_MEASURED))
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO gpu_usage
            (timestamp, gpu_id, gpu_model, utilization, memory_used_gb, memory_total_gb,
             temperature, power_w, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record.get("timestamp") or datetime.now(timezone.utc).isoformat(),
                record["gpu_id"], record.get("gpu_model"), record.get("utilization"),
                record.get("memory_used_gb"), record.get("memory_total_gb"),
                record.get("temperature"), record.get("power_w"), source,
            ),
        )
        conn.commit()


def record_training_job(record: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    db_path = ensure_schema(db_path)
    source = _check_source(record.get("source", SOURCE_MEASURED))
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO training_jobs
            (job_name, status, progress, current_step, total_steps, loss, reward, entropy,
             learning_rate, start_time, end_time, model_name, base_model, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record["job_name"], record.get("status", "unknown"), record.get("progress"),
                record.get("current_step"), record.get("total_steps"), record.get("loss"),
                record.get("reward"), record.get("entropy"), record.get("learning_rate"),
                record.get("start_time"), record.get("end_time"), record.get("model_name"),
                record.get("base_model"), source,
            ),
        )
        conn.commit()


def record_service_metric(record: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    """Persist one business-side observation (request volume / latency / goodput).

    ``source`` stays ``measured`` because every field must come from a real
    metrics endpoint; callers that cannot read one must not call this at all.
    """
    import json as _json

    db_path = ensure_schema(db_path)
    source = _check_source(record.get("source", SOURCE_MEASURED))
    raw = record.get("raw")
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO service_metrics
            (measured_at, workload, endpoint, model, requests_total, errors_total,
             ttft_p95_ms, tpot_p95_ms, goodput_rps, window_seconds, raw_json, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record.get("measured_at") or datetime.now(timezone.utc).isoformat(),
                record["workload"], record.get("endpoint"), record.get("model"),
                record.get("requests_total"), record.get("errors_total"),
                record.get("ttft_p95_ms"), record.get("tpot_p95_ms"),
                record.get("goodput_rps"), record.get("window_seconds"),
                _json.dumps(raw, ensure_ascii=False) if raw is not None else None,
                source,
            ),
        )
        conn.commit()


# ---------------------------------------------------------------------------
# Standardized performance runs (P3)
# ---------------------------------------------------------------------------

_PERF_RUN_COLUMNS = (
    "run_id", "workload", "model", "precision", "engine", "engine_version",
    "device_model", "device_uuid", "gpu_count", "concurrency", "request_set_id",
    "request_set_hash", "fingerprint_hash", "fingerprint_json", "slo_json",
    "throughput_rps", "output_tokens_per_second", "goodput_rps",
    "goodput_tokens_per_second", "slo_attainment", "error_rate_pct",
    "queue_p95_ms", "ttft_p50_ms", "ttft_p95_ms", "ttft_p99_ms", "tpot_p50_ms",
    "tpot_p95_ms", "request_count", "error_count", "output_tokens_total",
    "wall_seconds", "cost_cny", "cost_per_million_good_tokens", "started_at",
    "source", "notes",
)


def read_perf_runs(
    db_path: Optional[Path] = None,
    model: Optional[str] = None,
    request_set_id: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Read standardized profiling runs, newest first."""
    db_path = ensure_schema(db_path)
    sql = "SELECT * FROM perf_runs"
    clauses, params = [], []
    if model:
        clauses.append("model = ?")
        params.append(model)
    if request_set_id:
        clauses.append("request_set_id = ?")
        params.append(request_set_id)
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY created_at DESC, run_id"
    with _connect(db_path) as conn:
        return _rows(conn, sql, tuple(params))


def record_perf_run(run: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    """Persist one standardized run (idempotent on ``run_id``)."""
    import json as _json

    for required in ("run_id", "workload", "concurrency", "request_set_id", "request_set_hash"):
        if run.get(required) in (None, ""):
            raise ProfilingStoreError(f"perf run 缺少必填字段 {required}")
    source = _check_source(run.get("source", SOURCE_MEASURED))

    payload = {key: run.get(key) for key in _PERF_RUN_COLUMNS}
    payload["source"] = source
    for json_field in ("fingerprint_json", "slo_json"):
        value = payload.get(json_field)
        if isinstance(value, (dict, list)):
            payload[json_field] = _json.dumps(value, ensure_ascii=False, sort_keys=True)

    db_path = ensure_schema(db_path)
    placeholders = ", ".join("?" for _ in _PERF_RUN_COLUMNS)
    with _connect(db_path) as conn:
        conn.execute(
            f"INSERT OR REPLACE INTO perf_runs ({', '.join(_PERF_RUN_COLUMNS)}) "
            f"VALUES ({placeholders})",
            tuple(payload.get(col) for col in _PERF_RUN_COLUMNS),
        )
        conn.commit()


# ---------------------------------------------------------------------------
# Startup profiles (P5-4 显存复用/冷启动成本，仅记录实测)
# ---------------------------------------------------------------------------

def record_startup_profile(profile: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    """Persist one cold/warm startup profile.

    Only ``status == "ok"`` profiles are accepted: a run that never served a
    request has no startup cost to report, and storing it as a row of NULLs
    would let a later query average it into a fake number.
    """
    import json as _json

    if profile.get("status") != "ok":
        raise ProfilingStoreError(
            f"只允许写入 status=ok 的启动profile，收到 {profile.get('status')!r}"
        )
    if profile.get("joinedAfterReady"):
        # A probe that started watching after the workload was already ready
        # never witnessed the cold start: its "first success" is a warm request
        # made late.  Storing it would let a later comparison compute a savings
        # figure out of the probe's own lateness.
        raise ProfilingStoreError(
            "观测在就绪之后才加入，未测得冷启动成本，拒绝写入启动profile"
        )
    for required in ("workload", "arm"):
        if not profile.get(required):
            raise ProfilingStoreError(f"启动profile 缺少必填字段 {required}")
    source = _check_source(profile.get("source", SOURCE_MEASURED))
    warm = profile.get("warm") or {}
    evidence = profile.get("evidence") or {}

    db_path = ensure_schema(db_path)
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO startup_profiles
            (measured_at, workload, arm, model, cache_state, scale_to_zero_seconds,
             ready_seconds, ready_to_first_success_seconds, cold_total_seconds,
             first_request_ms, pre_first_success_failures, warm_p50_ms, warm_p95_ms,
             cold_to_warm_ratio, profile_json, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                profile.get("finishedAt") or profile.get("startedAt"),
                profile["workload"],
                profile["arm"],
                profile.get("model"),
                evidence.get("state"),
                profile.get("scaleToZeroSeconds"),
                profile.get("readySeconds"),
                profile.get("readyToFirstSuccessSeconds"),
                profile.get("coldTotalSeconds"),
                profile.get("firstRequestMs"),
                profile.get("preFirstSuccessFailures"),
                warm.get("p50Ms"),
                warm.get("p95Ms"),
                profile.get("coldToWarmLatencyRatio"),
                _json.dumps(profile, ensure_ascii=False, sort_keys=True),
                source,
            ),
        )
        conn.commit()


def read_startup_profiles(
    db_path: Optional[Path] = None,
    workload: Optional[str] = None,
    arm: Optional[str] = None,
    limit: int = 50,
) -> List[Dict[str, Any]]:
    """Read startup profiles, newest first."""
    db_path = ensure_schema(db_path)
    sql = "SELECT * FROM startup_profiles"
    clauses, params = [], []
    if workload:
        clauses.append("workload = ?")
        params.append(workload)
    if arm:
        clauses.append("arm = ?")
        params.append(arm)
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(int(limit))
    with _connect(db_path) as conn:
        return _rows(conn, sql, tuple(params))


# ---------------------------------------------------------------------------
# Device capability records (国产卡适配验证，无性能含义)
# ---------------------------------------------------------------------------

def record_device_capability(record: Dict[str, Any], db_path: Optional[Path] = None) -> None:
    """Persist one capability probe result.

    A capability record answers "can this stack run the model at all", never
    "how fast". ``perf_measured`` stays 0 unless a real perf run exists, so a
    capability probe can never be mistaken for a benchmark.
    """
    import json as _json

    for required in ("adapter_id", "status"):
        if not record.get(required):
            raise ProfilingStoreError(f"capability 记录缺少 {required}")
    source = _check_source(record.get("source", SOURCE_MEASURED))
    checks = record.get("checks")

    db_path = ensure_schema(db_path)
    with _connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO device_capabilities
            (adapter_id, vendor, device_model, node, model, status, checks_json,
             perf_measured, recorded_at, source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                record["adapter_id"],
                record.get("vendor"),
                record.get("device_model"),
                record.get("node"),
                record.get("model"),
                record["status"],
                _json.dumps(checks, ensure_ascii=False) if checks is not None else None,
                1 if record.get("perf_measured") else 0,
                record.get("recorded_at") or datetime.now(timezone.utc).isoformat(),
                source,
            ),
        )
        conn.commit()


def read_device_capabilities(db_path: Optional[Path] = None) -> List[Dict[str, Any]]:
    """Latest capability record per adapter (newest first)."""
    db_path = ensure_schema(db_path)
    with _connect(db_path) as conn:
        return _rows(
            conn,
            """
            SELECT * FROM device_capabilities c
            WHERE c.id = (
                SELECT MAX(id) FROM device_capabilities
                WHERE adapter_id = c.adapter_id
            )
            ORDER BY c.id DESC
            """,
        )


# ---------------------------------------------------------------------------
# Demo data — explicit opt-in only
# ---------------------------------------------------------------------------

def seed_demo(db_path: Optional[Path] = None, days: int = 30) -> Dict[str, int]:
    """Insert clearly-labelled demo rows (``source='demo'``).

    Only ``init_profiling_db.py --demo`` calls this.  The front-end renders
    these rows with a watermark, and no scheduling or selection code may read
    them (see :func:`read_*` consumers in ``server.py``).
    """
    db_path = ensure_schema(db_path)
    today = datetime.now(timezone.utc).date()
    inserted = {"engine_comparison": 0, "card_comparison": 0, "revenue_data": 0,
                "gpu_usage": 0, "training_jobs": 0}

    engines = [
        ("vLLM", 165, 42, 63, 84, 2.3, 71.7, 5),
        ("TensorRT-LLM", 180, 38, 57, 76, 2.1, 85.7, 5),
        ("TGI", 145, 48, 72, 96, 2.5, 58.0, 4),
        ("ONNX Runtime", 120, 55, 82, 110, 2.8, 42.9, 3),
    ]
    for engine in engines:
        record_engine_comparison(
            {
                "engine_name": engine[0], "throughput": engine[1], "avg_latency": engine[2],
                "p95_latency": engine[3], "p99_latency": engine[4], "memory_gb": engine[5],
                "cost_value": engine[6], "rating": engine[7],
                "test_date": today.isoformat(), "model_name": "DEMO-MODEL",
                "gpu_model": "DEMO-GPU", "source": SOURCE_DEMO,
            },
            db_path,
        )
        inserted["engine_comparison"] += 1

    for mode, gpu_count, thr, avg, p95, mem, power, eff in (
        ("同卡模式（单卡多模型）", 1, 120, 55, 82, 4.6, 300, 40.0),
        ("分卡模式（每模型一卡）", 2, 180, 38, 57, 2.3, 600, 30.0),
    ):
        record_card_comparison(
            {
                "mode": mode, "gpu_count": gpu_count, "throughput": thr, "avg_latency": avg,
                "p95_latency": p95, "memory_gb": mem, "power_w": power, "cost_efficiency": eff,
                "test_date": today.isoformat(), "model_name": "DEMO-MODEL",
                "gpu_model": "DEMO-GPU", "source": SOURCE_DEMO,
            },
            db_path,
        )
        inserted["card_comparison"] += 1

    for i in range(days):
        date = (today - timedelta(days=days - 1 - i)).isoformat()
        total_revenue = random.uniform(5000, 15000)
        total_cost = total_revenue * random.uniform(0.4, 0.6)
        record_revenue_day(
            {
                "date": date,
                "total_revenue": total_revenue,
                "inference_revenue": total_revenue * 0.7,
                "training_revenue": total_revenue * 0.3,
                "total_cost": total_cost,
                "gpu_cost": total_cost * 0.7,
                "storage_cost": total_cost * 0.2,
                "network_cost": total_cost * 0.1,
                "profit": total_revenue - total_cost,
                "gpu_hours": random.uniform(100, 500),
                "requests_count": random.randint(10000, 50000),
                "source": SOURCE_DEMO,
            },
            db_path,
        )
        inserted["revenue_data"] += 1

    base = datetime.combine(today, datetime.min.time(), tzinfo=timezone.utc)
    for hour in range(24):
        record_gpu_usage(
            {
                "timestamp": (base + timedelta(hours=hour)).isoformat(),
                "gpu_id": "gpu-demo-0",
                "gpu_model": "DEMO-GPU",
                "utilization": random.uniform(30, 95),
                "memory_used_gb": random.uniform(20, 80),
                "memory_total_gb": 96,
                "temperature": random.randint(60, 85),
                "power_w": random.randint(200, 400),
                "source": SOURCE_DEMO,
            },
            db_path,
        )
        inserted["gpu_usage"] += 1

    for job in (
        ("demo-grpo-v1", "completed", 100, 1500, 1500, 0.0, 0.87, 2.3, 0.0001),
        ("demo-sft-v1", "completed", 100, 800, 800, 0.0, 0.75, 1.5, 0.00005),
    ):
        record_training_job(
            {
                "job_name": job[0], "status": job[1], "progress": job[2], "current_step": job[3],
                "total_steps": job[4], "loss": job[5], "reward": job[6], "entropy": job[7],
                "learning_rate": job[8], "start_time": base.isoformat(),
                "model_name": "DEMO-MODEL", "base_model": "DEMO-BASE", "source": SOURCE_DEMO,
            },
            db_path,
        )
        inserted["training_jobs"] += 1

    return inserted


def purge_demo(db_path: Optional[Path] = None) -> Dict[str, int]:
    """Delete every row whose ``source`` is ``demo``."""
    db_path = ensure_schema(db_path)
    removed: Dict[str, int] = {}
    with _connect(db_path) as conn:
        for table in _TABLES:
            cursor = conn.execute(f"DELETE FROM {table} WHERE source = ?", (SOURCE_DEMO,))
            removed[table] = cursor.rowcount
        conn.commit()
    return removed


def count_by_source(db_path: Optional[Path] = None) -> Dict[str, Dict[str, int]]:
    """Row counts per table grouped by ``source`` — used by the audit endpoint."""
    db_path = ensure_schema(db_path)
    summary: Dict[str, Dict[str, int]] = {}
    with _connect(db_path) as conn:
        for table in _TABLES:
            summary[table] = {
                row["source"]: row["n"]
                for row in conn.execute(
                    f"SELECT source, COUNT(*) AS n FROM {table} GROUP BY source"
                )
            }
    return summary
