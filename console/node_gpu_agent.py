#!/usr/bin/env python3
"""Node-level GPU agent (P5-6).

Reports, per GPU: what K8s thinks is allocated, what is actually resident, the
sleep state, reusable capacity, the process list and the measured resume cost.
It exists to make the "process released VRAM but the K8s quota was not
reclaimed" case visible instead of looking like idle capacity.

Rules:
* Nothing is inferred. ``k8sAllocatedGb`` is ``None`` when the API server or the
  sidecar is unreachable; ``vramUsedGb`` is ``None`` when nvidia-smi failed.
* ``reusableGb`` is only computed when both total and used VRAM are known.
* A quota-held-but-free GPU is reported as ``quota_held_memory_free`` with the
  evidence that produced it, so the coordinator can decide to reclaim.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

SLEEP_STATES = ("awake", "asleep", "unknown")

# A GPU counts as "memory free" when actual usage is below this fraction.
FREE_MEMORY_FRACTION = 0.05
# Quota below this is not worth reporting as held.
MIN_HELD_QUOTA_GB = 1.0


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class NodeGpuAgent:
    """SQLite-backed store for node GPU reports."""

    def __init__(self, db_path: Optional[Path] = None):
        if db_path is None:
            data_dir = Path(os.environ.get("TRAININFER_DATA_DIR", "data"))
            db_path = data_dir / "node_gpu_agent.db"
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS node_gpu_reports (
                    report_id TEXT PRIMARY KEY,
                    node TEXT NOT NULL,
                    gpu_id TEXT NOT NULL,
                    reported_at TEXT NOT NULL,
                    k8s_allocated_gb REAL,
                    vram_used_gb REAL,
                    vram_total_gb REAL,
                    sleep_state TEXT NOT NULL,
                    reusable_gb REAL,
                    resume_cost_seconds REAL,
                    processes TEXT,
                    diagnostics TEXT,
                    source TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_node_gpu_latest "
                "ON node_gpu_reports(node, gpu_id, reported_at)"
            )

    # -- ingest ---------------------------------------------------------
    def record_report(
        self,
        node: str,
        gpu_id: str,
        k8s_allocated_gb: Optional[float] = None,
        vram_used_gb: Optional[float] = None,
        vram_total_gb: Optional[float] = None,
        sleep_state: str = "unknown",
        resume_cost_seconds: Optional[float] = None,
        processes: Optional[List[Dict[str, Any]]] = None,
        source: str = "measured",
        reported_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        if sleep_state not in SLEEP_STATES:
            raise ValueError(f"sleep_state 必须是 {SLEEP_STATES} 之一")
        if source not in ("measured", "estimated", "demo"):
            raise ValueError("source 必须是 measured/estimated/demo")

        reusable_gb = None
        if vram_total_gb is not None and vram_used_gb is not None:
            reusable_gb = round(max(0.0, vram_total_gb - vram_used_gb), 3)

        diagnostics: List[str] = []
        if k8s_allocated_gb is None:
            diagnostics.append("K8S_ALLOCATION_UNKNOWN")
        if vram_used_gb is None:
            diagnostics.append("VRAM_USAGE_UNKNOWN")
        if (
            k8s_allocated_gb is not None
            and vram_total_gb is not None
            and vram_used_gb is not None
            and k8s_allocated_gb >= MIN_HELD_QUOTA_GB
            and vram_used_gb <= vram_total_gb * FREE_MEMORY_FRACTION
        ):
            diagnostics.append("quota_held_memory_free")
        if sleep_state == "asleep" and resume_cost_seconds is None:
            diagnostics.append("RESUME_COST_UNMEASURED")

        report = {
            "reportId": f"node-{node}-{gpu_id}-{int(datetime.now(timezone.utc).timestamp() * 1000)}",
            "node": node,
            "gpuId": gpu_id,
            "reportedAt": reported_at or _now(),
            "k8sAllocatedGb": k8s_allocated_gb,
            "vramUsedGb": vram_used_gb,
            "vramTotalGb": vram_total_gb,
            "sleepState": sleep_state,
            "reusableGb": reusable_gb,
            "resumeCostSeconds": resume_cost_seconds,
            "processes": processes or [],
            "diagnostics": diagnostics,
            "source": source,
        }

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO node_gpu_reports
                (report_id, node, gpu_id, reported_at, k8s_allocated_gb, vram_used_gb,
                 vram_total_gb, sleep_state, reusable_gb, resume_cost_seconds,
                 processes, diagnostics, source)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report["reportId"],
                    node,
                    gpu_id,
                    report["reportedAt"],
                    k8s_allocated_gb,
                    vram_used_gb,
                    vram_total_gb,
                    sleep_state,
                    reusable_gb,
                    resume_cost_seconds,
                    json.dumps(report["processes"]),
                    json.dumps(diagnostics),
                    source,
                ),
            )
        return report

    # -- query ----------------------------------------------------------
    def latest_per_gpu(self) -> List[Dict[str, Any]]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT r.* FROM node_gpu_reports r
                JOIN (
                    SELECT node, gpu_id, MAX(reported_at) AS latest
                    FROM node_gpu_reports GROUP BY node, gpu_id
                ) m
                ON r.node = m.node AND r.gpu_id = m.gpu_id AND r.reported_at = m.latest
                ORDER BY r.node, r.gpu_id
                """
            ).fetchall()
        return [self._row_to_dict(row) for row in rows]

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "reportId": row["report_id"],
            "node": row["node"],
            "gpuId": row["gpu_id"],
            "reportedAt": row["reported_at"],
            "k8sAllocatedGb": row["k8s_allocated_gb"],
            "vramUsedGb": row["vram_used_gb"],
            "vramTotalGb": row["vram_total_gb"],
            "sleepState": row["sleep_state"],
            "reusableGb": row["reusable_gb"],
            "resumeCostSeconds": row["resume_cost_seconds"],
            "processes": json.loads(row["processes"]) if row["processes"] else [],
            "diagnostics": json.loads(row["diagnostics"]) if row["diagnostics"] else [],
            "source": row["source"],
        }

    def reclaim_candidates(self) -> List[Dict[str, Any]]:
        """GPUs whose quota is held while memory is actually free."""
        return [
            report
            for report in self.latest_per_gpu()
            if "quota_held_memory_free" in report["diagnostics"]
        ]

    def summary(self) -> Dict[str, Any]:
        reports = self.latest_per_gpu()
        total_reusable = [r["reusableGb"] for r in reports if r["reusableGb"] is not None]
        return {
            "gpuCount": len(reports),
            "nodes": sorted({r["node"] for r in reports}),
            "asleep": sum(1 for r in reports if r["sleepState"] == "asleep"),
            "unknownVram": sum(1 for r in reports if r["vramUsedGb"] is None),
            "unknownQuota": sum(1 for r in reports if r["k8sAllocatedGb"] is None),
            "reclaimCandidates": len(self.reclaim_candidates()),
            "totalReusableGb": round(sum(total_reusable), 3) if total_reusable else None,
        }


# ---------------------------------------------------------------------------
# Collectors
# ---------------------------------------------------------------------------
def parse_nvidia_smi_csv(output: str) -> List[Dict[str, Any]]:
    """Parse ``nvidia-smi --query-gpu=...`` CSV output.

    Returns only fields that were actually present; unknown memory stays ``None``.
    """
    gpus: List[Dict[str, Any]] = []
    for line in output.strip().splitlines():
        parts = [part.strip() for part in line.split(",")]
        if len(parts) < 3:
            continue
        index, used, total = parts[0], parts[1], parts[2]
        gpu: Dict[str, Any] = {"gpuId": f"GPU{index}"}
        gpu["vramUsedGb"] = _mb_to_gb(used)
        gpu["vramTotalGb"] = _mb_to_gb(total)
        gpus.append(gpu)
    return gpus


def _mb_to_gb(value: str) -> Optional[float]:
    try:
        return round(float(value) / 1024.0, 3)
    except (TypeError, ValueError):
        return None


def collect_from_nvidia_smi(timeout: int = 10) -> List[Dict[str, Any]]:
    """Query local GPUs. Returns ``[]`` when nvidia-smi is unavailable."""
    try:
        completed = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=index,memory.used,memory.total",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (FileNotFoundError, subprocess.SubprocessError, OSError):
        return []
    if completed.returncode != 0:
        return []
    return parse_nvidia_smi_csv(completed.stdout)


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="node-level GPU agent report")
    parser.add_argument("--node", required=True, help="节点名")
    parser.add_argument("--db", help="node_gpu_agent.db 路径")
    parser.add_argument("--print-only", action="store_true", help="只打印不落库")
    args = parser.parse_args(argv)

    gpus = collect_from_nvidia_smi()
    if not gpus:
        print(
            json.dumps(
                {"status": "unavailable", "reason": "nvidia-smi 不可用或返回非 0"},
                ensure_ascii=False,
            )
        )
        return 1

    agent = NodeGpuAgent(Path(args.db) if args.db else None)
    reports = [
        agent.record_report(
            node=args.node,
            gpu_id=gpu["gpuId"],
            vram_used_gb=gpu.get("vramUsedGb"),
            vram_total_gb=gpu.get("vramTotalGb"),
            source="measured",
        )
        for gpu in gpus
    ] if not args.print_only else [
        {"node": args.node, **gpu} for gpu in gpus
    ]

    print(json.dumps({"status": "ok", "reports": reports}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
