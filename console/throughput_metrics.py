"""Throughput metrics and comparability for TrainInfer v2.0.

Implements separation of total throughput, successful throughput, and qualified throughput.
Upgrades source marking, historical isolation, and Go/Python contracts.
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo


class ThroughputMetrics:
    """Manages throughput metrics with proper separation and comparability."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Benchmark runs table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS benchmark_runs (
                    run_id TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    model TEXT NOT NULL,
                    device TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    total_requests INTEGER NOT NULL,
                    successful_requests INTEGER NOT NULL,
                    qualified_requests INTEGER NOT NULL,
                    total_rps REAL,
                    successful_rps REAL,
                    qualified_rps REAL,
                    qualified_rate REAL,
                    window_seconds REAL,
                    slo_spec TEXT,
                    source_marking TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # SLO specifications
            conn.execute("""
                CREATE TABLE IF NOT EXISTS slo_specs (
                    slo_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    criteria TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            # Historical records (isolated from current)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS historical_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id TEXT NOT NULL,
                    record_type TEXT NOT NULL,
                    data TEXT NOT NULL,
                    is_legacy INTEGER DEFAULT 0,
                    created_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_benchmark_runs_pool
                ON benchmark_runs(pool_id, created_at DESC)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_benchmark_runs_model
                ON benchmark_runs(model, device)
            """)

    def register_slo(self, slo_id: str, name: str, criteria: Dict) -> Dict:
        """Register an SLO specification."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO slo_specs
                   (slo_id, name, criteria, created_at)
                   VALUES (?, ?, ?, ?)""",
                (slo_id, name, json.dumps(criteria), now)
            )

        return {
            "sloId": slo_id,
            "name": name,
            "criteria": criteria,
        }

    def calculate_throughput(
        self,
        total_requests: int,
        successful_requests: int,
        qualified_requests: int,
        window_seconds: float,
    ) -> Dict:
        """Calculate throughput metrics.

        Example: 100 requests in 10 seconds, 80 successful, 60 qualified
        - Total arrival rate: 10 req/s
        - Successful throughput: 8 req/s
        - Qualified throughput: 6 req/s
        - Qualified rate: 60%

        Returns:
            Dict with all throughput metrics
        """
        if window_seconds <= 0:
            raise ValueError("window_seconds must be positive")

        total_rps = total_requests / window_seconds
        successful_rps = successful_requests / window_seconds
        qualified_rps = qualified_requests / window_seconds

        qualified_rate = (qualified_requests / total_requests * 100) if total_requests > 0 else 0

        return {
            "totalRequests": total_requests,
            "successfulRequests": successful_requests,
            "qualifiedRequests": qualified_requests,
            "windowSeconds": window_seconds,
            "totalRps": total_rps,
            "successfulRps": successful_rps,
            "qualifiedRps": qualified_rps,
            "qualifiedRate": qualified_rate,
        }

    def record_benchmark(
        self,
        run_id: str,
        pool_id: str,
        model: str,
        device: str,
        config_hash: str,
        total_requests: int,
        successful_requests: int,
        qualified_requests: int,
        window_seconds: float,
        slo_id: Optional[str] = None,
        source_marking: str = "measured",
    ) -> Dict:
        """Record a benchmark run with proper throughput separation."""
        now = datetime.now(timezone.utc).isoformat()

        # Calculate throughput
        throughput = self.calculate_throughput(
            total_requests,
            successful_requests,
            qualified_requests,
            window_seconds,
        )

        # Get SLO spec if provided
        slo_spec = None
        if slo_id:
            slo_spec = self._get_slo_spec(slo_id)

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO benchmark_runs
                   (run_id, pool_id, model, device, config_hash,
                    total_requests, successful_requests, qualified_requests,
                    total_rps, successful_rps, qualified_rps, qualified_rate,
                    window_seconds, slo_spec, source_marking, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (run_id, pool_id, model, device, config_hash,
                 total_requests, successful_requests, qualified_requests,
                 throughput["totalRps"], throughput["successfulRps"],
                 throughput["qualifiedRps"], throughput["qualifiedRate"],
                 window_seconds, json.dumps(slo_spec) if slo_spec else None,
                 source_marking, now)
            )

        return {
            "runId": run_id,
            **throughput,
            "sloSpec": slo_spec,
            "sourceMarking": source_marking,
        }

    def _get_slo_spec(self, slo_id: str) -> Optional[Dict]:
        """Get SLO specification by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM slo_specs WHERE slo_id = ?", (slo_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            slo = dict(row)
            slo["criteria"] = json.loads(slo["criteria"])
            return slo

    def check_comparability(
        self,
        run_id_1: str,
        run_id_2: str,
    ) -> Dict:
        """Check if two benchmark runs are comparable.

        Comparability requires:
        - Same model
        - Same device (or documented difference)
        - Same SLO
        - Same config (or documented difference)
        """
        run1 = self._get_benchmark_run(run_id_1)
        run2 = self._get_benchmark_run(run_id_2)

        if not run1 or not run2:
            return {
                "comparable": False,
                "reason": "One or both runs not found",
            }

        issues = []

        # Check model
        if run1["model"] != run2["model"]:
            issues.append(f"Model mismatch: {run1['model']} vs {run2['model']}")

        # Check device
        if run1["device"] != run2["device"]:
            issues.append(f"Device mismatch: {run1['device']} vs {run2['device']}")

        # Check SLO
        slo1 = run1.get("slo_spec")
        slo2 = run2.get("slo_spec")
        if slo1 != slo2:
            issues.append("SLO mismatch")

        # Check config hash
        if run1["config_hash"] != run2["config_hash"]:
            issues.append("Config hash mismatch")

        comparable = len(issues) == 0

        return {
            "comparable": comparable,
            "issues": issues,
            "run1": run_id_1,
            "run2": run_id_2,
        }

    def _get_benchmark_run(self, run_id: str) -> Optional[Dict]:
        """Get a benchmark run by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM benchmark_runs WHERE run_id = ?", (run_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            run = dict(row)
            if run.get("slo_spec"):
                run["slo_spec"] = json.loads(run["slo_spec"])

            return run

    def list_benchmark_runs(
        self,
        pool_id: Optional[str] = None,
        model: Optional[str] = None,
        device: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict]:
        """List benchmark runs with optional filters."""
        query = "SELECT * FROM benchmark_runs"
        params = []
        conditions = []

        if pool_id:
            conditions.append("pool_id = ?")
            params.append(pool_id)
        if model:
            conditions.append("model = ?")
            params.append(model)
        if device:
            conditions.append("device = ?")
            params.append(device)

        if conditions:
            query += " WHERE " + " AND ".join(conditions)

        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            runs = []
            for row in rows:
                run = dict(row)
                if run.get("slo_spec"):
                    run["slo_spec"] = json.loads(run["slo_spec"])
                runs.append(run)

            return runs

    def recommend(
        self,
        target_rps: float,
        slo_id: Optional[str] = None,
        quality_constraint: Optional[str] = None,
    ) -> Dict:
        """Recommend configurations based on qualified throughput.

        Uses stable capacity lower bound from independent repetitions.
        """
        # Get all runs with qualified throughput
        runs = self.list_benchmark_runs(limit=1000)

        if not runs:
            return {
                "recommendation": None,
                "reason": "No benchmark data available",
            }

        # Filter by SLO if specified
        if slo_id:
            runs = [r for r in runs if r.get("slo_spec") and r["slo_spec"].get("slo_id") == slo_id]

        # Group by (model, device)
        groups = {}
        for run in runs:
            key = (run["model"], run["device"])
            if key not in groups:
                groups[key] = []
            groups[key].append(run)

        # For each group, find stable qualified RPS (lower bound)
        candidates = []
        for (model, device), group_runs in groups.items():
            qualified_rpss = [r["qualified_rps"] for r in group_runs if r["qualified_rps"]]

            if not qualified_rpss:
                continue

            # Use minimum as stable lower bound
            stable_rps = min(qualified_rpss)

            # Estimate replicas needed
            if stable_rps > 0:
                reserve_ratio = 0.7  # 70% utilization
                replicas = int(target_rps / (stable_rps * reserve_ratio)) + 1
            else:
                replicas = None

            candidates.append({
                "model": model,
                "device": device,
                "stableQualifiedRps": stable_rps,
                "estimatedReplicas": replicas,
                "sampleCount": len(group_runs),
                "isEstimate": replicas is not None and len(group_runs) < 3,
            })

        if not candidates:
            return {
                "recommendation": None,
                "reason": "No comparable candidates found",
            }

        # Sort by estimated replicas (fewer is better)
        candidates.sort(key=lambda x: (x["estimatedReplicas"] or 999, -x["stableQualifiedRps"]))

        return {
            "recommendation": candidates[0],
            "allCandidates": candidates,
            "targetRps": target_rps,
            "sloId": slo_id,
        }

    def mark_legacy(self, run_id: str):
        """Mark a benchmark run as legacy (unverified)."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO historical_records
                   (run_id, record_type, data, is_legacy, created_at)
                   VALUES (?, ?, ?, 1, ?)""",
                (run_id, "legacy_mark", json.dumps({"markedAt": now}), now)
            )

    def get_historical_records(
        self,
        run_id: Optional[str] = None,
        is_legacy: Optional[bool] = None,
        limit: int = 100,
    ) -> List[Dict]:
        """Get historical records."""
        query = "SELECT * FROM historical_records"
        params = []
        conditions = []

        if run_id:
            conditions.append("run_id = ?")
            params.append(run_id)
        if is_legacy is not None:
            conditions.append("is_legacy = ?")
            params.append(1 if is_legacy else 0)

        if conditions:
            query += " WHERE " + " AND ".join(conditions)

        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            records = []
            for row in rows:
                record = dict(row)
                if record.get("data"):
                    record["data"] = json.loads(record["data"])
                records.append(record)

            return records


# Global instance
_throughput_metrics: Optional[ThroughputMetrics] = None


def get_throughput_metrics(db_path: Path) -> ThroughputMetrics:
    """Get or create the global throughput metrics instance."""
    global _throughput_metrics
    if _throughput_metrics is None:
        _throughput_metrics = ThroughputMetrics(db_path)
    return _throughput_metrics