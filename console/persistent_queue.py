"""Persistent queue and deadline-based admission control for TrainInfer v2.0.

Implements durable work queue with deadline awareness, priority scheduling,
and admission control based on available capacity.
"""

import json
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional


class PersistentQueue:
    """Manages persistent work queue with deadline-based admission."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Work queue table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS work_queue (
                    work_id TEXT PRIMARY KEY,
                    tenant TEXT NOT NULL,
                    pool_id TEXT NOT NULL,
                    work_type TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    priority INTEGER DEFAULT 5,
                    deadline_at TEXT,
                    submitted_at TEXT NOT NULL,
                    accepted_at TEXT,
                    started_at TEXT,
                    completed_at TEXT,
                    status TEXT NOT NULL,
                    retry_count INTEGER DEFAULT 0,
                    max_retries INTEGER DEFAULT 3,
                    error_message TEXT,
                    idempotency_key TEXT UNIQUE
                )
            """)

            # Admission decisions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS admission_decisions (
                    decision_id TEXT PRIMARY KEY,
                    work_id TEXT NOT NULL,
                    decision TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    available_capacity REAL,
                    required_capacity REAL,
                    estimated_wait_seconds REAL,
                    decided_at TEXT NOT NULL
                )
            """)

            # Capacity snapshots
            conn.execute("""
                CREATE TABLE IF NOT EXISTS capacity_snapshots (
                    snapshot_id TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    available_replicas INTEGER NOT NULL,
                    total_replicas INTEGER NOT NULL,
                    utilization REAL NOT NULL,
                    queued_work_count INTEGER NOT NULL,
                    snapshot_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_work_queue_status
                ON work_queue(status, priority, deadline_at)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_work_queue_tenant
                ON work_queue(tenant, pool_id, submitted_at)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_admission_work
                ON admission_decisions(work_id)
            """)

    def submit_work(
        self,
        tenant: str,
        pool_id: str,
        work_type: str,
        payload: Dict,
        priority: int = 5,
        deadline_at: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        max_retries: int = 3,
    ) -> Dict:
        """Submit work to the persistent queue.

        Args:
            tenant: Tenant identifier
            pool_id: Pool identifier
            work_type: Type of work (inference, training, evaluation)
            payload: Work payload
            priority: Priority (1=highest, 10=lowest)
            deadline_at: ISO timestamp deadline (optional)
            idempotency_key: Idempotency key for deduplication
            max_retries: Maximum retry count

        Returns:
            Dict with work submission result
        """
        work_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        # Generate idempotency key if not provided
        if not idempotency_key:
            idempotency_key = f"{tenant}:{pool_id}:{work_type}:{work_id}"

        # Check for duplicate
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT work_id, status FROM work_queue WHERE idempotency_key = ?",
                (idempotency_key,)
            )
            existing = cursor.fetchone()

            if existing:
                return {
                    "workId": existing["work_id"],
                    "status": existing["status"],
                    "duplicate": True,
                }

        # Make admission decision
        decision = self._make_admission_decision(
            work_id=work_id,
            pool_id=pool_id,
            work_type=work_type,
            priority=priority,
            deadline_at=deadline_at,
        )

        # Record decision
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO admission_decisions
                   (decision_id, work_id, decision, reason,
                    available_capacity, required_capacity,
                    estimated_wait_seconds, decided_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (str(uuid.uuid4()), work_id, decision["decision"], decision["reason"],
                 decision.get("availableCapacity"), decision.get("requiredCapacity"),
                 decision.get("estimatedWaitSeconds"), now)
            )

        # Only queue if admitted
        status = "queued" if decision["decision"] == "admit" else "rejected"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO work_queue
                   (work_id, tenant, pool_id, work_type, payload,
                    priority, deadline_at, submitted_at, status,
                    max_retries, idempotency_key)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (work_id, tenant, pool_id, work_type, json.dumps(payload),
                 priority, deadline_at, now, status, max_retries, idempotency_key)
            )

        return {
            "workId": work_id,
            "status": status,
            "decision": decision,
            "duplicate": False,
        }

    def _make_admission_decision(
        self,
        work_id: str,
        pool_id: str,
        work_type: str,
        priority: int,
        deadline_at: Optional[str],
    ) -> Dict:
        """Make admission decision based on available capacity."""
        # Get current capacity snapshot
        snapshot = self._get_capacity_snapshot(pool_id)

        if not snapshot:
            # No capacity data, admit by default
            return {
                "decision": "admit",
                "reason": "No capacity data available, admitting by default",
                "availableCapacity": None,
                "requiredCapacity": 1.0,
            }

        available = snapshot["available_replicas"]
        queued_count = snapshot["queued_work_count"]

        # Required capacity (simplified: 1 replica per work item)
        required = 1.0

        # Estimate wait time
        if available >= required:
            estimated_wait = 0.0
            decision = "admit"
            reason = f"Available capacity {available} >= required {required}"
        elif queued_count < 10:
            # Queue is not full, admit with wait
            estimated_wait = self._estimate_wait_time(
                pool_id=pool_id,
                position=queued_count,
                priority=priority,
            )
            decision = "admit"
            reason = f"Queued with estimated wait {estimated_wait:.1f}s"
        else:
            # Queue is full, reject
            estimated_wait = None
            decision = "reject"
            reason = "Queue capacity exceeded"

        # Check deadline
        if deadline_at and decision == "admit":
            deadline_dt = datetime.fromisoformat(deadline_at.replace("Z", "+00:00"))
            now_dt = datetime.now(timezone.utc)
            time_until_deadline = (deadline_dt - now_dt).total_seconds()

            if estimated_wait and estimated_wait > time_until_deadline:
                decision = "reject"
                reason = f"Estimated wait {estimated_wait:.1f}s exceeds deadline {time_until_deadline:.1f}s"

        return {
            "decision": decision,
            "reason": reason,
            "availableCapacity": available,
            "requiredCapacity": required,
            "estimatedWaitSeconds": estimated_wait,
        }

    def _estimate_wait_time(
        self,
        pool_id: str,
        position: int,
        priority: int,
    ) -> float:
        """Estimate wait time based on queue position and priority."""
        # Simplified: assume 30 seconds per work item
        # Higher priority (lower number) gets faster processing
        base_wait = position * 30.0
        priority_factor = 1.0 + (priority - 5) * 0.1  # 0.6x to 1.5x
        return base_wait * priority_factor

    def _get_capacity_snapshot(self, pool_id: str) -> Optional[Dict]:
        """Get latest capacity snapshot for pool."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM capacity_snapshots
                   WHERE pool_id = ?
                   ORDER BY snapshot_at DESC LIMIT 1""",
                (pool_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            return dict(row)

    def record_capacity_snapshot(
        self,
        pool_id: str,
        available_replicas: int,
        total_replicas: int,
        utilization: float,
    ) -> Dict:
        """Record a capacity snapshot for admission control."""
        snapshot_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        # Count queued work
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                "SELECT COUNT(*) FROM work_queue WHERE pool_id = ? AND status = 'queued'",
                (pool_id,)
            )
            queued_count = cursor.fetchone()[0]

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO capacity_snapshots
                   (snapshot_id, pool_id, available_replicas, total_replicas,
                    utilization, queued_work_count, snapshot_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (snapshot_id, pool_id, available_replicas, total_replicas,
                 utilization, queued_count, now)
            )

        return {
            "snapshotId": snapshot_id,
            "poolId": pool_id,
            "availableReplicas": available_replicas,
            "totalReplicas": total_replicas,
            "utilization": utilization,
            "queuedWorkCount": queued_count,
        }

    def dequeue_work(self, pool_id: str, limit: int = 10) -> List[Dict]:
        """Dequeue work items for processing.

        Returns work items in priority order (highest priority first).
        """
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM work_queue
                   WHERE pool_id = ? AND status = 'queued'
                   ORDER BY priority ASC, deadline_at ASC, submitted_at ASC
                   LIMIT ?""",
                (pool_id, limit)
            )
            rows = cursor.fetchall()

            work_items = []
            for row in rows:
                work = dict(row)
                work["payload"] = json.loads(work["payload"])

                # Mark as started
                conn.execute(
                    """UPDATE work_queue
                       SET status = 'started', started_at = ?
                       WHERE work_id = ?""",
                    (now, work["work_id"])
                )

                work_items.append(work)

        return work_items

    def complete_work(self, work_id: str, result: Optional[Dict] = None) -> Dict:
        """Mark work as completed."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE work_queue
                   SET status = 'completed', completed_at = ?
                   WHERE work_id = ?""",
                (now, work_id)
            )

        return {
            "workId": work_id,
            "status": "completed",
            "completedAt": now,
            "result": result,
        }

    def fail_work(self, work_id: str, error_message: str) -> Dict:
        """Mark work as failed, with retry logic."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT retry_count, max_retries FROM work_queue WHERE work_id = ?",
                (work_id,)
            )
            row = cursor.fetchone()

            if not row:
                raise ValueError(f"Work {work_id} not found")

            retry_count = row["retry_count"]
            max_retries = row["max_retries"]

            if retry_count < max_retries:
                # Retry
                new_status = "queued"
                new_retry_count = retry_count + 1
            else:
                # Permanent failure
                new_status = "failed"
                new_retry_count = retry_count

            conn.execute(
                """UPDATE work_queue
                   SET status = ?, retry_count = ?, error_message = ?
                   WHERE work_id = ?""",
                (new_status, new_retry_count, error_message, work_id)
            )

        return {
            "workId": work_id,
            "status": new_status,
            "retryCount": new_retry_count,
            "errorMessage": error_message,
        }

    def list_work(
        self,
        tenant: Optional[str] = None,
        pool_id: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict]:
        """List work items with optional filters."""
        query = """
            SELECT w.*, a.decision, a.reason
            FROM work_queue w
            LEFT JOIN admission_decisions a ON w.work_id = a.work_id
        """
        params = []
        conditions = []

        if tenant:
            conditions.append("w.tenant = ?")
            params.append(tenant)
        if pool_id:
            conditions.append("w.pool_id = ?")
            params.append(pool_id)
        if status:
            conditions.append("w.status = ?")
            params.append(status)

        if conditions:
            query += " WHERE " + " AND ".join(conditions)

        query += " ORDER BY w.submitted_at DESC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            work_items = []
            for row in rows:
                work = dict(row)
                if work.get("payload"):
                    work["payload"] = json.loads(work["payload"])
                work_items.append(work)

            return work_items

    def get_queue_stats(self, pool_id: Optional[str] = None) -> Dict:
        """Get queue statistics."""
        query = """
            SELECT
                status,
                COUNT(*) as count
            FROM work_queue
        """
        params = []

        if pool_id:
            query += " WHERE pool_id = ?"
            params.append(pool_id)

        query += " GROUP BY status"

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            stats = {row["status"]: row["count"] for row in rows}

        # Add totals
        stats["total"] = sum(stats.values())
        stats["pending"] = stats.get("queued", 0) + stats.get("started", 0)

        return stats


# Global instance
_persistent_queue: Optional[PersistentQueue] = None


def get_persistent_queue(db_path: Path) -> PersistentQueue:
    """Get or create the global persistent queue instance."""
    global _persistent_queue
    if _persistent_queue is None:
        _persistent_queue = PersistentQueue(db_path)
    return _persistent_queue