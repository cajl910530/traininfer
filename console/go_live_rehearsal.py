"""Go-live rehearsal and rollback evidence for TrainInfer v2.0.

Implements pre-launch rehearsal, rollback procedures, evidence collection,
and production readiness validation.
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional


class GoLiveRehearsal:
    """Manages go-live rehearsal and rollback evidence."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Rehearsal plans
            conn.execute("""
                CREATE TABLE IF NOT EXISTS rehearsal_plans (
                    plan_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    description TEXT,
                    version TEXT NOT NULL,
                    status TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    checklist TEXT,
                    evidence TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Rehearsal steps
            conn.execute("""
                CREATE TABLE IF NOT EXISTS rehearsal_steps (
                    step_id TEXT PRIMARY KEY,
                    plan_id TEXT NOT NULL,
                    step_number INTEGER NOT NULL,
                    name TEXT NOT NULL,
                    description TEXT,
                    status TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    result TEXT,
                    evidence TEXT,
                    error_message TEXT
                )
            """)

            # Rollback procedures
            conn.execute("""
                CREATE TABLE IF NOT EXISTS rollback_procedures (
                    procedure_id TEXT PRIMARY KEY,
                    plan_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    trigger_condition TEXT,
                    steps TEXT NOT NULL,
                    estimated_duration_seconds INTEGER,
                    created_at TEXT NOT NULL
                )
            """)

            # Rollback executions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS rollback_executions (
                    execution_id TEXT PRIMARY KEY,
                    procedure_id TEXT NOT NULL,
                    plan_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    success BOOLEAN,
                    error_message TEXT,
                    evidence TEXT,
                    duration_seconds REAL
                )
            """)

            # Production readiness checks
            conn.execute("""
                CREATE TABLE IF NOT EXISTS readiness_checks (
                    check_id TEXT PRIMARY KEY,
                    plan_id TEXT NOT NULL,
                    category TEXT NOT NULL,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    details TEXT,
                    checked_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_rehearsal_steps_plan
                ON rehearsal_steps(plan_id, step_number)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_readiness_checks_plan
                ON readiness_checks(plan_id, category)
            """)

    def create_plan(
        self,
        plan_id: str,
        name: str,
        version: str,
        description: Optional[str] = None,
        checklist: Optional[List[Dict]] = None,
    ) -> Dict:
        """Create a rehearsal plan."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO rehearsal_plans
                   (plan_id, name, description, version, status, checklist, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (plan_id, name, description, version, "draft",
                 json.dumps(checklist) if checklist else None, now)
            )

        return {
            "planId": plan_id,
            "name": name,
            "version": version,
            "status": "draft",
            "createdAt": now,
        }

    def start_rehearsal(self, plan_id: str) -> Dict:
        """Start a rehearsal."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE rehearsal_plans
                   SET status = 'running', started_at = ?
                   WHERE plan_id = ?""",
                (now, plan_id)
            )

        return {
            "planId": plan_id,
            "status": "running",
            "startedAt": now,
        }

    def add_step(
        self,
        step_id: str,
        plan_id: str,
        step_number: int,
        name: str,
        description: Optional[str] = None,
    ) -> Dict:
        """Add a step to the rehearsal plan."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO rehearsal_steps
                   (step_id, plan_id, step_number, name, description, status)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (step_id, plan_id, step_number, name, description, "pending")
            )

        return {
            "stepId": step_id,
            "planId": plan_id,
            "stepNumber": step_number,
            "name": name,
            "status": "pending",
        }

    def execute_step(
        self,
        step_id: str,
        result: Optional[Dict] = None,
        evidence: Optional[Dict] = None,
        error_message: Optional[str] = None,
    ) -> Dict:
        """Execute a rehearsal step."""
        now = datetime.now(timezone.utc).isoformat()

        # Determine status
        if error_message:
            status = "failed"
        else:
            status = "completed"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE rehearsal_steps
                   SET status = ?, started_at = ?, completed_at = ?,
                       result = ?, evidence = ?, error_message = ?
                   WHERE step_id = ?""",
                (status, now, now,
                 json.dumps(result) if result else None,
                 json.dumps(evidence) if evidence else None,
                 error_message, step_id)
            )

        return {
            "stepId": step_id,
            "status": status,
            "completedAt": now,
        }

    def create_rollback_procedure(
        self,
        procedure_id: str,
        plan_id: str,
        name: str,
        steps: List[Dict],
        trigger_condition: Optional[str] = None,
        estimated_duration_seconds: Optional[int] = None,
    ) -> Dict:
        """Create a rollback procedure."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO rollback_procedures
                   (procedure_id, plan_id, name, trigger_condition,
                    steps, estimated_duration_seconds, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (procedure_id, plan_id, name, trigger_condition,
                 json.dumps(steps), estimated_duration_seconds, now)
            )

        return {
            "procedureId": procedure_id,
            "planId": plan_id,
            "name": name,
            "stepCount": len(steps),
        }

    def execute_rollback(
        self,
        execution_id: str,
        procedure_id: str,
        plan_id: str,
    ) -> Dict:
        """Execute a rollback procedure."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO rollback_executions
                   (execution_id, procedure_id, plan_id, status, started_at)
                   VALUES (?, ?, ?, ?, ?)""",
                (execution_id, procedure_id, plan_id, "running", now)
            )

        return {
            "executionId": execution_id,
            "procedureId": procedure_id,
            "status": "running",
            "startedAt": now,
        }

    def complete_rollback(
        self,
        execution_id: str,
        success: bool,
        evidence: Optional[Dict] = None,
        error_message: Optional[str] = None,
    ) -> Dict:
        """Complete a rollback execution."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT started_at FROM rollback_executions WHERE execution_id = ?",
                (execution_id,)
            )
            row = cursor.fetchone()

            duration = None
            if row:
                started = datetime.fromisoformat(row["started_at"])
                completed = datetime.fromisoformat(now)
                duration = (completed - started).total_seconds()

            conn.execute(
                """UPDATE rollback_executions
                   SET status = ?, completed_at = ?, success = ?,
                       error_message = ?, evidence = ?, duration_seconds = ?
                   WHERE execution_id = ?""",
                ("completed", now, success, error_message,
                 json.dumps(evidence) if evidence else None, duration, execution_id)
            )

        return {
            "executionId": execution_id,
            "status": "completed",
            "success": success,
            "durationSeconds": duration,
        }

    def record_readiness_check(
        self,
        check_id: str,
        plan_id: str,
        category: str,
        name: str,
        status: str,
        details: Optional[Dict] = None,
    ) -> Dict:
        """Record a production readiness check."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO readiness_checks
                   (check_id, plan_id, category, name, status, details, checked_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (check_id, plan_id, category, name, status,
                 json.dumps(details) if details else None, now)
            )

        return {
            "checkId": check_id,
            "planId": plan_id,
            "category": category,
            "status": status,
        }

    def complete_rehearsal(
        self,
        plan_id: str,
        evidence: Optional[Dict] = None,
    ) -> Dict:
        """Complete a rehearsal."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE rehearsal_plans
                   SET status = 'completed', completed_at = ?, evidence = ?
                   WHERE plan_id = ?""",
                (now, json.dumps(evidence) if evidence else None, plan_id)
            )

        return {
            "planId": plan_id,
            "status": "completed",
            "completedAt": now,
        }

    def get_plan(self, plan_id: str) -> Optional[Dict]:
        """Get a rehearsal plan."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM rehearsal_plans WHERE plan_id = ?",
                (plan_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            plan = dict(row)
            if plan.get("checklist"):
                plan["checklist"] = json.loads(plan["checklist"])
            if plan.get("evidence"):
                plan["evidence"] = json.loads(plan["evidence"])

            return plan

    def get_steps(self, plan_id: str) -> List[Dict]:
        """Get steps for a rehearsal plan."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM rehearsal_steps
                   WHERE plan_id = ?
                   ORDER BY step_number""",
                (plan_id,)
            )
            rows = cursor.fetchall()

            steps = []
            for row in rows:
                step = dict(row)
                if step.get("result"):
                    step["result"] = json.loads(step["result"])
                if step.get("evidence"):
                    step["evidence"] = json.loads(step["evidence"])
                steps.append(step)

            return steps

    def get_readiness_summary(self, plan_id: str) -> Dict:
        """Get readiness check summary."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Count by status
            cursor = conn.execute(
                """SELECT status, COUNT(*) as count
                   FROM readiness_checks
                   WHERE plan_id = ?
                   GROUP BY status""",
                (plan_id,)
            )
            status_counts = {row["status"]: row["count"] for row in cursor.fetchall()}

            # Count by category
            cursor = conn.execute(
                """SELECT category, status, COUNT(*) as count
                   FROM readiness_checks
                   WHERE plan_id = ?
                   GROUP BY category, status""",
                (plan_id,)
            )
            by_category = {}
            for row in cursor.fetchall():
                category = row["category"]
                if category not in by_category:
                    by_category[category] = {}
                by_category[category][row["status"]] = row["count"]

        total = sum(status_counts.values())
        passed = status_counts.get("passed", 0)
        failed = status_counts.get("failed", 0)

        return {
            "planId": plan_id,
            "totalChecks": total,
            "passed": passed,
            "failed": failed,
            "passRate": (passed / total * 100) if total > 0 else 0,
            "statusCounts": status_counts,
            "byCategory": by_category,
            "ready": failed == 0 and total > 0,
        }

    def list_plans(self, limit: int = 50) -> List[Dict]:
        """List rehearsal plans."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM rehearsal_plans
                   ORDER BY created_at DESC LIMIT ?""",
                (limit,)
            )
            rows = cursor.fetchall()

            plans = []
            for row in rows:
                plan = dict(row)
                if plan.get("checklist"):
                    plan["checklist"] = json.loads(plan["checklist"])
                plans.append(plan)

            return plans


# Global instance
_go_live_rehearsal: Optional[GoLiveRehearsal] = None


def get_go_live_rehearsal(db_path: Path) -> GoLiveRehearsal:
    """Get or create the global go-live rehearsal instance."""
    global _go_live_rehearsal
    if _go_live_rehearsal is None:
        _go_live_rehearsal = GoLiveRehearsal(db_path)
    return _go_live_rehearsal