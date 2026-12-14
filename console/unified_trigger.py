"""Unified trigger and single-writer migration for TrainInfer v2.0.

Implements unified intent processing from multiple sources (manual, timer, load)
with ownership validation, switch controls, and fallback mechanisms.
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo


class TriggerSource:
    """Enumeration of trigger sources."""

    MANUAL = "manual"
    TIMER = "timer"
    LOAD = "load"
    PREDICTION = "prediction"


class TriggerType:
    """Enumeration of trigger types."""

    HANDOFF = "handoff"
    SCALE = "scale"
    PAUSE = "pause"
    RESUME = "resume"


class UnifiedTrigger:
    """Unified trigger processor for all intent sources."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Trigger registry - tracks which triggers are enabled
            conn.execute("""
                CREATE TABLE IF NOT EXISTS trigger_registry (
                    trigger_id TEXT PRIMARY KEY,
                    source TEXT NOT NULL,
                    trigger_type TEXT NOT NULL,
                    pool_id TEXT NOT NULL,
                    enabled INTEGER DEFAULT 0,
                    config TEXT,
                    last_triggered_at TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # Trigger execution log
            conn.execute("""
                CREATE TABLE IF NOT EXISTS trigger_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    trigger_id TEXT NOT NULL,
                    source TEXT NOT NULL,
                    trigger_type TEXT NOT NULL,
                    pool_id TEXT NOT NULL,
                    operation_id TEXT,
                    status TEXT NOT NULL,
                    error TEXT,
                    executed_at TEXT NOT NULL
                )
            """)

            # Ownership validation
            conn.execute("""
                CREATE TABLE IF NOT EXISTS ownership_registry (
                    workload_ref TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    owner_component TEXT NOT NULL,
                    validated_at TEXT NOT NULL,
                    is_valid INTEGER DEFAULT 1
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_trigger_registry_pool
                ON trigger_registry(pool_id, enabled)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_trigger_log_time
                ON trigger_log(executed_at DESC)
            """)

    def register_trigger(
        self,
        trigger_id: str,
        source: str,
        trigger_type: str,
        pool_id: str,
        enabled: bool = False,
        config: Optional[Dict] = None,
    ) -> Dict:
        """Register a new trigger."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO trigger_registry
                   (trigger_id, source, trigger_type, pool_id, enabled,
                    config, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (trigger_id, source, trigger_type, pool_id,
                 1 if enabled else 0, json.dumps(config or {}), now, now)
            )

        return self.get_trigger(trigger_id)

    def get_trigger(self, trigger_id: str) -> Optional[Dict]:
        """Get a trigger by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM trigger_registry WHERE trigger_id = ?",
                (trigger_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            trigger = dict(row)
            if trigger.get("config"):
                trigger["config"] = json.loads(trigger["config"])

            return trigger

    def enable_trigger(self, trigger_id: str, enabled: bool) -> bool:
        """Enable or disable a trigger."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                """UPDATE trigger_registry
                   SET enabled = ?, updated_at = ?
                   WHERE trigger_id = ?""",
                (1 if enabled else 0, now, trigger_id)
            )
            return cursor.rowcount > 0

    def list_triggers(self, pool_id: Optional[str] = None) -> List[Dict]:
        """List all triggers, optionally filtered by pool."""
        query = "SELECT * FROM trigger_registry"
        params = []

        if pool_id:
            query += " WHERE pool_id = ?"
            params.append(pool_id)

        query += " ORDER BY trigger_id"

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            triggers = []
            for row in rows:
                trigger = dict(row)
                if trigger.get("config"):
                    trigger["config"] = json.loads(trigger["config"])
                triggers.append(trigger)

            return triggers

    def validate_ownership(
        self,
        workload_ref: str,
        pool_id: str,
        owner_component: str,
    ) -> Tuple[bool, Optional[str]]:
        """Validate that a component owns a workload.

        Returns:
            Tuple of (is_valid, error_message)
        """
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM ownership_registry WHERE workload_ref = ?",
                (workload_ref,)
            )
            row = cursor.fetchone()

            if not row:
                # No ownership registered, allow by default
                return True, None

            ownership = dict(row)

            if not ownership["is_valid"]:
                return False, f"Workload {workload_ref} ownership is invalid"

            if ownership["owner_component"] != owner_component:
                return False, (
                    f"Workload {workload_ref} is owned by {ownership['owner_component']}, "
                    f"not {owner_component}"
                )

            if ownership["pool_id"] != pool_id:
                return False, (
                    f"Workload {workload_ref} belongs to pool {ownership['pool_id']}, "
                    f"not {pool_id}"
                )

            return True, None

    def register_ownership(
        self,
        workload_ref: str,
        pool_id: str,
        owner_component: str,
    ) -> Dict:
        """Register workload ownership."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO ownership_registry
                   (workload_ref, pool_id, owner_component, validated_at, is_valid)
                   VALUES (?, ?, ?, ?, 1)""",
                (workload_ref, pool_id, owner_component, now)
            )

        return {
            "workloadRef": workload_ref,
            "poolId": pool_id,
            "ownerComponent": owner_component,
            "validatedAt": now,
            "isValid": True,
        }

    def process_intent(
        self,
        intent: Dict,
        owner_component: str,
    ) -> Tuple[bool, Optional[str], Optional[Dict]]:
        """Process an intent from any source.

        Args:
            intent: Intent dictionary
            owner_component: Component attempting to process the intent

        Returns:
            Tuple of (success, error_message, operation_id)
        """
        pool_id = intent.get("pool")
        workload_ref = intent.get("target")

        if not pool_id or not workload_ref:
            return False, "Intent missing pool or target", None

        # Validate ownership
        is_valid, error = self.validate_ownership(workload_ref, pool_id, owner_component)
        if not is_valid:
            return False, error, None

        # Check if pool has active operation
        # In real implementation, this would check pool_state
        # For now, we simulate the check

        # Generate operation ID
        operation_id = f"op-{int(time.time() * 1000)}"

        # Log the trigger
        self._log_trigger_execution(
            trigger_id=f"intent-{intent.get('id', 'unknown')}",
            source=intent.get("source", TriggerSource.MANUAL),
            trigger_type=intent.get("intent_type", TriggerType.HANDOFF),
            pool_id=pool_id,
            operation_id=operation_id,
            status="accepted",
        )

        return True, None, operation_id

    def _log_trigger_execution(
        self,
        trigger_id: str,
        source: str,
        trigger_type: str,
        pool_id: str,
        operation_id: Optional[str],
        status: str,
        error: Optional[str] = None,
    ):
        """Log a trigger execution."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO trigger_log
                   (trigger_id, source, trigger_type, pool_id, operation_id,
                    status, error, executed_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (trigger_id, source, trigger_type, pool_id, operation_id,
                 status, error, now)
            )

            # Update trigger last_triggered_at
            conn.execute(
                """UPDATE trigger_registry
                   SET last_triggered_at = ?
                   WHERE trigger_id = ?""",
                (now, trigger_id)
            )

    def get_trigger_log(
        self,
        trigger_id: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict]:
        """Get trigger execution log."""
        query = "SELECT * FROM trigger_log"
        params = []

        if trigger_id:
            query += " WHERE trigger_id = ?"
            params.append(trigger_id)

        query += " ORDER BY executed_at DESC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            return [dict(row) for row in rows]

    def check_migration_readiness(self, pool_id: str) -> Dict:
        """Check if a pool is ready for v2.0 migration.

        基于真实数据检查：
        1. device_telemetry 中该池设备是否有重复注册
        2. 该池是否存在活跃交接操作（event_store）
        3. 该池是否已注册 ownership

        无数据时返回 NOT_CONFIGURED，不伪造 isReady=True。
        """
        issues = []
        checked_sources = []

        # Check 1: 设备重复注册（device_telemetry）
        try:
            db_file = self.db_path.parent / "device_telemetry.db"
            if db_file.exists():
                with sqlite3.connect(db_file) as conn:
                    conn.row_factory = sqlite3.Row
                    cursor = conn.execute(
                        """SELECT pool_key, COUNT(*) as cnt
                           FROM devices
                           WHERE pool_key = ?
                           GROUP BY pool_key HAVING cnt > 1""",
                        (pool_id,),
                    )
                    dups = cursor.fetchall()
                    if dups:
                        issues.append(
                            f"设备重复注册: {[dict(d)['pool_key'] for d in dups]}"
                        )
                checked_sources.append("device_telemetry")
            else:
                issues.append("device_telemetry.db 不存在，无法检查设备注册")
        except Exception as e:
            issues.append(f"设备注册检查失败: {e}")

        # Check 2: 活跃交接操作（event_store）
        try:
            db_file = self.db_path.parent / "events.db"
            if db_file.exists():
                with sqlite3.connect(db_file) as conn:
                    conn.row_factory = sqlite3.Row
                    cursor = conn.execute(
                        """SELECT COUNT(*) as cnt FROM operations
                           WHERE pool_id = ? AND status IN ('pending', 'accepted', 'in_progress')""",
                        (pool_id,),
                    )
                    row = cursor.fetchone()
                    active = row["cnt"] if row else 0
                    if active > 0:
                        issues.append(f"存在 {active} 个活跃交接操作，迁移会冲突")
                checked_sources.append("event_store")
            else:
                issues.append("events.db 不存在，无法检查活跃交接")
        except Exception as e:
            issues.append(f"活跃交接检查失败: {e}")

        # Check 3: ownership 注册（device_telemetry 或独立表）
        try:
            db_file = self.db_path.parent / "device_telemetry.db"
            if db_file.exists():
                with sqlite3.connect(db_file) as conn:
                    conn.row_factory = sqlite3.Row
                    cursor = conn.execute(
                        """SELECT COUNT(*) as cnt
                           FROM devices WHERE pool_key = ? AND is_active = 1""",
                        (pool_id,),
                    )
                    row = cursor.fetchone()
                    device_count = row["cnt"] if row else 0
                    if device_count == 0:
                        issues.append("该池无已注册设备，无法确认工作负载归属")
            else:
                issues.append("device_telemetry.db 不存在，无法检查设备归属")
        except Exception as e:
            issues.append(f"设备归属检查失败: {e}")

        status = "READY" if not issues else "NOT_READY"
        if not checked_sources:
            status = "NOT_CONFIGURED"

        readiness = {
            "poolId": pool_id,
            "isReady": status == "READY",
            "status": status,
            "issues": issues,
            "checkedSources": checked_sources,
            "checkedAt": datetime.now(timezone.utc).isoformat(),
        }

        return readiness

    def get_fallback_plan(self, pool_id: str) -> Dict:
        """Get fallback plan for a pool.

        Returns steps to revert to v1.0 behavior if needed.
        """
        return {
            "poolId": pool_id,
            "fallbackSteps": [
                {
                    "step": 1,
                    "action": "disable_v2_triggers",
                    "description": "禁用所有 v2.0 触发器",
                },
                {
                    "step": 2,
                    "action": "enable_legacy_cronjob",
                    "description": "恢复旧版 CronJob",
                },
                {
                    "step": 3,
                    "action": "restore_direct_write",
                    "description": "恢复控制台直接写入权限",
                },
                {
                    "step": 4,
                    "action": "verify_no_dual_write",
                    "description": "验证无双写冲突",
                },
            ],
            "generatedAt": datetime.now(timezone.utc).isoformat(),
        }


# Global instance
_unified_trigger: Optional[UnifiedTrigger] = None


def get_unified_trigger(db_path: Path) -> UnifiedTrigger:
    """Get or create the global unified trigger instance."""
    global _unified_trigger
    if _unified_trigger is None:
        _unified_trigger = UnifiedTrigger(db_path)
    return _unified_trigger