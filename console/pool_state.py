"""Pool state management for TrainInfer v2.0.

Implements CAS (Compare-And-Swap), Lease-based coordination, and epoch tracking
for resource pool state management. Ensures single-writer semantics and
crash recovery.
"""

import hashlib
import json
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo


class PoolStateError(Exception):
    """Base exception for pool state errors."""
    pass


class LeaseLostError(PoolStateError):
    """Raised when lease is lost during operation."""
    pass


class StaleVersionError(PoolStateError):
    """Raised when CAS fails due to version mismatch."""
    pass


class PoolStateManager:
    """Manages pool state with CAS, Lease, and epoch tracking."""

    def __init__(self, db_path: Path, lease_duration_seconds: int = 30):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.lease_duration = lease_duration_seconds
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Pool state table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pool_state (
                    pool_id TEXT PRIMARY KEY,
                    owner_id TEXT,
                    epoch INTEGER NOT NULL DEFAULT 0,
                    active_operation_id TEXT,
                    phase TEXT,
                    phase_started_at TEXT,
                    deadline TEXT,
                    source_uid TEXT,
                    target_uid TEXT,
                    policy_hash TEXT,
                    last_seq INTEGER DEFAULT 0,
                    last_error TEXT,
                    pending_event TEXT,
                    desired_replicas INTEGER,
                    observed_replicas INTEGER,
                    gate_version TEXT,
                    last_heartbeat TEXT,
                    lease_expires_at TEXT,
                    version INTEGER NOT NULL DEFAULT 1,
                    updated_at TEXT NOT NULL
                )
            """)

            # Lease table for leader election
            conn.execute("""
                CREATE TABLE IF NOT EXISTS leases (
                    pool_id TEXT PRIMARY KEY,
                    holder_id TEXT NOT NULL,
                    epoch INTEGER NOT NULL,
                    acquired_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    renewed_at TEXT
                )
            """)

            # Operation history for recovery
            conn.execute("""
                CREATE TABLE IF NOT EXISTS operation_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    operation_id TEXT NOT NULL,
                    pool_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    phase TEXT,
                    epoch INTEGER,
                    request_id TEXT,
                    status TEXT NOT NULL,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    UNIQUE(operation_id, action, epoch)
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_pool_state_heartbeat
                ON pool_state(last_heartbeat)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_leases_expires
                ON leases(expires_at)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_operation_log_pool
                ON operation_log(pool_id, created_at DESC)
            """)

    def initialize_pool(self, pool_id: str, desired_replicas: int = 0) -> Dict:
        """Initialize a new pool."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR IGNORE INTO pool_state
                   (pool_id, epoch, desired_replicas, observed_replicas,
                    version, updated_at)
                   VALUES (?, 0, ?, 0, 1, ?)""",
                (pool_id, desired_replicas, now)
            )

        return self.get_pool_state(pool_id)

    def get_pool_state(self, pool_id: str) -> Optional[Dict]:
        """Get current pool state."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM pool_state WHERE pool_id = ?", (pool_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            state = dict(row)
            if state.get("pending_event"):
                state["pending_event"] = json.loads(state["pending_event"])

            return state

    def acquire_lease(self, pool_id: str, holder_id: str) -> Tuple[bool, Dict]:
        """Attempt to acquire or renew lease for a pool.

        Returns:
            Tuple of (success, lease_info)
        """
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        expires_at = now.timestamp() + self.lease_duration
        expires_iso = datetime.fromtimestamp(expires_at, tz=timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Try to get existing lease
            cursor = conn.execute(
                "SELECT * FROM leases WHERE pool_id = ?", (pool_id,)
            )
            row = cursor.fetchone()

            if row:
                lease = dict(row)
                current_holder = lease["holder_id"]
                expires = lease["expires_at"]

                # Check if lease is expired
                if expires < now_iso:
                    # Lease expired, can take over
                    new_epoch = lease["epoch"] + 1
                    conn.execute(
                        """UPDATE leases
                           SET holder_id = ?, epoch = ?, acquired_at = ?,
                               expires_at = ?, renewed_at = ?
                           WHERE pool_id = ?""",
                        (holder_id, new_epoch, now_iso, expires_iso, now_iso, pool_id)
                    )

                    # Update pool state with new epoch
                    conn.execute(
                        """UPDATE pool_state
                           SET epoch = ?, owner_id = ?, version = version + 1,
                               updated_at = ?
                           WHERE pool_id = ?""",
                        (new_epoch, holder_id, now_iso, pool_id)
                    )

                    return True, {"holder_id": holder_id, "epoch": new_epoch}

                # Lease held by someone else
                if current_holder != holder_id:
                    return False, lease

                # We hold the lease, renew it
                conn.execute(
                    """UPDATE leases
                       SET expires_at = ?, renewed_at = ?
                       WHERE pool_id = ?""",
                    (expires_iso, now_iso, pool_id)
                )

                return True, {"holder_id": holder_id, "epoch": lease["epoch"]}

            # No existing lease, create new one
            conn.execute(
                """INSERT INTO leases
                   (pool_id, holder_id, epoch, acquired_at, expires_at, renewed_at)
                   VALUES (?, ?, 0, ?, ?, ?)""",
                (pool_id, holder_id, now_iso, expires_iso, now_iso)
            )

            # Update pool state
            conn.execute(
                """UPDATE pool_state
                   SET owner_id = ?, version = version + 1, updated_at = ?
                   WHERE pool_id = ?""",
                (holder_id, now_iso, pool_id)
            )

            return True, {"holder_id": holder_id, "epoch": 0}

    def release_lease(self, pool_id: str, holder_id: str) -> bool:
        """Release lease for a pool."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                """DELETE FROM leases
                   WHERE pool_id = ? AND holder_id = ?""",
                (pool_id, holder_id)
            )
            return cursor.rowcount > 0

    def check_lease(self, pool_id: str, holder_id: str) -> Tuple[bool, int]:
        """Check if holder still has valid lease.

        Returns:
            Tuple of (has_lease, current_epoch)
        """
        now_iso = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM leases WHERE pool_id = ? AND holder_id = ?",
                (pool_id, holder_id)
            )
            row = cursor.fetchone()

            if not row:
                return False, -1

            lease = dict(row)

            # Check if expired
            if lease["expires_at"] < now_iso:
                return False, lease["epoch"]

            return True, lease["epoch"]

    def cas_update_state(
        self,
        pool_id: str,
        expected_version: int,
        updates: Dict,
        holder_id: Optional[str] = None,
    ) -> Tuple[bool, Optional[Dict]]:
        """Compare-and-swap update of pool state.

        Args:
            pool_id: Pool identifier
            expected_version: Expected current version
            updates: Fields to update
            holder_id: If provided, verify lease holder

        Returns:
            Tuple of (success, new_state)
        """
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            # Verify lease if holder_id provided
            if holder_id:
                has_lease, current_epoch = self.check_lease(pool_id, holder_id)
                if not has_lease:
                    raise LeaseLostError(f"Lease lost for pool {pool_id}")

            # CAS update
            set_clauses = []
            params = []

            for field, value in updates.items():
                set_clauses.append(f"{field} = ?")
                params.append(value)

            set_clauses.append("version = version + 1")
            set_clauses.append("updated_at = ?")
            params.append(now)
            params.append(pool_id)
            params.append(expected_version)

            cursor = conn.execute(
                f"""UPDATE pool_state
                    SET {', '.join(set_clauses)}
                    WHERE pool_id = ? AND version = ?""",
                params
            )

            if cursor.rowcount == 0:
                # Version mismatch
                current_state = self.get_pool_state(pool_id)
                if current_state:
                    raise StaleVersionError(
                        f"Version mismatch: expected {expected_version}, "
                        f"actual {current_state['version']}"
                    )
                return False, None

            # Return new state
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM pool_state WHERE pool_id = ?", (pool_id,)
            )
            row = cursor.fetchone()

            if row:
                state = dict(row)
                if state.get("pending_event"):
                    state["pending_event"] = json.loads(state["pending_event"])
                return True, state

            return True, None

    def start_operation(
        self,
        pool_id: str,
        operation_id: str,
        target: str,
        source_uid: str,
        target_uid: str,
        policy_hash: str,
        deadline: str,
        holder_id: str,
    ) -> Tuple[bool, Optional[Dict]]:
        """Start a new operation on a pool.

        Only one operation can be active per pool at a time.

        Returns:
            Tuple of (success, new_state)
        """
        # Check if operation already active
        state = self.get_pool_state(pool_id)
        if not state:
            raise PoolStateError(f"Pool {pool_id} not found")

        if state["active_operation_id"]:
            if state["active_operation_id"] == operation_id:
                # Same operation, return current state
                return True, state
            else:
                # Different operation active
                return False, state

        now = datetime.now(timezone.utc).isoformat()

        updates = {
            "active_operation_id": operation_id,
            "phase": "PREFLIGHT",
            "phase_started_at": now,
            "deadline": deadline,
            "source_uid": source_uid,
            "target_uid": target_uid,
            "policy_hash": policy_hash,
            "last_seq": 0,
        }

        return self.cas_update_state(
            pool_id,
            state["version"],
            updates,
            holder_id=holder_id,
        )

    def complete_operation(
        self,
        pool_id: str,
        operation_id: str,
        final_status: str,
        holder_id: str,
    ) -> Tuple[bool, Optional[Dict]]:
        """Complete an operation and release the pool.

        Args:
            pool_id: Pool identifier
            operation_id: Operation to complete
            final_status: Final status (succeeded, failed, rolled_back, etc.)
            holder_id: Lease holder

        Returns:
            Tuple of (success, new_state)
        """
        state = self.get_pool_state(pool_id)
        if not state:
            raise PoolStateError(f"Pool {pool_id} not found")

        if state["active_operation_id"] != operation_id:
            return False, state

        now = datetime.now(timezone.utc).isoformat()

        updates = {
            "active_operation_id": None,
            "phase": final_status,
            "last_error": None if final_status == "succeeded" else state.get("last_error"),
        }

        return self.cas_update_state(
            pool_id,
            state["version"],
            updates,
            holder_id=holder_id,
        )

    def log_operation_action(
        self,
        operation_id: str,
        pool_id: str,
        action: str,
        phase: Optional[str] = None,
        epoch: Optional[int] = None,
        request_id: Optional[str] = None,
        status: str = "started",
        error: Optional[str] = None,
    ) -> bool:
        """Log an operation action for recovery.

        This creates a durable record that can be used to recover
        from crashes. The action is idempotent based on
        (operation_id, action, epoch).
        """
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """INSERT OR IGNORE INTO operation_log
                       (operation_id, pool_id, action, phase, epoch,
                        request_id, status, error, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (operation_id, pool_id, action, phase, epoch,
                     request_id, status, error, now)
                )
                return True
            except sqlite3.IntegrityError:
                # Already logged, idempotent
                return True

    def get_operation_log(
        self,
        operation_id: str,
        limit: int = 100,
    ) -> List[Dict]:
        """Get operation log for recovery."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM operation_log
                   WHERE operation_id = ?
                   ORDER BY created_at ASC
                   LIMIT ?""",
                (operation_id, limit)
            )
            rows = cursor.fetchall()

            return [dict(row) for row in rows]

    def recover_pending_operations(self, pool_id: str) -> List[Dict]:
        """Recover pending operations after crash.

        Returns list of operations that were in progress and need recovery.
        """
        state = self.get_pool_state(pool_id)
        if not state or not state["active_operation_id"]:
            return []

        # Get operation log
        log = self.get_operation_log(state["active_operation_id"])

        return [{
            "operation_id": state["active_operation_id"],
            "phase": state["phase"],
            "epoch": state["epoch"],
            "deadline": state["deadline"],
            "log": log,
        }]

    def increment_epoch(self, pool_id: str, holder_id: str) -> int:
        """Increment epoch for a pool (called when taking over leadership).

        Returns:
            New epoch number
        """
        state = self.get_pool_state(pool_id)
        if not state:
            raise PoolStateError(f"Pool {pool_id} not found")

        new_epoch = state["epoch"] + 1
        now = datetime.now(timezone.utc).isoformat()

        self.cas_update_state(
            pool_id,
            state["version"],
            {"epoch": new_epoch, "owner_id": holder_id},
            holder_id=holder_id,
        )

        return new_epoch

    def list_pools(self) -> List[Dict]:
        """List all pools."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM pool_state ORDER BY pool_id"
            )
            rows = cursor.fetchall()

            pools = []
            for row in rows:
                pool = dict(row)
                if pool.get("pending_event"):
                    pool["pending_event"] = json.loads(pool["pending_event"])
                pools.append(pool)

            return pools


# Global instance
_pool_state_manager: Optional[PoolStateManager] = None


def get_pool_state_manager(
    db_path: Path,
    lease_duration_seconds: int = 30,
) -> PoolStateManager:
    """Get or create the global pool state manager instance."""
    global _pool_state_manager
    if _pool_state_manager is None:
        _pool_state_manager = PoolStateManager(db_path, lease_duration_seconds)
    return _pool_state_manager