"""Event store for TrainInfer v2.0.

Implements event projection and archival with deduplication for handoff operations.
Events are immutable once committed and support replay for auditing.
"""

import hashlib
import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo


class EventStore:
    """SQLite-backed event store with deduplication and archival."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Events table - immutable, append-only
            conn.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    id TEXT PRIMARY KEY,
                    operation_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    pool_id TEXT NOT NULL,
                    epoch INTEGER,
                    phase TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    at TEXT NOT NULL,
                    source_uid TEXT,
                    target_uid TEXT,
                    evidence TEXT,
                    duration_ms INTEGER,
                    error TEXT,
                    request_id TEXT,
                    event_hash TEXT NOT NULL UNIQUE,
                    created_at TEXT NOT NULL,
                    UNIQUE(operation_id, seq)
                )
            """)

            # Operations table - mutable state
            conn.execute("""
                CREATE TABLE IF NOT EXISTS operations (
                    operation_id TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    target TEXT NOT NULL,
                    status TEXT NOT NULL,
                    phase TEXT,
                    submitted_at TEXT NOT NULL,
                    started_at TEXT,
                    finished_at TEXT,
                    deadline TEXT,
                    source_uid TEXT,
                    target_uid TEXT,
                    policy_hash TEXT,
                    epoch INTEGER,
                    last_seq INTEGER DEFAULT 0,
                    request_id TEXT,
                    reason TEXT,
                    parent_operation_id TEXT,
                    error TEXT,
                    updated_at TEXT NOT NULL
                )
            """)

            # Indexes for efficient queries
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_operation
                ON events(operation_id, seq)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_events_pool_time
                ON events(pool_id, at DESC)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_operations_pool_status
                ON operations(pool_id, status)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_operations_time
                ON operations(submitted_at DESC)
            """)

            # Archive table for old events
            conn.execute("""
                CREATE TABLE IF NOT EXISTS event_archive (
                    id TEXT PRIMARY KEY,
                    operation_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    pool_id TEXT NOT NULL,
                    epoch INTEGER,
                    phase TEXT NOT NULL,
                    outcome TEXT NOT NULL,
                    at TEXT NOT NULL,
                    source_uid TEXT,
                    target_uid TEXT,
                    evidence TEXT,
                    duration_ms INTEGER,
                    error TEXT,
                    request_id TEXT,
                    event_hash TEXT NOT NULL,
                    archived_at TEXT NOT NULL
                )
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_archive_operation
                ON event_archive(operation_id, seq)
            """)

    def commit_event(self, event: Dict) -> Dict:
        """Commit an event to the store.

        Events are immutable. If an event with the same hash already exists,
        it is ignored (deduplication). If an event with the same operation_id
        and seq exists but with different content, it is rejected.

        Args:
            event: Event dictionary

        Returns:
            Committed event with id and created_at

        Raises:
            ValueError: If event is invalid or conflicts with existing event
        """
        # Validate required fields
        required = ["operationId", "seq", "poolId", "phase", "outcome", "at"]
        for field in required:
            if field not in event:
                raise ValueError(f"Missing required field: {field}")

        # Calculate event hash for deduplication
        event_hash = self._calculate_hash(event)

        # Generate event ID
        event_id = f"{event['operationId']}:{event['seq']}"
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            # Check for duplicate with same hash (idempotent)
            cursor = conn.execute(
                "SELECT id FROM events WHERE event_hash = ?",
                (event_hash,)
            )
            if cursor.fetchone():
                # Exact duplicate, ignore
                return self._get_event(event_id)

            # Check for conflict (same operation_id + seq but different content)
            cursor = conn.execute(
                "SELECT id, event_hash FROM events WHERE operation_id = ? AND seq = ?",
                (event["operationId"], event["seq"])
            )
            row = cursor.fetchone()
            if row:
                existing_id, existing_hash = row
                if existing_hash != event_hash:
                    raise ValueError(
                        f"Event conflict: operation {event['operationId']} seq {event['seq']} "
                        f"already exists with different content"
                    )
                # Same content, return existing
                return self._get_event(existing_id)

            # Insert new event
            conn.execute(
                """INSERT INTO events
                   (id, operation_id, seq, pool_id, epoch, phase, outcome, at,
                    source_uid, target_uid, evidence, duration_ms, error, request_id,
                    event_hash, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    event_id,
                    event["operationId"],
                    event["seq"],
                    event["poolId"],
                    event.get("epoch"),
                    event["phase"],
                    event["outcome"],
                    event["at"],
                    event.get("sourceUid"),
                    event.get("targetUid"),
                    json.dumps(event.get("evidence", {})),
                    event.get("durationMs"),
                    event.get("error"),
                    event.get("requestId"),
                    event_hash,
                    now,
                )
            )

        return self._get_event(event_id)

    def get_event(self, event_id: str) -> Optional[Dict]:
        """Get a single event by ID."""
        return self._get_event(event_id)

    def _get_event(self, event_id: str) -> Optional[Dict]:
        """Internal helper to get event by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM events WHERE id = ?", (event_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            event = dict(row)
            if event.get("evidence"):
                event["evidence"] = json.loads(event["evidence"])

            return event

    def list_events(
        self,
        operation_id: Optional[str] = None,
        pool_id: Optional[str] = None,
        phase: Optional[str] = None,
        after_seq: Optional[int] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict]:
        """List events with optional filters."""
        query = "SELECT * FROM events WHERE 1=1"
        params = []

        if operation_id:
            query += " AND operation_id = ?"
            params.append(operation_id)
        if pool_id:
            query += " AND pool_id = ?"
            params.append(pool_id)
        if phase:
            query += " AND phase = ?"
            params.append(phase)
        if after_seq is not None:
            query += " AND seq > ?"
            params.append(after_seq)

        query += " ORDER BY at ASC LIMIT ? OFFSET ?"
        params.extend([limit, offset])

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            events = []
            for row in rows:
                event = dict(row)
                if event.get("evidence"):
                    event["evidence"] = json.loads(event["evidence"])
                events.append(event)

            return events

    def create_operation(self, operation: Dict) -> Dict:
        """Create a new operation."""
        required = ["operationId", "poolId", "target", "status", "submittedAt"]
        for field in required:
            if field not in operation:
                raise ValueError(f"Missing required field: {field}")

        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO operations
                   (operation_id, pool_id, target, status, phase,
                    submitted_at, started_at, finished_at, deadline,
                    source_uid, target_uid, policy_hash, epoch, last_seq,
                    request_id, reason, parent_operation_id, error, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    operation["operationId"],
                    operation["poolId"],
                    operation["target"],
                    operation["status"],
                    operation.get("phase"),
                    operation["submittedAt"],
                    operation.get("startedAt"),
                    operation.get("finishedAt"),
                    operation.get("deadline"),
                    operation.get("sourceUid"),
                    operation.get("targetUid"),
                    operation.get("policyHash"),
                    operation.get("epoch"),
                    operation.get("lastSeq", 0),
                    operation.get("requestId"),
                    operation.get("reason"),
                    operation.get("parentOperationId"),
                    operation.get("error"),
                    now,
                )
            )

        return self._get_operation(operation["operationId"])

    def update_operation(self, operation_id: str, updates: Dict) -> bool:
        """Update an operation."""
        now = datetime.now(timezone.utc).isoformat()

        # Build update clause
        set_clauses = []
        params = []

        for field in ["status", "phase", "startedAt", "finishedAt", "deadline",
                      "sourceUid", "targetUid", "policyHash", "epoch", "lastSeq",
                      "requestId", "reason", "parentOperationId", "error"]:
            if field in updates:
                set_clauses.append(f"{field} = ?")
                params.append(updates[field])

        if not set_clauses:
            return False

        set_clauses.append("updated_at = ?")
        params.append(now)
        params.append(operation_id)

        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                f"UPDATE operations SET {', '.join(set_clauses)} WHERE operation_id = ?",
                params
            )
            return cursor.rowcount > 0

    def get_operation(self, operation_id: str) -> Optional[Dict]:
        """Get a single operation by ID."""
        return self._get_operation(operation_id)

    def _get_operation(self, operation_id: str) -> Optional[Dict]:
        """Internal helper to get operation by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM operations WHERE operation_id = ?", (operation_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            return dict(row)

    def list_operations(
        self,
        pool_id: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict]:
        """List operations with optional filters."""
        query = "SELECT * FROM operations WHERE 1=1"
        params = []

        if pool_id:
            query += " AND pool_id = ?"
            params.append(pool_id)
        if status:
            query += " AND status = ?"
            params.append(status)

        query += " ORDER BY submitted_at DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            return [dict(row) for row in rows]

    def archive_events(self, older_than: datetime) -> int:
        """Archive events older than the given timestamp.

        Returns:
            Number of events archived
        """
        now = datetime.now(timezone.utc).isoformat()
        cutoff = older_than.isoformat()

        with sqlite3.connect(self.db_path) as conn:
            # Get events to archive
            cursor = conn.execute(
                "SELECT * FROM events WHERE created_at < ?",
                (cutoff,)
            )
            rows = cursor.fetchall()

            if not rows:
                return 0

            # Insert into archive
            for row in rows:
                conn.execute(
                    """INSERT OR IGNORE INTO event_archive
                       (id, operation_id, seq, pool_id, epoch, phase, outcome, at,
                        source_uid, target_uid, evidence, duration_ms, error, request_id,
                        event_hash, archived_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        row["id"],
                        row["operation_id"],
                        row["seq"],
                        row["pool_id"],
                        row["epoch"],
                        row["phase"],
                        row["outcome"],
                        row["at"],
                        row["source_uid"],
                        row["target_uid"],
                        row["evidence"],
                        row["duration_ms"],
                        row["error"],
                        row["request_id"],
                        row["event_hash"],
                        now,
                    )
                )

            # Delete from events
            cursor = conn.execute(
                "DELETE FROM events WHERE created_at < ?",
                (cutoff,)
            )

            return cursor.rowcount

    def _calculate_hash(self, data: Dict) -> str:
        """Calculate SHA256 hash of event data for deduplication."""
        # Remove fields that shouldn't affect the hash
        hash_data = {k: v for k, v in data.items() if k not in ["id", "created_at"]}
        serialized = json.dumps(hash_data, sort_keys=True)
        return hashlib.sha256(serialized.encode()).hexdigest()


# Global instance
_event_store: Optional[EventStore] = None


def get_event_store(db_path: Path) -> EventStore:
    """Get or create the global event store instance."""
    global _event_store
    if _event_store is None:
        _event_store = EventStore(db_path)
    return _event_store