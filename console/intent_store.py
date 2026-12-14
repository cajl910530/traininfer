"""Intent inbox storage for TrainInfer v2.0.

Implements the intent submission pattern where console only submits intents,
and the Go coordinator is the only component with write permissions to K8s resources.
"""

import json
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo

ZONE = ZoneInfo("Asia/Shanghai")


class IntentStore:
    """SQLite-backed intent inbox storage."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS intents (
                    id TEXT PRIMARY KEY,
                    tenant TEXT NOT NULL,
                    pool TEXT NOT NULL,
                    intent_type TEXT NOT NULL,
                    target TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    submitted_at TEXT NOT NULL,
                    processed_at TEXT,
                    error TEXT,
                    idempotency_key TEXT UNIQUE,
                    request_hash TEXT NOT NULL,
                    metadata TEXT
                )
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_intents_pool 
                ON intents(pool, status)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_intents_tenant 
                ON intents(tenant, submitted_at DESC)
            """)

    def submit_intent(
        self,
        tenant: str,
        pool: str,
        intent_type: str,
        target: str,
        idempotency_key: Optional[str] = None,
        metadata: Optional[Dict] = None,
    ) -> Dict:
        """Submit a new intent to the inbox.

        Args:
            tenant: Tenant identifier
            pool: Resource pool identifier
            intent_type: Type of intent (e.g., 'handoff', 'scale')
            target: Target workload or action
            idempotency_key: Optional idempotency key (auto-generated if not provided)
            metadata: Optional metadata dictionary

        Returns:
            Intent record dictionary

        Raises:
            ValueError: If idempotency key conflict with different content
        """
        if idempotency_key is None:
            idempotency_key = str(uuid.uuid4())

        # Calculate request hash for idempotency check
        request_data = {
            "tenant": tenant,
            "pool": pool,
            "intent_type": intent_type,
            "target": target,
            "metadata": metadata or {},
        }
        request_hash = self._hash_request(request_data)

        intent_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            # Check for idempotency conflict
            cursor = conn.execute(
                "SELECT id, request_hash FROM intents WHERE idempotency_key = ?",
                (idempotency_key,)
            )
            row = cursor.fetchone()

            if row:
                existing_id, existing_hash = row
                if existing_hash != request_hash:
                    raise ValueError(
                        f"Idempotency key conflict: same key with different content "
                        f"(existing: {existing_id})"
                    )
                # Same key and content, return existing intent
                return self._get_intent(existing_id)

            # Insert new intent
            conn.execute(
                """INSERT INTO intents 
                   (id, tenant, pool, intent_type, target, status, 
                    submitted_at, idempotency_key, request_hash, metadata)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    intent_id,
                    tenant,
                    pool,
                    intent_type,
                    target,
                    "pending",
                    now,
                    idempotency_key,
                    request_hash,
                    json.dumps(metadata or {}),
                )
            )

        return self._get_intent(intent_id)

    def get_intent(self, intent_id: str) -> Optional[Dict]:
        """Get a single intent by ID."""
        return self._get_intent(intent_id)

    def _get_intent(self, intent_id: str) -> Optional[Dict]:
        """Internal helper to get intent by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM intents WHERE id = ?", (intent_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            intent = dict(row)
            if intent.get("metadata"):
                intent["metadata"] = json.loads(intent["metadata"])

            return intent

    def list_intents(
        self,
        tenant: Optional[str] = None,
        pool: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Dict]:
        """List intents with optional filters."""
        query = "SELECT * FROM intents WHERE 1=1"
        params = []

        if tenant:
            query += " AND tenant = ?"
            params.append(tenant)
        if pool:
            query += " AND pool = ?"
            params.append(pool)
        if status:
            query += " AND status = ?"
            params.append(status)

        query += " ORDER BY submitted_at DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            intents = []
            for row in rows:
                intent = dict(row)
                if intent.get("metadata"):
                    intent["metadata"] = json.loads(intent["metadata"])
                intents.append(intent)

            return intents

    def update_intent_status(
        self,
        intent_id: str,
        status: str,
        error: Optional[str] = None,
    ) -> bool:
        """Update intent status (called by coordinator)."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                """UPDATE intents 
                   SET status = ?, processed_at = ?, error = ?
                   WHERE id = ?""",
                (status, now, error, intent_id)
            )
            return cursor.rowcount > 0

    def get_pending_intents(self, pool: Optional[str] = None, limit: int = 10) -> List[Dict]:
        """Get pending intents for coordinator to process."""
        query = "SELECT * FROM intents WHERE status = 'pending'"
        params = []

        if pool:
            query += " AND pool = ?"
            params.append(pool)

        query += " ORDER BY submitted_at ASC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            intents = []
            for row in rows:
                intent = dict(row)
                if intent.get("metadata"):
                    intent["metadata"] = json.loads(intent["metadata"])
                intents.append(intent)

            return intents

    def _hash_request(self, data: Dict) -> str:
        """Calculate hash of request data for idempotency."""
        import hashlib
        serialized = json.dumps(data, sort_keys=True)
        return hashlib.sha256(serialized.encode()).hexdigest()


# Global instance
_intent_store: Optional[IntentStore] = None


def get_intent_store(db_path: Path) -> IntentStore:
    """Get or create the global intent store instance."""
    global _intent_store
    if _intent_store is None:
        _intent_store = IntentStore(db_path)
    return _intent_store