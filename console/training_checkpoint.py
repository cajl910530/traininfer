"""Training checkpoint and resume management for TrainInfer v2.0.

Implements real training pause/resume with checkpoint validation,
state preservation, and recovery mechanisms.
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional


class TrainingCheckpoint:
    """Manages training checkpoints and resume operations."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Training sessions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS training_sessions (
                    session_id TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL,
                    model_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    paused_at TEXT,
                    resumed_at TEXT,
                    completed_at TEXT,
                    total_steps INTEGER,
                    current_step INTEGER DEFAULT 0,
                    checkpoint_path TEXT,
                    config TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Checkpoints
            conn.execute("""
                CREATE TABLE IF NOT EXISTS checkpoints (
                    checkpoint_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    step INTEGER NOT NULL,
                    epoch INTEGER,
                    checkpoint_path TEXT NOT NULL,
                    metadata TEXT,
                    validated BOOLEAN DEFAULT 0,
                    validation_error TEXT,
                    size_bytes INTEGER,
                    created_at TEXT NOT NULL
                )
            """)

            # Pause/resume events
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pause_events (
                    event_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    reason TEXT,
                    step INTEGER,
                    timestamp TEXT NOT NULL,
                    details TEXT
                )
            """)

            # Recovery logs
            conn.execute("""
                CREATE TABLE IF NOT EXISTS recovery_logs (
                    recovery_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    from_checkpoint TEXT NOT NULL,
                    to_step INTEGER,
                    success BOOLEAN NOT NULL,
                    error_message TEXT,
                    duration_seconds REAL,
                    recovered_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_checkpoints_session
                ON checkpoints(session_id, step)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_pause_events_session
                ON pause_events(session_id, timestamp)
            """)

    def create_session(
        self,
        session_id: str,
        job_id: str,
        model_name: str,
        total_steps: Optional[int] = None,
        config: Optional[Dict] = None,
    ) -> Dict:
        """Create a training session."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO training_sessions
                   (session_id, job_id, model_name, status, started_at,
                    total_steps, config, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (session_id, job_id, model_name, "running", now,
                 total_steps, json.dumps(config) if config else None, now)
            )

        return {
            "sessionId": session_id,
            "jobId": job_id,
            "modelName": model_name,
            "status": "running",
            "startedAt": now,
        }

    def save_checkpoint(
        self,
        session_id: str,
        step: int,
        checkpoint_path: str,
        epoch: Optional[int] = None,
        metadata: Optional[Dict] = None,
        size_bytes: Optional[int] = None,
    ) -> Dict:
        """Save a training checkpoint."""
        checkpoint_id = f"ckpt-{session_id}-step{step}"
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO checkpoints
                   (checkpoint_id, session_id, step, epoch, checkpoint_path,
                    metadata, size_bytes, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (checkpoint_id, session_id, step, epoch, checkpoint_path,
                 json.dumps(metadata) if metadata else None, size_bytes, now)
            )

            # Update session current step
            conn.execute(
                """UPDATE training_sessions
                   SET current_step = ?, checkpoint_path = ?
                   WHERE session_id = ?""",
                (step, checkpoint_path, session_id)
            )

        return {
            "checkpointId": checkpoint_id,
            "sessionId": session_id,
            "step": step,
            "checkpointPath": checkpoint_path,
        }

    def validate_checkpoint(self, checkpoint_id: str) -> Dict:
        """Validate a checkpoint for resumption.
        
        Issue #6 fix: 校验不得修改原始预期文件大小和摘要。
        同一个损坏文件连续校验100次都必须失败。
        """
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM checkpoints WHERE checkpoint_id = ?",
                (checkpoint_id,)
            )
            row = cursor.fetchone()

            if not row:
                return {
                    "valid": False,
                    "error": "Checkpoint not found",
                }

            checkpoint = dict(row)
            
            # 读取原始预期值（不修改）
            original_size_bytes = checkpoint.get("size_bytes")

            # Basic validation: check if path exists
            checkpoint_path = Path(checkpoint["checkpoint_path"])
            path_exists = checkpoint_path.exists()

            # Issue 6 fix: reject zero-byte / empty files.
            # A zero-byte "checkpoint" is a failed/partial write and must not
            # pass validation; the caller (resume_training) relies on this to
            # refuse recovery from a corrupt checkpoint.
            error_message: Optional[str] = None
            is_valid = path_exists
            actual_size: Optional[int] = None
            if path_exists:
                try:
                    actual_size = checkpoint_path.stat().st_size
                except OSError as exc:
                    error_message = f"Cannot stat checkpoint file: {exc}"
                    is_valid = False
                else:
                    if actual_size == 0:
                        error_message = "Checkpoint file is empty (0 bytes)"
                        is_valid = False
                    elif (original_size_bytes is not None
                          and actual_size != original_size_bytes):
                        # Recorded size disagrees with the file on disk:
                        # treat as corrupt rather than silently trusting it.
                        error_message = (
                            f"Checkpoint size mismatch: recorded "
                            f"{original_size_bytes} bytes, on disk "
                            f"{actual_size} bytes"
                        )
                        is_valid = False

            # Issue #6 fix: 不更新 size_bytes 字段，保持原始预期值不变
            # 只更新 validated 和 validation_error 字段
            conn.execute(
                """UPDATE checkpoints
                   SET validated = ?, validation_error = ?
                   WHERE checkpoint_id = ?""",
                (1 if is_valid else 0,
                 error_message if not is_valid else None,
                 checkpoint_id)
            )

        if not is_valid and error_message is None:
            error_message = "Checkpoint path does not exist"

        return {
            "checkpointId": checkpoint_id,
            "valid": is_valid,
            "step": checkpoint["step"],
            "error": error_message,
        }

    def pause_training(
        self,
        session_id: str,
        reason: str,
        current_step: Optional[int] = None,
        details: Optional[Dict] = None,
    ) -> Dict:
        """Pause a training session."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM training_sessions WHERE session_id = ?",
                (session_id,)
            )
            row = cursor.fetchone()

            if not row:
                raise ValueError(f"Session {session_id} not found")

            session = dict(row)
            step = current_step if current_step is not None else session["current_step"]

            # Update session status
            conn.execute(
                """UPDATE training_sessions
                   SET status = 'paused', paused_at = ?
                   WHERE session_id = ?""",
                (now, session_id)
            )

            # Record pause event
            event_id = f"pause-{session_id}-{int(time.time())}"
            conn.execute(
                """INSERT INTO pause_events
                   (event_id, session_id, event_type, reason, step, timestamp, details)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (event_id, session_id, "pause", reason, step, now,
                 json.dumps(details) if details else None)
            )

        return {
            "sessionId": session_id,
            "status": "paused",
            "pausedAt": now,
            "step": step,
            "reason": reason,
        }

    def resume_training(
        self,
        session_id: str,
        checkpoint_id: Optional[str] = None,
        reason: str = "manual_resume",
    ) -> Dict:
        """Resume a paused training session."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Get session
            cursor = conn.execute(
                "SELECT * FROM training_sessions WHERE session_id = ?",
                (session_id,)
            )
            row = cursor.fetchone()

            if not row:
                raise ValueError(f"Session {session_id} not found")

            session = dict(row)

            # If no checkpoint specified, use latest
            if not checkpoint_id:
                cursor = conn.execute(
                    """SELECT checkpoint_id FROM checkpoints
                       WHERE session_id = ? AND validated = 1
                       ORDER BY step DESC LIMIT 1""",
                    (session_id,)
                )
                ckpt_row = cursor.fetchone()
                if ckpt_row:
                    checkpoint_id = ckpt_row["checkpoint_id"]

            # Validate checkpoint if specified
            resume_step = session["current_step"]
            if checkpoint_id:
                validation = self.validate_checkpoint(checkpoint_id)
                if not validation["valid"]:
                    raise ValueError(f"Checkpoint validation failed: {validation['error']}")
                resume_step = validation["step"]

            # Update session status
            conn.execute(
                """UPDATE training_sessions
                   SET status = 'running', resumed_at = ?
                   WHERE session_id = ?""",
                (now, session_id)
            )

            # Record resume event
            event_id = f"resume-{session_id}-{int(time.time())}"
            conn.execute(
                """INSERT INTO pause_events
                   (event_id, session_id, event_type, reason, step, timestamp, details)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (event_id, session_id, "resume", reason, resume_step, now,
                 json.dumps({"checkpointId": checkpoint_id}))
            )

        return {
            "sessionId": session_id,
            "status": "running",
            "resumedAt": now,
            "resumeStep": resume_step,
            "checkpointId": checkpoint_id,
        }

    def record_recovery(
        self,
        session_id: str,
        from_checkpoint: str,
        to_step: Optional[int] = None,
        success: bool = True,
        error_message: Optional[str] = None,
        duration_seconds: Optional[float] = None,
    ) -> Dict:
        """Record a recovery operation."""
        recovery_id = f"recovery-{session_id}-{int(time.time())}"
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO recovery_logs
                   (recovery_id, session_id, from_checkpoint, to_step,
                    success, error_message, duration_seconds, recovered_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (recovery_id, session_id, from_checkpoint, to_step,
                 success, error_message, duration_seconds, now)
            )

        return {
            "recoveryId": recovery_id,
            "sessionId": session_id,
            "success": success,
        }

    def get_session(self, session_id: str) -> Optional[Dict]:
        """Get a training session."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM training_sessions WHERE session_id = ?",
                (session_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            session = dict(row)
            if session.get("config"):
                session["config"] = json.loads(session["config"])

            return session

    def list_checkpoints(self, session_id: str) -> List[Dict]:
        """List checkpoints for a session."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM checkpoints
                   WHERE session_id = ?
                   ORDER BY step DESC""",
                (session_id,)
            )
            rows = cursor.fetchall()

            checkpoints = []
            for row in rows:
                checkpoint = dict(row)
                if checkpoint.get("metadata"):
                    checkpoint["metadata"] = json.loads(checkpoint["metadata"])
                checkpoints.append(checkpoint)

            return checkpoints

    def get_pause_history(self, session_id: str) -> List[Dict]:
        """Get pause/resume history for a session."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM pause_events
                   WHERE session_id = ?
                   ORDER BY timestamp DESC""",
                (session_id,)
            )
            rows = cursor.fetchall()

            events = []
            for row in rows:
                event = dict(row)
                if event.get("details"):
                    event["details"] = json.loads(event["details"])
                events.append(event)

            return events

    def list_sessions(
        self,
        status: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict]:
        """List training sessions."""
        query = "SELECT * FROM training_sessions"
        params = []

        if status:
            query += " WHERE status = ?"
            params.append(status)

        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            sessions = []
            for row in rows:
                session = dict(row)
                if session.get("config"):
                    session["config"] = json.loads(session["config"])
                sessions.append(session)

            return sessions


# Global instance
_training_checkpoint: Optional[TrainingCheckpoint] = None


def get_training_checkpoint(db_path: Path) -> TrainingCheckpoint:
    """Get or create the global training checkpoint instance."""
    global _training_checkpoint
    if _training_checkpoint is None:
        _training_checkpoint = TrainingCheckpoint(db_path)
    return _training_checkpoint