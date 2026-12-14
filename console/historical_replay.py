"""Historical replay and shadow decision support for TrainInfer v2.0.

Implements replay of historical events for testing and validation,
shadow decision recording for A/B comparison, and decision divergence analysis.
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional


class HistoricalReplay:
    """Manages historical replay and shadow decision support."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Replay sessions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS replay_sessions (
                    session_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    description TEXT,
                    start_time TEXT NOT NULL,
                    end_time TEXT,
                    event_count INTEGER DEFAULT 0,
                    processed_count INTEGER DEFAULT 0,
                    status TEXT NOT NULL,
                    config TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Shadow decisions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS shadow_decisions (
                    decision_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    decision_type TEXT NOT NULL,
                    primary_decision TEXT NOT NULL,
                    shadow_decision TEXT NOT NULL,
                    divergence BOOLEAN NOT NULL,
                    divergence_details TEXT,
                    context TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Decision comparisons
            conn.execute("""
                CREATE TABLE IF NOT EXISTS decision_comparisons (
                    comparison_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    decision_id TEXT NOT NULL,
                    comparison_type TEXT NOT NULL,
                    similarity_score REAL,
                    differences TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Replay events (snapshot of original events)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS replay_events (
                    event_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    original_event_id TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    event_data TEXT NOT NULL,
                    replayed_at TEXT,
                    shadow_result TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_shadow_decisions_session
                ON shadow_decisions(session_id, timestamp)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_shadow_decisions_divergence
                ON shadow_decisions(divergence, timestamp)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_replay_events_session
                ON replay_events(session_id, created_at)
            """)

    def create_replay_session(
        self,
        session_id: str,
        name: str,
        description: Optional[str] = None,
        config: Optional[Dict] = None,
    ) -> Dict:
        """Create a new replay session."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO replay_sessions
                   (session_id, name, description, start_time, status, config, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (session_id, name, description, now, "created",
                 json.dumps(config) if config else None, now)
            )

        return {
            "sessionId": session_id,
            "name": name,
            "status": "created",
            "createdAt": now,
        }

    def start_replay(self, session_id: str) -> Dict:
        """Start replaying events in a session."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE replay_sessions
                   SET status = 'running', start_time = ?
                   WHERE session_id = ?""",
                (now, session_id)
            )

        return {
            "sessionId": session_id,
            "status": "running",
            "startTime": now,
        }

    def import_events(
        self,
        session_id: str,
        events: List[Dict],
    ) -> Dict:
        """Import events from external source for replay."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            for event in events:
                event_id = event.get("eventId") or event.get("id")
                if not event_id:
                    continue

                conn.execute(
                    """INSERT OR REPLACE INTO replay_events
                       (event_id, session_id, original_event_id, event_type,
                        event_data, created_at)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (event_id, session_id, event_id,
                     event.get("eventType", event.get("type", "unknown")),
                     json.dumps(event), now)
                )

            # Update event count
            cursor = conn.execute(
                "SELECT COUNT(*) FROM replay_events WHERE session_id = ?",
                (session_id,)
            )
            event_count = cursor.fetchone()[0]

            conn.execute(
                "UPDATE replay_sessions SET event_count = ? WHERE session_id = ?",
                (event_count, session_id)
            )

        return {
            "sessionId": session_id,
            "importedCount": len(events),
            "totalEvents": event_count,
        }

    def record_shadow_decision(
        self,
        session_id: str,
        event_id: str,
        decision_type: str,
        primary_decision: str,
        shadow_decision: str,
        context: Optional[Dict] = None,
    ) -> Dict:
        """Record a shadow decision for comparison."""
        decision_id = f"shadow-{int(time.time() * 1000)}"
        now = datetime.now(timezone.utc).isoformat()

        # Detect divergence
        divergence = primary_decision != shadow_decision
        divergence_details = None

        if divergence:
            divergence_details = {
                "primary": primary_decision,
                "shadow": shadow_decision,
                "type": decision_type,
            }

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO shadow_decisions
                   (decision_id, session_id, event_id, timestamp,
                    decision_type, primary_decision, shadow_decision,
                    divergence, divergence_details, context, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (decision_id, session_id, event_id, now,
                 decision_type, primary_decision, shadow_decision,
                 divergence, json.dumps(divergence_details) if divergence_details else None,
                 json.dumps(context) if context else None, now)
            )

            # Update processed count
            cursor = conn.execute(
                "SELECT COUNT(*) FROM shadow_decisions WHERE session_id = ?",
                (session_id,)
            )
            processed_count = cursor.fetchone()[0]

            conn.execute(
                "UPDATE replay_sessions SET processed_count = ? WHERE session_id = ?",
                (processed_count, session_id)
            )

        return {
            "decisionId": decision_id,
            "sessionId": session_id,
            "eventId": event_id,
            "divergence": divergence,
            "divergenceDetails": divergence_details,
        }

    def compare_decisions(
        self,
        session_id: str,
        decision_id_1: str,
        decision_id_2: str,
    ) -> Dict:
        """Compare two decisions for similarity."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT * FROM shadow_decisions WHERE decision_id IN (?, ?)",
                (decision_id_1, decision_id_2)
            )
            rows = cursor.fetchall()

            if len(rows) < 2:
                return {
                    "error": "One or both decisions not found",
                }

            decisions = {row["decision_id"]: dict(row) for row in rows}
            d1 = decisions[decision_id_1]
            d2 = decisions[decision_id_2]

            # Calculate similarity
            similarity = 0.0
            differences = []

            if d1["decision_type"] == d2["decision_type"]:
                similarity += 0.3
            else:
                differences.append(f"Decision type: {d1['decision_type']} vs {d2['decision_type']}")

            if d1["primary_decision"] == d2["primary_decision"]:
                similarity += 0.4
            else:
                differences.append(f"Primary decision: {d1['primary_decision']} vs {d2['primary_decision']}")

            if d1["shadow_decision"] == d2["shadow_decision"]:
                similarity += 0.3
            else:
                differences.append(f"Shadow decision: {d1['shadow_decision']} vs {d2['shadow_decision']}")

            comparison_id = f"cmp-{int(time.time() * 1000)}"
            now = datetime.now(timezone.utc).isoformat()

            with sqlite3.connect(self.db_path) as conn:
                conn.execute(
                    """INSERT INTO decision_comparisons
                       (comparison_id, session_id, decision_id, comparison_type,
                        similarity_score, differences, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (comparison_id, session_id, decision_id_1,
                     "pairwise", similarity, json.dumps(differences), now)
                )

        return {
            "comparisonId": comparison_id,
            "similarityScore": similarity,
            "differences": differences,
        }

    def get_divergence_report(self, session_id: str) -> Dict:
        """Get divergence report for a replay session."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Total decisions
            cursor = conn.execute(
                "SELECT COUNT(*) as total FROM shadow_decisions WHERE session_id = ?",
                (session_id,)
            )
            total = cursor.fetchone()["total"]

            # Divergent decisions
            cursor = conn.execute(
                """SELECT COUNT(*) as count FROM shadow_decisions
                   WHERE session_id = ? AND divergence = 1""",
                (session_id,)
            )
            divergent_count = cursor.fetchone()["count"]

            # Divergence rate
            divergence_rate = (divergent_count / total * 100) if total > 0 else 0

            # Divergent decisions by type
            cursor = conn.execute(
                """SELECT decision_type, COUNT(*) as count
                   FROM shadow_decisions
                   WHERE session_id = ? AND divergence = 1
                   GROUP BY decision_type""",
                (session_id,)
            )
            by_type = {row["decision_type"]: row["count"] for row in cursor.fetchall()}

            # Recent divergences
            cursor = conn.execute(
                """SELECT * FROM shadow_decisions
                   WHERE session_id = ? AND divergence = 1
                   ORDER BY timestamp DESC LIMIT 10""",
                (session_id,)
            )
            recent = []
            for row in cursor.fetchall():
                decision = dict(row)
                if decision.get("divergence_details"):
                    decision["divergence_details"] = json.loads(decision["divergence_details"])
                recent.append(decision)

        return {
            "sessionId": session_id,
            "totalDecisions": total,
            "divergentCount": divergent_count,
            "divergenceRate": divergence_rate,
            "byType": by_type,
            "recentDivergences": recent,
        }

    def complete_replay(self, session_id: str) -> Dict:
        """Complete a replay session."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE replay_sessions
                   SET status = 'completed', end_time = ?
                   WHERE session_id = ?""",
                (now, session_id)
            )

        return {
            "sessionId": session_id,
            "status": "completed",
            "endTime": now,
        }

    def list_sessions(self, limit: int = 50) -> List[Dict]:
        """List replay sessions."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM replay_sessions
                   ORDER BY created_at DESC LIMIT ?""",
                (limit,)
            )
            rows = cursor.fetchall()

            sessions = []
            for row in rows:
                session = dict(row)
                if session.get("config"):
                    session["config"] = json.loads(session["config"])
                sessions.append(session)

            return sessions

    def get_session(self, session_id: str) -> Optional[Dict]:
        """Get a replay session by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM replay_sessions WHERE session_id = ?",
                (session_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            session = dict(row)
            if session.get("config"):
                session["config"] = json.loads(session["config"])

            return session


# Global instance
_historical_replay: Optional[HistoricalReplay] = None


def get_historical_replay(db_path: Path) -> HistoricalReplay:
    """Get or create the global historical replay instance."""
    global _historical_replay
    if _historical_replay is None:
        _historical_replay = HistoricalReplay(db_path)
    return _historical_replay