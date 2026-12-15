"""Historical replay and shadow decision support for TrainInfer v2.0.

Implements replay of historical events for testing and validation,
shadow decision recording for A/B comparison, and decision divergence analysis.
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple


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

    # ------------------------------------------------------------------
    # P4-6: real simulation on top of replay_engine
    # ------------------------------------------------------------------
    def _load_events(self, session_id: str) -> List[Dict]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT event_data FROM replay_events WHERE session_id = ? ORDER BY created_at",
                (session_id,),
            )
            payloads = []
            for row in cursor.fetchall():
                try:
                    payloads.append(json.loads(row["event_data"]))
                except (TypeError, ValueError):
                    continue
            return payloads

    @staticmethod
    def _extract_inputs(events: List[Dict]) -> Tuple[List[Dict], List[float], List[str]]:
        """Pull video arrivals and per-minute text demand out of imported events.

        Returns ``(jobs, text_demand, missing)``. Anything absent is reported in
        ``missing`` — the simulator is never fed invented traffic.
        """
        jobs: List[Dict] = []
        demand_by_minute: Dict[int, float] = {}
        missing: List[str] = []

        for index, event in enumerate(events):
            etype = str(event.get("eventType") or event.get("type") or "").lower()
            if etype in {"video_job", "video_task", "video.task", "video_arrival"}:
                arrival = event.get("arrivalSeconds", event.get("arrival_seconds"))
                duration = event.get("durationSeconds", event.get("duration_seconds"))
                if arrival is None or duration is None:
                    missing.append(f"video_job[{index}]")
                    continue
                jobs.append(
                    {
                        "jobId": str(event.get("jobId") or event.get("id") or f"job-{index}"),
                        "arrivalSeconds": float(arrival),
                        "durationSeconds": float(duration),
                    }
                )
            elif etype in {"text_demand", "text_demand_sample", "text.load"}:
                minute = event.get("minute")
                value = event.get("demand", event.get("utilization"))
                if minute is None or value is None:
                    missing.append(f"text_demand[{index}]")
                    continue
                demand_by_minute[int(minute)] = max(0.0, min(1.0, float(value)))

        text_demand: List[float] = []
        if demand_by_minute:
            last_minute = max(demand_by_minute)
            text_demand = [demand_by_minute.get(m, 0.0) for m in range(last_minute + 1)]
        else:
            missing.append("text_demand")

        return jobs, text_demand, missing

    def simulate_session(
        self,
        session_id: str,
        switch_cost_seconds: Optional[float] = None,
        card_hour_rate: Optional[float] = None,
        policies: Optional[Dict[str, str]] = None,
    ) -> Dict:
        """Run the real replay engine over this session's imported events.

        ``switch_cost_seconds`` must be a measured value (handoff P99); when it
        is missing the simulation refuses to run instead of assuming a cost.
        """
        import replay_engine

        session = self.get_session(session_id)
        if session is None:
            raise ValueError(f"replay session {session_id} not found")

        events = self._load_events(session_id)
        jobs, text_demand, missing = self._extract_inputs(events)

        if switch_cost_seconds is None:
            config_payload = session.get("config") or {}
            switch_cost_seconds = config_payload.get("switchCostSeconds")
        if switch_cost_seconds is None:
            missing.append("switch_cost_seconds")
        card_hour_rate = card_hour_rate if card_hour_rate is not None else (
            (session.get("config") or {}).get("cardHourRate")
        )

        if missing:
            return {
                "sessionId": session_id,
                "status": "insufficient_events",
                "missing": sorted(set(missing)),
                "jobCount": len(jobs),
                "textDemandSamples": len(text_demand),
                "note": "回放引擎不做任何假设补全：缺少输入或实测切换成本时拒绝出结论",
            }

        config = replay_engine.ReplayConfig(
            switch_cost_seconds=float(switch_cost_seconds),
            card_hour_rate=card_hour_rate,
        )
        video_jobs = [
            replay_engine.VideoJob(
                job_id=job["jobId"],
                arrival_seconds=job["arrivalSeconds"],
                duration_seconds=job["durationSeconds"],
            )
            for job in jobs
        ]

        policy_map: Dict[str, Any] = {}
        specs = policies or {
            "fixed_window_07_22": "fixed",
            "threshold_0.30_0.75": "threshold",
        }
        for name, kind in specs.items():
            if kind == "fixed":
                policy_map[name] = replay_engine.fixed_window_policy(
                    text_hours=list(range(7, 22)), video_hours=[22, 23, 0, 1, 2, 3, 4, 5, 6]
                )
            elif kind == "threshold":
                policy_map[name] = replay_engine.threshold_policy(0.30, 0.75, text_demand)
            else:
                raise ValueError(f"unknown policy kind {kind!r}")

        if len(policy_map) < 2:
            raise ValueError("至少需要两个策略才有对比意义")

        outcome = replay_engine.compare_policies(
            video_jobs, text_demand, policy_map, config
        )
        now = datetime.now(timezone.utc).isoformat()
        simulation_id = f"sim-{session_id}-{int(time.time() * 1000)}"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS replay_simulations (
                    simulation_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    result_json TEXT NOT NULL,
                    generated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "INSERT OR REPLACE INTO replay_simulations VALUES (?, ?, ?, ?)",
                (simulation_id, session_id, json.dumps(outcome), now),
            )

        return {
            "sessionId": session_id,
            "simulationId": simulation_id,
            "status": outcome["status"],
            "generatedAt": now,
            "input": {
                "jobCount": len(video_jobs),
                "textDemandSamples": len(text_demand),
                "switchCostSeconds": float(switch_cost_seconds),
                "cardHourRate": card_hour_rate,
            },
            **{
                key: outcome[key]
                for key in (
                    "results",
                    "best",
                    "baseline",
                    "rejected",
                    "comparison",
                    "config",
                )
                if key in outcome
            },
        }

    def get_simulation(self, session_id: str) -> Optional[Dict]:
        """Latest stored simulation for a session."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            try:
                cursor = conn.execute(
                    """
                    SELECT result_json, generated_at FROM replay_simulations
                    WHERE session_id = ? ORDER BY generated_at DESC LIMIT 1
                    """,
                    (session_id,),
                )
            except sqlite3.Error:
                return None
            row = cursor.fetchone()
            if not row:
                return None
            return {"generatedAt": row["generated_at"], **json.loads(row["result_json"])}

    # ------------------------------------------------------------------
    # Unified decision replay (decision_center.evaluate, mode="replay")
    # ------------------------------------------------------------------
    def get_event(self, session_id: str, event_id: str) -> Optional[Dict]:
        """Return the imported event payload for ``event_id`` in a session."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT event_data FROM replay_events WHERE session_id = ? "
                "AND (original_event_id = ? OR event_id = ?) LIMIT 1",
                (session_id, event_id, event_id),
            ).fetchone()
        if not row:
            return None
        try:
            return json.loads(row["event_data"])
        except (TypeError, ValueError):
            return None

    def evaluate_event(
        self,
        session_id: str,
        event_id: str,
        workloads: List[Dict],
        objectives: Optional[Dict] = None,
        history: Optional[Dict] = None,
        now: Optional[str] = None,
        policy_id: str = "smart-tide",
        policy_version: str = "v1",
        policy: Optional[Dict] = None,
        decision_db: Optional[Path] = None,
    ) -> Dict:
        """Re-run a recorded event through the unified decision evaluator.

        The event must carry the measured runtime snapshot it was recorded with
        (``event["snapshot"]`` or snapshot keys on the event).  An event
        without snapshot data is rejected — replay never invents inputs.
        It records the decision in ``decision_center.db`` (mode=``replay``) and
        in ``replay_decisions`` for session lookup.
        """
        import decision_center

        if self.get_session(session_id) is None:
            raise ValueError(f"replay session {session_id} not found")
        event = self.get_event(session_id, event_id)
        if event is None:
            raise ValueError(f"event {event_id} not found in session {session_id}")

        snapshot = event.get("snapshot")
        if not isinstance(snapshot, dict):
            snapshot_keys = {
                "pool_id", "current_workload", "pending_jobs",
                "available_devices", "gpu_count", "business_deadline",
            }
            subset = {k: event[k] for k in snapshot_keys if k in event}
            snapshot = subset if subset else None
        if not snapshot:
            raise ValueError(
                "事件缺少运行时快照（snapshot），拒绝用猜测输入回放"
            )

        now_value = now or event.get("timestamp") or event.get("time")
        if now_value:
            if isinstance(now_value, str):
                now_dt = datetime.fromisoformat(now_value.replace("Z", "+00:00"))
                if now_dt.tzinfo is None:
                    now_dt = now_dt.replace(tzinfo=timezone.utc)
            elif isinstance(now_value, datetime):
                now_dt = now_value if now_value.tzinfo else now_value.replace(tzinfo=timezone.utc)
            else:
                raise ValueError("now 时间格式非法")
        else:
            now_dt = datetime.now(timezone.utc)

        result = decision_center.evaluate(
            snapshot,
            workloads,
            objectives if isinstance(objectives, dict) else {},
            history if isinstance(history, dict) else {},
            now=now_dt,
            mode="replay",
            policy_id=policy_id,
            policy_version=policy_version,
            policy=policy if isinstance(policy, dict) else {},
        )

        store = decision_center.DecisionStore(
            decision_db or Path(self.db_path).with_name("decision_center.db")
        )
        store.record(result)

        now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS replay_decisions (
                    decision_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    event_id TEXT NOT NULL,
                    result_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                "INSERT OR REPLACE INTO replay_decisions VALUES (?, ?, ?, ?, ?)",
                (
                    result["decision_id"],
                    session_id,
                    event_id,
                    json.dumps(result, ensure_ascii=False),
                    now_iso,
                ),
            )
        return result

    def list_replay_decisions(self, session_id: str, limit: int = 50) -> List[Dict]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            try:
                rows = conn.execute(
                    "SELECT decision_id, event_id, result_json, created_at "
                    "FROM replay_decisions WHERE session_id = ? "
                    "ORDER BY created_at DESC LIMIT ?",
                    (session_id, max(1, min(int(limit), 200))),
                ).fetchall()
            except sqlite3.Error:
                return []
        out = []
        for row in rows:
            try:
                payload = json.loads(row["result_json"])
            except (TypeError, ValueError):
                continue
            out.append(
                {
                    "decisionId": row["decision_id"],
                    "eventId": row["event_id"],
                    "createdAt": row["created_at"],
                    "decision": payload,
                }
            )
        return out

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