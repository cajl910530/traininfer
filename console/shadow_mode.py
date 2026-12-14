#!/usr/bin/env python3
"""Shadow Mode for TrainInfer v2.1.

Implements shadow mode operation as described in SOLUTION.md section 8.2.
Shadow mode calculates recommendations without executing them, allowing
safe testing of new policies before active deployment.
"""

import hashlib
import json
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple


class ShadowStatus(str, Enum):
    """Shadow mode status."""

    NOT_STARTED = "not_started"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class ComparisonResult(str, Enum):
    """Result of comparing shadow vs actual decisions."""

    MATCH = "match"  # Shadow and actual decisions match
    DIVERGENCE = "divergence"  # Decisions diverged
    SHADOW_BETTER = "shadow_better"  # Shadow would have been better
    ACTUAL_BETTER = "actual_better"  # Actual decision was better
    INSUFFICIENT_DATA = "insufficient_data"  # Not enough data to compare


@dataclass
class ShadowSession:
    """Shadow mode session."""

    session_id: str
    policy_id: str
    baseline_policy_id: Optional[str]

    # Time range
    start_time: str
    end_time: str

    # Status
    status: ShadowStatus = ShadowStatus.NOT_STARTED

    # Configuration
    comparison_mode: str = "parallel"  # parallel, sequential, replay
    sample_rate: float = 1.0  # Sample rate for shadow decisions

    # Results
    total_decisions: int = 0
    matching_decisions: int = 0
    divergent_decisions: int = 0

    # Performance metrics
    avg_prediction_error: Optional[float] = None
    avg_benefit_difference: Optional[float] = None

    created_at: str = ""
    updated_at: str = ""

    def __post_init__(self):
        if not self.created_at:
            self.created_at = datetime.utcnow().isoformat() + "Z"
        self.updated_at = datetime.utcnow().isoformat() + "Z"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "sessionId": self.session_id,
            "policyId": self.policy_id,
            "baselinePolicyId": self.baseline_policy_id,
            "startTime": self.start_time,
            "endTime": self.end_time,
            "status": self.status.value,
            "comparisonMode": self.comparison_mode,
            "sampleRate": self.sample_rate,
            "totalDecisions": self.total_decisions,
            "matchingDecisions": self.matching_decisions,
            "divergentDecisions": self.divergent_decisions,
            "avgPredictionError": self.avg_prediction_error,
            "avgBenefitDifference": self.avg_benefit_difference,
            "createdAt": self.created_at,
            "updatedAt": self.updated_at,
        }


@dataclass
class ShadowDecision:
    """Shadow decision record."""

    decision_id: str
    session_id: str
    timestamp: str

    # Input state
    input_state: Dict[str, Any]

    # Shadow recommendation
    shadow_action: str
    shadow_reason: str
    shadow_confidence: float

    # Actual decision (if available)
    actual_action: Optional[str] = None
    actual_reason: Optional[str] = None

    # Comparison
    comparison_result: Optional[ComparisonResult] = None
    divergence_reason: Optional[str] = None

    # Outcomes
    predicted_benefit: Optional[float] = None
    actual_benefit: Optional[float] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "decisionId": self.decision_id,
            "sessionId": self.session_id,
            "timestamp": self.timestamp,
            "inputState": self.input_state,
            "shadowAction": self.shadow_action,
            "shadowReason": self.shadow_reason,
            "shadowConfidence": self.shadow_confidence,
            "actualAction": self.actual_action,
            "actualReason": self.actual_reason,
            "comparisonResult": self.comparison_result.value if self.comparison_result else None,
            "divergenceReason": self.divergence_reason,
            "predictedBenefit": self.predicted_benefit,
            "actualBenefit": self.actual_benefit,
        }

    def compute_hash(self) -> str:
        """Compute hash for deduplication."""
        content = json.dumps(self.to_dict(), sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()


@dataclass
class DivergenceReport:
    """Report on divergences between shadow and actual decisions."""

    report_id: str
    session_id: str

    # Summary
    total_comparisons: int
    match_count: int
    divergence_count: int

    # Divergence analysis
    divergence_patterns: Dict[str, int]  # Pattern -> count
    common_divergence_reasons: List[str]

    # Performance comparison
    shadow_performance: Dict[str, float]
    actual_performance: Dict[str, float]

    # Recommendations
    recommendations: List[str]

    # Evidence
    example_divergences: List[Dict[str, Any]]

    generated_at: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "reportId": self.report_id,
            "sessionId": self.session_id,
            "totalComparisons": self.total_comparisons,
            "matchCount": self.match_count,
            "divergenceCount": self.divergence_count,
            "divergencePatterns": self.divergence_patterns,
            "commonDivergenceReasons": self.common_divergence_reasons,
            "shadowPerformance": self.shadow_performance,
            "actualPerformance": self.actual_performance,
            "recommendations": self.recommendations,
            "exampleDivergences": self.example_divergences,
            "generatedAt": self.generated_at,
        }


class ShadowMode:
    """Manages shadow mode operation for policy testing."""

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "shadow_mode.db")
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Shadow sessions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS shadow_sessions (
                    session_id TEXT PRIMARY KEY,
                    policy_id TEXT NOT NULL,
                    baseline_policy_id TEXT,
                    start_time TEXT NOT NULL,
                    end_time TEXT NOT NULL,
                    status TEXT NOT NULL,
                    comparison_mode TEXT NOT NULL,
                    sample_rate REAL NOT NULL,
                    total_decisions INTEGER NOT NULL DEFAULT 0,
                    matching_decisions INTEGER NOT NULL DEFAULT 0,
                    divergent_decisions INTEGER NOT NULL DEFAULT 0,
                    avg_prediction_error REAL,
                    avg_benefit_difference REAL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # Shadow decisions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS shadow_decisions (
                    decision_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    decision_hash TEXT UNIQUE,
                    decision_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (session_id) REFERENCES shadow_sessions (session_id)
                )
            """)

            # Divergence reports
            conn.execute("""
                CREATE TABLE IF NOT EXISTS divergence_reports (
                    report_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    report_json TEXT NOT NULL,
                    report_hash TEXT UNIQUE,
                    generated_at TEXT NOT NULL,
                    FOREIGN KEY (session_id) REFERENCES shadow_sessions (session_id)
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_sessions_policy_time
                ON shadow_sessions (policy_id, start_time, end_time)
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_decisions_session
                ON shadow_decisions (session_id, created_at)
            """)

            conn.commit()

    def create_session(
        self,
        policy_id: str,
        baseline_policy_id: Optional[str],
        start_time: str,
        end_time: str,
        comparison_mode: str = "parallel",
        sample_rate: float = 1.0,
    ) -> ShadowSession:
        """Create a shadow mode session."""
        session_id = f"shadow-{uuid.uuid4().hex[:12]}"
        now = datetime.utcnow().isoformat() + "Z"

        session = ShadowSession(
            session_id=session_id,
            policy_id=policy_id,
            baseline_policy_id=baseline_policy_id,
            start_time=start_time,
            end_time=end_time,
            status=ShadowStatus.NOT_STARTED,
            comparison_mode=comparison_mode,
            sample_rate=sample_rate,
            created_at=now,
            updated_at=now,
        )

        # Save to database
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO shadow_sessions
                (session_id, policy_id, baseline_policy_id, start_time, end_time,
                 status, comparison_mode, sample_rate, total_decisions,
                 matching_decisions, divergent_decisions, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?)
                """,
                (
                    session.session_id,
                    session.policy_id,
                    session.baseline_policy_id,
                    session.start_time,
                    session.end_time,
                    session.status.value,
                    session.comparison_mode,
                    session.sample_rate,
                    session.created_at,
                    session.updated_at,
                ),
            )
            conn.commit()

        return session

    def start_session(self, session_id: str) -> bool:
        """Start a shadow mode session."""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                "UPDATE shadow_sessions SET status = ?, updated_at = ? WHERE session_id = ?",
                (ShadowStatus.RUNNING.value, datetime.utcnow().isoformat() + "Z", session_id),
            )
            conn.commit()
            return cursor.rowcount > 0

    def complete_session(self, session_id: str) -> bool:
        """Complete a shadow mode session."""
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                "UPDATE shadow_sessions SET status = ?, updated_at = ? WHERE session_id = ?",
                (ShadowStatus.COMPLETED.value, datetime.utcnow().isoformat() + "Z", session_id),
            )
            conn.commit()
            return cursor.rowcount > 0

    def record_shadow_decision(
        self,
        session_id: str,
        input_state: Dict[str, Any],
        shadow_action: str,
        shadow_reason: str,
        shadow_confidence: float,
        predicted_benefit: Optional[float] = None,
    ) -> ShadowDecision:
        """Record a shadow decision."""
        # Get session to check if it's running
        session = self.get_session(session_id)
        if not session or session.status != ShadowStatus.RUNNING:
            raise ValueError(f"Session {session_id} is not running")

        decision_id = f"sdecision-{uuid.uuid4().hex[:12]}"
        timestamp = datetime.utcnow().isoformat() + "Z"

        decision = ShadowDecision(
            decision_id=decision_id,
            session_id=session_id,
            timestamp=timestamp,
            input_state=input_state,
            shadow_action=shadow_action,
            shadow_reason=shadow_reason,
            shadow_confidence=shadow_confidence,
            predicted_benefit=predicted_benefit,
        )

        # Save to database
        decision_hash = decision.compute_hash()

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO shadow_decisions
                    (decision_id, session_id, decision_hash, decision_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        decision.decision_id,
                        decision.session_id,
                        decision_hash,
                        json.dumps(decision.to_dict()),
                        timestamp,
                    ),
                )

                # Update session counters
                conn.execute(
                    """
                    UPDATE shadow_sessions
                    SET total_decisions = total_decisions + 1,
                        updated_at = ?
                    WHERE session_id = ?
                    """,
                    (timestamp, session_id),
                )

                conn.commit()
            except sqlite3.IntegrityError:
                # Duplicate decision - ignore
                pass

        return decision

    def record_actual_decision(
        self,
        decision_id: str,
        actual_action: str,
        actual_reason: str,
        actual_benefit: Optional[float] = None,
    ) -> bool:
        """Record the actual decision that was made."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Get existing shadow decision
            cursor = conn.execute(
                "SELECT decision_json FROM shadow_decisions WHERE decision_id = ?",
                (decision_id,),
            )

            row = cursor.fetchone()
            if not row:
                return False

            decision_dict = json.loads(row["decision_json"])

            # Update with actual decision
            decision_dict["actualAction"] = actual_action
            decision_dict["actualReason"] = actual_reason
            decision_dict["actualBenefit"] = actual_benefit

            # Compare decisions
            comparison_result = self._compare_decisions(
                decision_dict["shadowAction"], actual_action
            )
            decision_dict["comparisonResult"] = comparison_result.value

            # Update database
            conn.execute(
                """
                UPDATE shadow_decisions
                SET decision_json = ?
                WHERE decision_id = ?
                """,
                (json.dumps(decision_dict), decision_id),
            )

            # Update session counters based on comparison
            if comparison_result == ComparisonResult.MATCH:
                conn.execute(
                    """
                    UPDATE shadow_sessions
                    SET matching_decisions = matching_decisions + 1,
                        updated_at = ?
                    WHERE session_id = ?
                    """,
                    (datetime.utcnow().isoformat() + "Z", decision_dict["sessionId"]),
                )
            else:
                conn.execute(
                    """
                    UPDATE shadow_sessions
                    SET divergent_decisions = divergent_decisions + 1,
                        updated_at = ?
                    WHERE session_id = ?
                    """,
                    (datetime.utcnow().isoformat() + "Z", decision_dict["sessionId"]),
                )

            conn.commit()
            return True

    def _compare_decisions(self, shadow_action: str, actual_action: str) -> ComparisonResult:
        """Compare shadow and actual decisions."""
        if shadow_action == actual_action:
            return ComparisonResult.MATCH

        # In a real implementation, this would analyze the context
        # to determine if the divergence was beneficial or not
        return ComparisonResult.DIVERGENCE

    def get_session(self, session_id: str) -> Optional[ShadowSession]:
        """Get shadow session by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT * FROM shadow_sessions WHERE session_id = ?", (session_id,)
            )

            row = cursor.fetchone()
            if row:
                return ShadowSession(
                    session_id=row["session_id"],
                    policy_id=row["policy_id"],
                    baseline_policy_id=row["baseline_policy_id"],
                    start_time=row["start_time"],
                    end_time=row["end_time"],
                    status=ShadowStatus(row["status"]),
                    comparison_mode=row["comparison_mode"],
                    sample_rate=row["sample_rate"],
                    total_decisions=row["total_decisions"],
                    matching_decisions=row["matching_decisions"],
                    divergent_decisions=row["divergent_decisions"],
                    avg_prediction_error=row["avg_prediction_error"],
                    avg_benefit_difference=row["avg_benefit_difference"],
                    created_at=row["created_at"],
                    updated_at=row["updated_at"],
                )
            return None

    def get_sessions(
        self, policy_id: Optional[str] = None, limit: int = 100
    ) -> List[ShadowSession]:
        """Get shadow sessions, optionally filtered by policy."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT * FROM shadow_sessions WHERE 1=1"
            params = []

            if policy_id:
                query += " AND policy_id = ?"
                params.append(policy_id)

            query += " ORDER BY created_at DESC LIMIT ?"
            params.append(limit)

            cursor = conn.execute(query, params)
            sessions = []

            for row in cursor.fetchall():
                sessions.append(
                    ShadowSession(
                        session_id=row["session_id"],
                        policy_id=row["policy_id"],
                        baseline_policy_id=row["baseline_policy_id"],
                        start_time=row["start_time"],
                        end_time=row["end_time"],
                        status=ShadowStatus(row["status"]),
                        comparison_mode=row["comparison_mode"],
                        sample_rate=row["sample_rate"],
                        total_decisions=row["total_decisions"],
                        matching_decisions=row["matching_decisions"],
                        divergent_decisions=row["divergent_decisions"],
                        avg_prediction_error=row["avg_prediction_error"],
                        avg_benefit_difference=row["avg_benefit_difference"],
                        created_at=row["created_at"],
                        updated_at=row["updated_at"],
                    )
                )

            return sessions

    def get_decisions(
        self, session_id: str, limit: int = 100
    ) -> List[ShadowDecision]:
        """Get decisions for a session."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                """
                SELECT decision_json FROM shadow_decisions
                WHERE session_id = ?
                ORDER BY created_at
                LIMIT ?
                """,
                (session_id, limit),
            )

            decisions = []
            for row in cursor.fetchall():
                decision_dict = json.loads(row["decision_json"])
                decisions.append(
                    ShadowDecision(
                        decision_id=decision_dict["decisionId"],
                        session_id=decision_dict["sessionId"],
                        timestamp=decision_dict["timestamp"],
                        input_state=decision_dict["inputState"],
                        shadow_action=decision_dict["shadowAction"],
                        shadow_reason=decision_dict["shadowReason"],
                        shadow_confidence=decision_dict["shadowConfidence"],
                        actual_action=decision_dict.get("actualAction"),
                        actual_reason=decision_dict.get("actualReason"),
                        comparison_result=ComparisonResult(decision_dict["comparisonResult"]) if decision_dict.get("comparisonResult") else None,
                        divergence_reason=decision_dict.get("divergenceReason"),
                        predicted_benefit=decision_dict.get("predictedBenefit"),
                        actual_benefit=decision_dict.get("actualBenefit"),
                    )
                )

            return decisions

    def generate_divergence_report(self, session_id: str) -> DivergenceReport:
        """Generate divergence report for a session."""
        # Get session
        session = self.get_session(session_id)
        if not session:
            raise ValueError(f"Session {session_id} not found")

        # Get all decisions
        decisions = self.get_decisions(session_id, limit=10000)  # Get all

        # Analyze divergences
        divergence_patterns = {}
        common_reasons = []
        example_divergences = []

        for decision in decisions:
            if decision.comparison_result == ComparisonResult.DIVERGENCE:
                # Analyze divergence pattern
                pattern = f"{decision.shadow_action}_vs_{decision.actual_action}"
                divergence_patterns[pattern] = divergence_patterns.get(pattern, 0) + 1

                # Collect example
                if len(example_divergences) < 5:  # Keep first 5 examples
                    example_divergences.append(
                        {
                            "decisionId": decision.decision_id,
                            "shadowAction": decision.shadow_action,
                            "actualAction": decision.actual_action,
                            "shadowReason": decision.shadow_reason,
                            "timestamp": decision.timestamp,
                        }
                    )

        # Calculate performance metrics
        shadow_performance = {
            "totalDecisions": len(decisions),
            "confidenceScore": sum(d.shadow_confidence for d in decisions) / len(decisions) if decisions else 0,
        }

        actual_performance = {
            "totalDecisions": len([d for d in decisions if d.actual_action]),
            "completionRate": len([d for d in decisions if d.actual_action]) / len(decisions) if decisions else 0,
        }

        # Generate recommendations
        recommendations = []
        if session.divergent_decisions > session.matching_decisions:
            recommendations.append("High divergence rate - review policy parameters")
        if session.divergent_decisions > 0:
            recommendations.append("Analyze divergence patterns for insights")
        recommendations.append("Continue monitoring for stability")

        # Create report
        report_id = f"report-{uuid.uuid4().hex[:12]}"
        generated_at = datetime.utcnow().isoformat() + "Z"

        report = DivergenceReport(
            report_id=report_id,
            session_id=session_id,
            total_comparisons=len(decisions),
            match_count=session.matching_decisions,
            divergence_count=session.divergent_decisions,
            divergence_patterns=divergence_patterns,
            common_divergence_reasons=common_reasons,
            shadow_performance=shadow_performance,
            actual_performance=actual_performance,
            recommendations=recommendations,
            example_divergences=example_divergences,
            generated_at=generated_at,
        )

        # Save report
        self._save_divergence_report(report)

        return report

    def _save_divergence_report(self, report: DivergenceReport):
        """Save divergence report to database."""
        report_hash = hashlib.sha256(
            json.dumps(report.to_dict(), sort_keys=True).encode()
        ).hexdigest()

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO divergence_reports
                    (report_id, session_id, report_json, report_hash, generated_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        report.report_id,
                        report.session_id,
                        json.dumps(report.to_dict()),
                        report_hash,
                        report.generated_at,
                    ),
                )
                conn.commit()
            except sqlite3.IntegrityError:
                # Duplicate report - ignore
                pass

    def get_divergence_report(self, report_id: str) -> Optional[DivergenceReport]:
        """Get divergence report by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT report_json FROM divergence_reports WHERE report_id = ?",
                (report_id,),
            )

            row = cursor.fetchone()
            if row:
                report_dict = json.loads(row["report_json"])
                return DivergenceReport(
                    report_id=report_dict["reportId"],
                    session_id=report_dict["sessionId"],
                    total_comparisons=report_dict["totalComparisons"],
                    match_count=report_dict["matchCount"],
                    divergence_count=report_dict["divergenceCount"],
                    divergence_patterns=report_dict["divergencePatterns"],
                    common_divergence_reasons=report_dict["commonDivergenceReasons"],
                    shadow_performance=report_dict["shadowPerformance"],
                    actual_performance=report_dict["actualPerformance"],
                    recommendations=report_dict["recommendations"],
                    example_divergences=report_dict["exampleDivergences"],
                    generated_at=report_dict["generatedAt"],
                )
            return None


# Global singleton
_shadow_mode: Optional[ShadowMode] = None


def get_shadow_mode(db_path: Optional[str] = None) -> ShadowMode:
    """Get or create the global ShadowMode instance."""
    global _shadow_mode
    if _shadow_mode is None:
        _shadow_mode = ShadowMode(db_path)
    return _shadow_mode