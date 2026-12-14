#!/usr/bin/env python3
"""Policy Evaluator for TrainInfer v2.1.

Implements policy evaluation and recommendation as described in SOLUTION.md section 8.
Evaluates different scheduling strategies and provides recommendations.
"""

import hashlib
import json
import os
import sqlite3
import statistics
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple


class PolicyType(str, Enum):
    """Types of scheduling policies."""

    FIXED_WINDOW = "fixed_window"  # Fixed time windows
    LOAD_WATERMARK = "load_watermark"  # Load-based watermark
    HISTORY_PREDICTION = "history_prediction"  # Historical prediction
    DEADLINE_DRIVEN = "deadline_driven"  # Deadline-driven scheduling
    COST_AWARE = "cost_aware"  # Cost-aware scheduling


class EvaluationMode(str, Enum):
    """Evaluation modes."""

    OBSERVE = "observe"  # Only observe, no recommendations
    SHADOW = "shadow"  # Calculate recommendations but don't execute
    ACTIVE = "active"  # Active evaluation with execution


@dataclass
class PolicyEvaluation:
    """Policy evaluation result."""

    evaluation_id: str
    policy_id: str
    policy_type: PolicyType
    evaluation_mode: EvaluationMode

    # Time range
    start_time: str
    end_time: str

    # Input data summary
    input_summary: Dict[str, Any]

    # Decision candidates
    candidates: List[Dict[str, Any]]

    # Selected action
    selected_action: Optional[Dict[str, Any]]
    selection_reason: Optional[str]

    # Protection conditions
    protection_conditions_met: List[str]
    protection_conditions_failed: List[str]

    # Predicted outcomes
    predicted_benefit: Optional[Dict[str, Any]]
    predicted_risks: List[str]

    # Counterfactual baseline
    counterfactual_baseline: Optional[Dict[str, Any]]

    # Evidence
    evidence_refs: List[str]

    evaluated_at: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "evaluationId": self.evaluation_id,
            "policyId": self.policy_id,
            "policyType": self.policy_type.value,
            "evaluationMode": self.evaluation_mode.value,
            "startTime": self.start_time,
            "endTime": self.end_time,
            "inputSummary": self.input_summary,
            "candidates": self.candidates,
            "selectedAction": self.selected_action,
            "selectionReason": self.selection_reason,
            "protectionConditionsMet": self.protection_conditions_met,
            "protectionConditionsFailed": self.protection_conditions_failed,
            "predictedBenefit": self.predicted_benefit,
            "predictedRisks": self.predicted_risks,
            "counterfactualBaseline": self.counterfactual_baseline,
            "evidenceRefs": self.evidence_refs,
            "evaluatedAt": self.evaluated_at,
        }

    def compute_hash(self) -> str:
        """Compute hash for deduplication."""
        content = json.dumps(self.to_dict(), sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()


@dataclass
class SchedulingDecision:
    """Scheduling decision with reasoning."""

    decision_id: str
    timestamp: str

    # Current state
    current_workload: str
    available_capacity: float
    queue_length: int

    # Decision
    action: str  # e.g., "switch_to_video", "remain_text", "emergency_release"
    reason: str
    confidence: float  # 0-1

    # Constraints considered
    constraints: Dict[str, Any]

    # Predicted outcomes
    predicted_switch_time_seconds: Optional[float]
    predicted_service_impact: Optional[Dict[str, Any]]

    # Alternatives considered
    alternatives_considered: List[Dict[str, Any]]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "decisionId": self.decision_id,
            "timestamp": self.timestamp,
            "currentWorkload": self.current_workload,
            "availableCapacity": self.available_capacity,
            "queueLength": self.queue_length,
            "action": self.action,
            "reason": self.reason,
            "confidence": self.confidence,
            "constraints": self.constraints,
            "predictedSwitchTimeSeconds": self.predicted_switch_time_seconds,
            "predictedServiceImpact": self.predicted_service_impact,
            "alternativesConsidered": self.alternatives_considered,
        }


class PolicyEvaluator:
    """Evaluates scheduling policies and provides recommendations."""

    # Default thresholds
    LOW_LOAD_THRESHOLD = 0.30  # 30% utilization
    HIGH_LOAD_THRESHOLD = 0.75  # 75% utilization
    LOW_LOAD_CONFIRMATION_WINDOWS = 3  # Need 3 consecutive windows
    DEFAULT_SAFETY_MARGIN_SECONDS = 300  # 5 minutes

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "policy_evaluator.db")
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Policy evaluations
            conn.execute("""
                CREATE TABLE IF NOT EXISTS policy_evaluations (
                    evaluation_id TEXT PRIMARY KEY,
                    policy_id TEXT NOT NULL,
                    policy_type TEXT NOT NULL,
                    evaluation_mode TEXT NOT NULL,
                    evaluation_json TEXT NOT NULL,
                    evaluation_hash TEXT UNIQUE,
                    evaluated_at TEXT NOT NULL
                )
            """)

            # Scheduling decisions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS scheduling_decisions (
                    decision_id TEXT PRIMARY KEY,
                    decision_json TEXT NOT NULL,
                    decision_hash TEXT UNIQUE,
                    created_at TEXT NOT NULL
                )
            """)

            # Policy configurations
            conn.execute("""
                CREATE TABLE IF NOT EXISTS policy_configs (
                    policy_id TEXT PRIMARY KEY,
                    policy_type TEXT NOT NULL,
                    config_json TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_evaluations_policy_time
                ON policy_evaluations (policy_id, evaluated_at)
            """)

            conn.commit()

    def save_policy_config(
        self, policy_id: str, policy_type: PolicyType, config: Dict[str, Any], is_active: bool = False
    ) -> bool:
        """Save policy configuration."""
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO policy_configs
                (policy_id, policy_type, config_json, is_active, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    policy_id,
                    policy_type.value,
                    json.dumps(config),
                    1 if is_active else 0,
                    now,
                    now,
                ),
            )
            conn.commit()
            return True

    def get_policy_config(self, policy_id: str) -> Optional[Dict[str, Any]]:
        """Get policy configuration."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT * FROM policy_configs WHERE policy_id = ?", (policy_id,)
            )

            row = cursor.fetchone()
            if row:
                return {
                    "policyId": row["policy_id"],
                    "policyType": row["policy_type"],
                    "config": json.loads(row["config_json"]),
                    "isActive": bool(row["is_active"]),
                    "createdAt": row["created_at"],
                    "updatedAt": row["updated_at"],
                }
            return None

    def evaluate_policy(
        self,
        policy_id: str,
        start_time: str,
        end_time: str,
        evaluation_mode: EvaluationMode = EvaluationMode.OBSERVE,
        current_state: Optional[Dict[str, Any]] = None,
    ) -> PolicyEvaluation:
        """Evaluate a policy for given time range and state."""
        # Get policy configuration
        policy_config = self.get_policy_config(policy_id)
        if not policy_config:
            raise ValueError(f"Policy {policy_id} not found")

        policy_type = PolicyType(policy_config["policyType"])

        # Generate evaluation ID
        evaluation_id = f"eval-{uuid.uuid4().hex[:12]}"
        evaluated_at = datetime.utcnow().isoformat() + "Z"

        # Summarize input data
        input_summary = self._summarize_input_data(current_state, start_time, end_time)

        # Generate candidates based on policy type
        candidates = self._generate_candidates(policy_type, current_state, start_time, end_time)

        # Select best action
        selected_action, selection_reason = self._select_action(candidates, current_state)

        # Check protection conditions
        protection_met, protection_failed = self._check_protection_conditions(
            policy_type, current_state, selected_action
        )

        # Predict outcomes
        predicted_benefit = self._predict_benefit(selected_action, current_state)
        predicted_risks = self._predict_risks(selected_action, current_state)

        # Generate counterfactual baseline
        counterfactual = self._generate_counterfactual(selected_action, current_state)

        # Create evaluation
        evaluation = PolicyEvaluation(
            evaluation_id=evaluation_id,
            policy_id=policy_id,
            policy_type=policy_type,
            evaluation_mode=evaluation_mode,
            start_time=start_time,
            end_time=end_time,
            input_summary=input_summary,
            candidates=candidates,
            selected_action=selected_action,
            selection_reason=selection_reason,
            protection_conditions_met=protection_met,
            protection_conditions_failed=protection_failed,
            predicted_benefit=predicted_benefit,
            predicted_risks=predicted_risks,
            counterfactual_baseline=counterfactual,
            evidence_refs=[],  # Would reference actual evidence
            evaluated_at=evaluated_at,
        )

        # Save evaluation
        self._save_evaluation(evaluation)

        return evaluation

    def _summarize_input_data(
        self, current_state: Optional[Dict[str, Any]], start_time: str, end_time: str
    ) -> Dict[str, Any]:
        """Summarize input data for evaluation."""
        if not current_state:
            return {"status": "no_current_state_provided"}

        summary = {
            "currentWorkload": current_state.get("current_workload", "unknown"),
            "currentUtilization": current_state.get("utilization", 0.0),
            "queueLength": current_state.get("queue_length", 0),
            "availableCapacity": current_state.get("available_capacity", 0.0),
            "timeRange": {
                "start": start_time,
                "end": end_time,
                "durationSeconds": self._calculate_duration_seconds(start_time, end_time),
            },
        }

        return summary

    def _calculate_duration_seconds(self, start_time: str, end_time: str) -> float:
        """Calculate duration in seconds between two ISO timestamps."""
        start_dt = datetime.fromisoformat(start_time.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(end_time.replace("Z", "+00:00"))
        return (end_dt - start_dt).total_seconds()

    def _generate_candidates(
        self,
        policy_type: PolicyType,
        current_state: Optional[Dict[str, Any]],
        start_time: str,
        end_time: str,
    ) -> List[Dict[str, Any]]:
        """Generate candidate actions based on policy type."""
        candidates = []

        if not current_state:
            # No state, cannot make meaningful candidates
            return candidates

        current_workload = current_state.get("current_workload", "unknown")
        utilization = current_state.get("utilization", 0.0)
        queue_length = current_state.get("queue_length", 0)

        # Generate candidates based on current state and policy type
        if policy_type == PolicyType.FIXED_WINDOW:
            # Fixed window policy - follow time schedule
            candidates.append({
                "action": "follow_schedule",
                "description": "Follow fixed time window schedule",
                "priority": 1,
                "feasible": True,
            })

        elif policy_type == PolicyType.LOAD_WATERMARK:
            # Load watermark policy - based on utilization
            if utilization < self.LOW_LOAD_THRESHOLD:
                candidates.append({
                    "action": "switch_to_video",
                    "description": f"Switch to video due to low utilization ({utilization:.2%})",
                    "priority": 2,
                    "feasible": True,
                })
            elif utilization > self.HIGH_LOAD_THRESHOLD:
                candidates.append({
                    "action": "emergency_release",
                    "description": f"Emergency release due to high utilization ({utilization:.2%})",
                    "priority": 3,
                    "feasible": True,
                })
            else:
                candidates.append({
                    "action": "remain_current",
                    "description": f"Remain in current mode (utilization {utilization:.2%})",
                    "priority": 1,
                    "feasible": True,
                })

        elif policy_type == PolicyType.DEADLINE_DRIVEN:
            # Deadline-driven - consider deadlines
            # Simplified - in practice would analyze actual deadlines
            candidates.append({
                "action": "deadline_analysis",
                "description": "Analyze deadlines and optimize scheduling",
                "priority": 2,
                "feasible": True,
            })

        # Always include "do nothing" as baseline
        candidates.append({
            "action": "no_change",
            "description": "No change to current state",
            "priority": 0,
            "feasible": True,
        })

        return candidates

    def _select_action(
        self, candidates: List[Dict[str, Any]], current_state: Optional[Dict[str, Any]]
    ) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
        """Select best action from candidates."""
        if not candidates:
            return None, "NO_CANDIDATES"

        # Filter feasible candidates
        feasible_candidates = [c for c in candidates if c.get("feasible", False)]

        if not feasible_candidates:
            return None, "NO_FEASIBLE_CANDIDATES"

        # Select highest priority feasible candidate
        best_candidate = max(feasible_candidates, key=lambda c: c.get("priority", 0))

        reason = f"Selected based on priority {best_candidate.get('priority', 0)}"

        return best_candidate, reason

    def _check_protection_conditions(
        self,
        policy_type: PolicyType,
        current_state: Optional[Dict[str, Any]],
        selected_action: Optional[Dict[str, Any]],
    ) -> Tuple[List[str], List[str]]:
        """Check protection conditions for selected action."""
        met = []
        failed = []

        if not current_state or not selected_action:
            failed.append("INSUFFICIENT_STATE_FOR_PROTECTION_CHECK")
            return met, failed

        # Check various protection conditions
        utilization = current_state.get("utilization", 0.0)
        queue_length = current_state.get("queue_length", 0)

        # Condition 1: Not in emergency state
        if utilization < 0.95:  # Not critically high
            met.append("UTILIZATION_WITHIN_SAFE_LIMITS")
        else:
            failed.append("UTILIZATION_CRITICALLY_HIGH")

        # Condition 2: Queue not overflowing
        if queue_length < 100:  # Arbitrary threshold
            met.append("QUEUE_LENGTH_ACCEPTABLE")
        else:
            failed.append("QUEUE_OVERFLOW_RISK")

        # Condition 3: Service window protection (simplified)
        # In practice, would check actual service windows and contracts
        met.append("SERVICE_WINDOW_PROTECTED")

        return met, failed

    def _predict_benefit(
        self, selected_action: Optional[Dict[str, Any]], current_state: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Predict benefit of selected action."""
        if not selected_action or not current_state:
            return None

        # Simplified benefit prediction
        # In practice, would use historical data and models
        action = selected_action.get("action", "")

        if action == "switch_to_video":
            return {
                "estimatedAdditionalWork": "video_generation_capacity",
                "estimatedBenefitScore": 0.7,  # Arbitrary score
                "confidence": 0.6,
            }
        elif action == "emergency_release":
            return {
                "estimatedServiceRestoration": "text_service",
                "estimatedBenefitScore": 0.9,
                "confidence": 0.8,
            }
        else:
            return {
                "estimatedBenefitScore": 0.1,
                "confidence": 0.3,
            }

    def _predict_risks(
        self, selected_action: Optional[Dict[str, Any]], current_state: Optional[Dict[str, Any]]
    ) -> List[str]:
        """Predict risks of selected action."""
        risks = []

        if not selected_action:
            risks.append("NO_ACTION_SELECTED")
            return risks

        action = selected_action.get("action", "")

        if action == "switch_to_video":
            risks.append("POTENTIAL_TEXT_SERVICE_DEGRADATION")
            risks.append("SWITCHING_OVERHEAD")
        elif action == "emergency_release":
            risks.append("INCOMPLETE_VIDEO_JOBS")
            risks.append("RESOURCE_WASTE")

        return risks

    def _generate_counterfactual(
        self, selected_action: Optional[Dict[str, Any]], current_state: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Generate counterfactual baseline (what if we did nothing)."""
        if not current_state:
            return None

        return {
            "description": "No change from current state",
            "estimatedUtilization": current_state.get("utilization", 0.0),
            "estimatedQueueLength": current_state.get("queue_length", 0),
            "estimatedServiceImpact": "none",
        }

    def _save_evaluation(self, evaluation: PolicyEvaluation):
        """Save evaluation to database."""
        evaluation_hash = evaluation.compute_hash()

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO policy_evaluations
                    (evaluation_id, policy_id, policy_type, evaluation_mode,
                     evaluation_json, evaluation_hash, evaluated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        evaluation.evaluation_id,
                        evaluation.policy_id,
                        evaluation.policy_type.value,
                        evaluation.evaluation_mode.value,
                        json.dumps(evaluation.to_dict()),
                        evaluation_hash,
                        evaluation.evaluated_at,
                    ),
                )
                conn.commit()
            except sqlite3.IntegrityError:
                # Duplicate evaluation - ignore
                pass

    def get_evaluation(self, evaluation_id: str) -> Optional[PolicyEvaluation]:
        """Get evaluation by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT evaluation_json FROM policy_evaluations WHERE evaluation_id = ?",
                (evaluation_id,),
            )

            row = cursor.fetchone()
            if row:
                eval_dict = json.loads(row["evaluation_json"])
                return PolicyEvaluation(
                    evaluation_id=eval_dict["evaluationId"],
                    policy_id=eval_dict["policyId"],
                    policy_type=PolicyType(eval_dict["policyType"]),
                    evaluation_mode=EvaluationMode(eval_dict["evaluationMode"]),
                    start_time=eval_dict["startTime"],
                    end_time=eval_dict["endTime"],
                    input_summary=eval_dict["inputSummary"],
                    candidates=eval_dict["candidates"],
                    selected_action=eval_dict["selectedAction"],
                    selection_reason=eval_dict["selectionReason"],
                    protection_conditions_met=eval_dict["protectionConditionsMet"],
                    protection_conditions_failed=eval_dict["protectionConditionsFailed"],
                    predicted_benefit=eval_dict["predictedBenefit"],
                    predicted_risks=eval_dict["predictedRisks"],
                    counterfactual_baseline=eval_dict["counterfactualBaseline"],
                    evidence_refs=eval_dict["evidenceRefs"],
                    evaluated_at=eval_dict["evaluatedAt"],
                )
            return None

    def get_evaluations(
        self, policy_id: Optional[str] = None, limit: int = 100
    ) -> List[PolicyEvaluation]:
        """Get evaluations, optionally filtered by policy."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT evaluation_json FROM policy_evaluations WHERE 1=1"
            params = []

            if policy_id:
                query += " AND policy_id = ?"
                params.append(policy_id)

            query += " ORDER BY evaluated_at DESC LIMIT ?"
            params.append(limit)

            cursor = conn.execute(query, params)
            evaluations = []

            for row in cursor.fetchall():
                eval_dict = json.loads(row["evaluation_json"])
                evaluations.append(
                    PolicyEvaluation(
                        evaluation_id=eval_dict["evaluationId"],
                        policy_id=eval_dict["policyId"],
                        policy_type=PolicyType(eval_dict["policyType"]),
                        evaluation_mode=EvaluationMode(eval_dict["evaluationMode"]),
                        start_time=eval_dict["startTime"],
                        end_time=eval_dict["endTime"],
                        input_summary=eval_dict["inputSummary"],
                        candidates=eval_dict["candidates"],
                        selected_action=eval_dict["selectedAction"],
                        selection_reason=eval_dict["selectionReason"],
                        protection_conditions_met=eval_dict["protectionConditionsMet"],
                        protection_conditions_failed=eval_dict["protectionConditionsFailed"],
                        predicted_benefit=eval_dict["predictedBenefit"],
                        predicted_risks=eval_dict["predictedRisks"],
                        counterfactual_baseline=eval_dict["counterfactualBaseline"],
                        evidence_refs=eval_dict["evidenceRefs"],
                        evaluated_at=eval_dict["evaluatedAt"],
                    )
                )

            return evaluations

    def make_scheduling_decision(
        self,
        current_state: Dict[str, Any],
        constraints: Dict[str, Any],
    ) -> SchedulingDecision:
        """Make a scheduling decision based on current state and constraints."""
        decision_id = f"decision-{uuid.uuid4().hex[:12]}"
        timestamp = datetime.utcnow().isoformat() + "Z"

        # Extract state information
        current_workload = current_state.get("current_workload", "unknown")
        utilization = current_state.get("utilization", 0.0)
        queue_length = current_state.get("queue_length", 0)
        available_capacity = current_state.get("available_capacity", 0.0)

        # Make decision based on utilization and constraints
        if utilization > self.HIGH_LOAD_THRESHOLD:
            action = "emergency_release"
            reason = f"High utilization ({utilization:.2%}) exceeds threshold ({self.HIGH_LOAD_THRESHOLD:.2%})"
            confidence = 0.9
        elif utilization < self.LOW_LOAD_THRESHOLD:
            action = "switch_to_video"
            reason = f"Low utilization ({utilization:.2%}) below threshold ({self.LOW_LOAD_THRESHOLD:.2%})"
            confidence = 0.7
        else:
            action = "remain_current"
            reason = f"Utilization ({utilization:.2%}) within acceptable range"
            confidence = 0.8

        # Predict switch time (simplified)
        predicted_switch_time = None
        if action in ["switch_to_video", "emergency_release"]:
            predicted_switch_time = 300.0  # 5 minutes default

        # Predict service impact
        service_impact = None
        if action == "emergency_release":
            service_impact = {
                "textServiceImpact": "restored",
                "videoServiceImpact": "interrupted",
                "estimatedDowntimeSeconds": 60,
            }
        elif action == "switch_to_video":
            service_impact = {
                "textServiceImpact": "degraded",
                "videoServiceImpact": "started",
                "estimatedPerformanceImpact": "moderate",
            }

        # Generate alternatives
        alternatives = []
        if action != "no_change":
            alternatives.append({
                "action": "no_change",
                "description": "Remain in current state",
                "estimatedBenefit": 0.1,
                "estimatedRisk": 0.2,
            })

        if action != "emergency_release" and utilization > 0.5:
            alternatives.append({
                "action": "emergency_release",
                "description": "Emergency release for text service",
                "estimatedBenefit": 0.8,
                "estimatedRisk": 0.6,
            })

        decision = SchedulingDecision(
            decision_id=decision_id,
            timestamp=timestamp,
            current_workload=current_workload,
            available_capacity=available_capacity,
            queue_length=queue_length,
            action=action,
            reason=reason,
            confidence=confidence,
            constraints=constraints,
            predicted_switch_time_seconds=predicted_switch_time,
            predicted_service_impact=service_impact,
            alternatives_considered=alternatives,
        )

        # Save decision
        self._save_decision(decision)

        return decision

    def _save_decision(self, decision: SchedulingDecision):
        """Save scheduling decision to database."""
        decision_hash = hashlib.sha256(
            json.dumps(decision.to_dict(), sort_keys=True).encode()
        ).hexdigest()

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO scheduling_decisions
                    (decision_id, decision_json, decision_hash, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (
                        decision.decision_id,
                        json.dumps(decision.to_dict()),
                        decision_hash,
                        decision.timestamp,
                    ),
                )
                conn.commit()
            except sqlite3.IntegrityError:
                # Duplicate decision - ignore
                pass

    def get_decision(self, decision_id: str) -> Optional[SchedulingDecision]:
        """Get scheduling decision by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT decision_json FROM scheduling_decisions WHERE decision_id = ?",
                (decision_id,),
            )

            row = cursor.fetchone()
            if row:
                decision_dict = json.loads(row["decision_json"])
                return SchedulingDecision(
                    decision_id=decision_dict["decisionId"],
                    timestamp=decision_dict["timestamp"],
                    current_workload=decision_dict["currentWorkload"],
                    available_capacity=decision_dict["availableCapacity"],
                    queue_length=decision_dict["queueLength"],
                    action=decision_dict["action"],
                    reason=decision_dict["reason"],
                    confidence=decision_dict["confidence"],
                    constraints=decision_dict["constraints"],
                    predicted_switch_time_seconds=decision_dict["predictedSwitchTimeSeconds"],
                    predicted_service_impact=decision_dict["predictedServiceImpact"],
                    alternatives_considered=decision_dict["alternativesConsidered"],
                )
            return None


# Global singleton
_evaluator: Optional[PolicyEvaluator] = None


def get_policy_evaluator(db_path: Optional[str] = None) -> PolicyEvaluator:
    """Get or create the global PolicyEvaluator instance."""
    global _evaluator
    if _evaluator is None:
        _evaluator = PolicyEvaluator(db_path)
    return _evaluator