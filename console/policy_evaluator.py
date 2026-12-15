#!/usr/bin/env python3
"""Policy Evaluator adapter for TrainInfer v2.1.

The policy *decision logic* no longer lives here: every strategy
(``fixed_window`` / ``load_watermark`` / ``history_prediction`` /
``deadline_driven`` / ``cost_aware``) is evaluated by the single unified
implementation in ``decision_center.evaluate`` (``policy["strategy"]``).

This module keeps the legacy public surface — ``PolicyType``, ``EvaluationMode``,
``PolicyEvaluation`` and ``PolicyEvaluator.evaluate_policy`` — as a thin adapter
that:

1. loads the stored policy configuration;
2. computes the only stateful legacy input (the load-watermark debouncer
   verdict) outside the pure evaluator;
3. calls ``decision_center.evaluate(..., mode=...)``;
4. saves the unified decision to the decision-center audit store and projects
   the result back into a ``PolicyEvaluation`` view for old callers.
"""

from _timeutil import utc_now  # noqa: E402
import hashlib
import json
import os
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional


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


def _parse_timestamp(value: Any) -> datetime:
    if not value:
        return datetime.now(timezone.utc)
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


class PolicyEvaluator:
    """Legacy policy evaluation API backed by the unified decision center."""

    # Default thresholds (kept for the stateful debouncer and compatibility).
    LOW_LOAD_THRESHOLD = 0.30  # 30% utilization
    HIGH_LOAD_THRESHOLD = 0.75  # 75% utilization
    LOW_LOAD_CONFIRMATION_WINDOWS = 3  # Need 3 consecutive windows
    EMERGENCY_UTILIZATION = 0.90  # 在线负载达到此值立即让路
    MIN_BENEFIT_RATIO = 2.0  # 收益须超过成本 2 倍才值得切换
    MAX_OBSERVATION_AGE_SECONDS = 180.0  # 超过 3 分钟的观测视为过期
    DEFAULT_SAFETY_MARGIN_SECONDS = 300  # 5 minutes

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "policy_evaluator.db")
        self.db_path = db_path
        self._debouncer = None
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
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
            conn.execute("""
                CREATE TABLE IF NOT EXISTS scheduling_decisions (
                    decision_id TEXT PRIMARY KEY,
                    decision_json TEXT NOT NULL,
                    decision_hash TEXT UNIQUE,
                    created_at TEXT NOT NULL
                )
            """)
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
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_evaluations_policy_time
                ON policy_evaluations (policy_id, evaluated_at)
            """)
            conn.commit()

    def save_policy_config(
        self, policy_id: str, policy_type: PolicyType, config: Dict[str, Any], is_active: bool = False
    ) -> bool:
        """Save policy configuration."""
        now = utc_now().isoformat() + "Z"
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
        """Evaluate a stored policy through the unified decision center."""
        import decision_center

        policy_config = self.get_policy_config(policy_id)
        if not policy_config:
            raise ValueError(f"Policy {policy_id} not found")
        policy_type = PolicyType(policy_config["policyType"])

        state = dict(current_state) if isinstance(current_state, dict) else {}
        now_dt = _parse_timestamp(start_time)

        history: Dict[str, Any] = {}
        if policy_type == PolicyType.LOAD_WATERMARK and state:
            # Stateful debouncer stays outside the pure evaluator; its verdict
            # is passed in as evidence.
            history["debounce"] = self._debounced_decision(state)

        workload_name = str(state.get("current_workload") or "unknown")
        workloads = [{"name": workload_name, "type": "legacy"}]
        mode = (
            "production"
            if evaluation_mode == EvaluationMode.ACTIVE
            else "shadow"
        )
        config = policy_config.get("config") if isinstance(policy_config.get("config"), dict) else {}
        policy_version = str(config.get("version") or "v1")

        decision = decision_center.evaluate(
            state if state else {},
            workloads,
            {"optimization": "legacy_policy_evaluation"},
            history,
            now=now_dt,
            mode=mode,
            policy_id=policy_id,
            policy_version=policy_version,
            policy={
                "strategy": policy_type.value,
                "policy_config": config,
            },
        )

        try:
            store = decision_center.DecisionStore(
                Path(self.db_path).with_name("decision_center.db")
            )
            store.record(decision)
        except Exception:  # noqa: BLE001 - audit failure must not break legacy API
            pass

        legacy = decision.get("legacy") or {}
        evaluation = PolicyEvaluation(
            evaluation_id=decision["decision_id"],
            policy_id=policy_id,
            policy_type=policy_type,
            evaluation_mode=evaluation_mode,
            start_time=start_time,
            end_time=end_time,
            input_summary=self._summarize_input_data(current_state, start_time, end_time),
            candidates=legacy.get("candidates") or [],
            selected_action=legacy.get("selected_action"),
            selection_reason=legacy.get("selection_reason"),
            protection_conditions_met=legacy.get("protection_conditions_met") or [],
            protection_conditions_failed=legacy.get("protection_conditions_failed") or [],
            predicted_benefit=legacy.get("predicted_benefit"),
            predicted_risks=legacy.get("predicted_risks") or [],
            counterfactual_baseline=legacy.get("counterfactual_baseline"),
            evidence_refs=legacy.get("evidence_refs") or [],
            evaluated_at=decision["timestamp"],
        )
        self._save_evaluation(evaluation)
        return evaluation

    def _summarize_input_data(
        self, current_state: Optional[Dict[str, Any]], start_time: str, end_time: str
    ) -> Dict[str, Any]:
        """Summarize input data for evaluation."""
        if not current_state:
            return {"status": "no_current_state_provided"}
        return {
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

    def _calculate_duration_seconds(self, start_time: str, end_time: str) -> float:
        start_dt = _parse_timestamp(start_time)
        end_dt = _parse_timestamp(end_time)
        return (end_dt - start_dt).total_seconds()

    def _debounced_decision(self, current_state: Dict[str, Any]) -> Dict[str, Any]:
        """Run the load-watermark observation through the stateful debouncer."""
        import switch_debounce

        if self._debouncer is None:
            data_dir = str(Path(self.db_path).parent)
            self._debouncer = switch_debounce.SwitchDebouncer(
                switch_debounce.DebounceConfig(
                    low_threshold=self.LOW_LOAD_THRESHOLD,
                    high_threshold=self.HIGH_LOAD_THRESHOLD,
                    confirm_windows=self.LOW_LOAD_CONFIRMATION_WINDOWS,
                ),
                Path(self.db_path).with_name("switch_debounce.db"),
            )
        sampled_at = current_state.get("sampled_at")
        if isinstance(sampled_at, str):
            try:
                sampled_at = datetime.fromisoformat(sampled_at.replace("Z", "+00:00"))
            except ValueError:
                sampled_at = None
        return self._debouncer.observe(
            pool_id=current_state.get("pool_id", "default"),
            utilization=current_state.get("utilization"),
            sampled_at=sampled_at,
            current_workload=current_state.get("current_workload", "unknown"),
            queue_length=current_state.get("queue_length", 0) or 0,
            switch_cost_seconds=current_state.get("switch_cost_seconds"),
        )

    def _save_evaluation(self, evaluation: PolicyEvaluation):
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
                pass

    def get_evaluation(self, evaluation_id: str) -> Optional[PolicyEvaluation]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT evaluation_json FROM policy_evaluations WHERE evaluation_id = ?",
                (evaluation_id,),
            ).fetchone()
        return self._from_json(row["evaluation_json"]) if row else None

    @staticmethod
    def _from_json(raw: str) -> PolicyEvaluation:
        data = json.loads(raw)
        return PolicyEvaluation(
            evaluation_id=data["evaluationId"],
            policy_id=data["policyId"],
            policy_type=PolicyType(data["policyType"]),
            evaluation_mode=EvaluationMode(data["evaluationMode"]),
            start_time=data["startTime"],
            end_time=data["endTime"],
            input_summary=data["inputSummary"],
            candidates=data["candidates"],
            selected_action=data["selectedAction"],
            selection_reason=data["selectionReason"],
            protection_conditions_met=data["protectionConditionsMet"],
            protection_conditions_failed=data["protectionConditionsFailed"],
            predicted_benefit=data["predictedBenefit"],
            predicted_risks=data["predictedRisks"],
            counterfactual_baseline=data["counterfactualBaseline"],
            evidence_refs=data["evidenceRefs"],
            evaluated_at=data["evaluatedAt"],
        )

    def get_evaluations(
        self, policy_id: Optional[str] = None, limit: int = 100
    ) -> List[PolicyEvaluation]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            query = "SELECT evaluation_json FROM policy_evaluations WHERE 1=1"
            params: List[Any] = []
            if policy_id:
                query += " AND policy_id = ?"
                params.append(policy_id)
            query += " ORDER BY evaluated_at DESC LIMIT ?"
            params.append(limit)
            rows = conn.execute(query, params).fetchall()
        return [self._from_json(row["evaluation_json"]) for row in rows]

    def make_scheduling_decision(
        self,
        current_state: Dict[str, Any],
        constraints: Dict[str, Any],
    ) -> SchedulingDecision:
        """Compatibility shim: evaluate through ``decision_center`` as well."""
        import decision_center

        now_dt = datetime.now(timezone.utc)
        utilization = current_state.get("utilization")
        switch_cost = current_state.get("switch_cost_seconds")
        if utilization is not None and utilization > self.HIGH_LOAD_THRESHOLD:
            verdict = {
                "action": "switch_to_text",
                "message": f"High utilization ({utilization:.2%}) exceeds threshold ({self.HIGH_LOAD_THRESHOLD:.2%})",
                "confirmed": True,
            }
        elif utilization is not None and utilization < self.LOW_LOAD_THRESHOLD:
            message = f"Low utilization ({utilization:.2%}) below threshold ({self.LOW_LOAD_THRESHOLD:.2%})"
            if switch_cost is None:
                verdict = {
                    "action": "remain_current",
                    "message": message + "；但缺少实测切换成本，暂不执行切换",
                    "confirmed": True,
                }
            else:
                verdict = {"action": "switch_to_video", "message": message, "confirmed": True}
        else:
            verdict = {
                "action": "remain_current",
                "message": f"Utilization ({utilization}) within acceptable range or unknown",
                "confirmed": True,
            }

        workload_name = str(current_state.get("current_workload") or "unknown")
        decision = decision_center.evaluate(
            dict(current_state),
            [{"name": workload_name, "type": "legacy"}],
            {"optimization": "legacy_scheduling_decision"},
            {"debounce": verdict},
            now=now_dt,
            mode="shadow",
            policy_id="legacy-load-watermark",
            policy_version="v1",
            policy={"strategy": "load_watermark", "policy_config": {}},
        )
        legacy = decision.get("legacy") or {}
        selected = legacy.get("selected_action") or verdict
        legacy_action = selected.get("action", "remain_current")

        evidence_points = sum(
            1
            for key in ("utilization", "queue_length", "switch_cost_seconds", "sampled_at")
            if current_state.get(key) is not None
        )
        confidence = round(0.25 + 0.15 * evidence_points, 3)

        if legacy_action == "emergency_release":
            service_impact = {
                "textServiceImpact": "restored",
                "videoServiceImpact": "interrupted",
                "estimatedDowntimeSeconds": 60,
            }
        elif legacy_action == "switch_to_video":
            service_impact = {
                "textServiceImpact": "degraded",
                "videoServiceImpact": "started",
                "estimatedPerformanceImpact": "moderate",
            }
        else:
            service_impact = None

        alternatives = [
            {"action": item.get("action"), "description": item.get("reason")}
            for item in (decision.get("explanation") or {}).get("rejected_alternatives", [])
        ]
        scheduling_decision = SchedulingDecision(
            decision_id=decision["decision_id"],
            timestamp=decision["timestamp"],
            current_workload=current_state.get("current_workload", "unknown"),
            available_capacity=current_state.get("available_capacity", 0.0),
            queue_length=current_state.get("queue_length", 0),
            action=legacy_action,
            reason=str(selected.get("description") or (decision["explanation"]["reasons"] or [""])[0]),
            confidence=confidence,
            constraints=constraints,
            predicted_switch_time_seconds=switch_cost
            if legacy_action in ("switch_to_video", "emergency_release")
            else None,
            predicted_service_impact=service_impact,
            alternatives_considered=alternatives,
        )
        self._save_decision(scheduling_decision)
        return scheduling_decision

    def _save_decision(self, decision: SchedulingDecision):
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
                pass

    def get_decision(self, decision_id: str) -> Optional[SchedulingDecision]:
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT decision_json FROM scheduling_decisions WHERE decision_id = ?",
                (decision_id,),
            ).fetchone()
        if not row:
            return None
        data = json.loads(row["decision_json"])
        return SchedulingDecision(
            decision_id=data["decisionId"],
            timestamp=data["timestamp"],
            current_workload=data["currentWorkload"],
            available_capacity=data["availableCapacity"],
            queue_length=data["queueLength"],
            action=data["action"],
            reason=data["reason"],
            confidence=data["confidence"],
            constraints=data["constraints"],
            predicted_switch_time_seconds=data["predictedSwitchTimeSeconds"],
            predicted_service_impact=data["predictedServiceImpact"],
            alternatives_considered=data["alternativesConsidered"],
        )


# Global singleton
_evaluator: Optional[PolicyEvaluator] = None


def get_policy_evaluator(db_path: Optional[str] = None) -> PolicyEvaluator:
    """Get or create the global PolicyEvaluator instance."""
    global _evaluator
    if _evaluator is None:
        _evaluator = PolicyEvaluator(db_path)
    return _evaluator
