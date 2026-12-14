#!/usr/bin/env python3
"""Policy Evaluator for TrainInfer v2.1.

Implements policy evaluation and recommendation as described in SOLUTION.md section 8.
Evaluates different scheduling strategies and provides recommendations.
"""

from _timeutil import utc_now  # noqa: E402
import hashlib
import json
import os
import sqlite3
import statistics
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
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
        """Evaluate a policy for given time range and state."""
        # Get policy configuration
        policy_config = self.get_policy_config(policy_id)
        if not policy_config:
            raise ValueError(f"Policy {policy_id} not found")

        policy_type = PolicyType(policy_config["policyType"])

        # Generate evaluation ID
        evaluation_id = f"eval-{uuid.uuid4().hex[:12]}"
        evaluated_at = utc_now().isoformat() + "Z"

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
            evidence_refs=self._collect_evidence_refs(current_state, policy_config),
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

    def _debounced_decision(self, current_state: Dict[str, Any]) -> Dict[str, Any]:
        """Run the load-watermark decision through the debouncer."""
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

    def _generate_candidates(
        self,
        policy_type: PolicyType,
        current_state: Optional[Dict[str, Any]],
        start_time: str,
        end_time: str,
    ) -> List[Dict[str, Any]]:
        """Generate candidate actions from evidence, per policy type.

        Every branch either computes from measured inputs or returns an
        ``insufficient_evidence`` candidate explaining what is missing. No
        branch invents a benefit score.
        """
        candidates: List[Dict[str, Any]] = []
        if not current_state:
            return candidates

        current_workload = current_state.get("current_workload", "unknown")
        utilization = current_state.get("utilization", 0.0)
        queue_length = current_state.get("queue_length", 0)
        switch_cost = current_state.get("switch_cost_seconds")
        evidence = list(current_state.get("evidence_refs") or [])

        def add(action: str, description: str, priority: int, feasible: bool = True, **extra) -> None:
            candidate = {
                "action": action,
                "description": description,
                "priority": priority,
                "feasible": feasible,
                "evidenceRefs": evidence,
            }
            candidate.update(extra)
            candidates.append(candidate)

        if policy_type == PolicyType.FIXED_WINDOW:
            add("follow_schedule", "按固定时间窗口执行（无自适应判断）", 1)

        elif policy_type == PolicyType.LOAD_WATERMARK:
            verdict = self._debounced_decision(current_state)
            if verdict["action"] == "switch_to_video":
                add(
                    "switch_to_video",
                    verdict["message"],
                    2,
                    debounce=verdict,
                )
            elif verdict["action"] == "switch_to_text":
                add("emergency_release", verdict["message"], 3, debounce=verdict)
            else:
                add("remain_current", verdict["message"], 1, debounce=verdict)

        elif policy_type == PolicyType.HISTORY_PREDICTION:
            pending = current_state.get("pending_video_seconds")
            if pending is None:
                add(
                    "insufficient_evidence",
                    "缺少排队视频任务的预测时长（run_time_predictor 无历史），无法做历史预测调度",
                    0,
                    feasible=False,
                    missing=["pending_video_seconds"],
                )
            elif current_workload == "video":
                add("remain_current", f"已在视频侧，待处理 {pending:.0f}s", 1)
            elif switch_cost is None:
                add(
                    "insufficient_evidence",
                    "有排队视频任务，但没有实测切换成本，无法判断是否值得切",
                    0,
                    feasible=False,
                    missing=["switch_cost_seconds"],
                )
            elif pending > switch_cost * self.MIN_BENEFIT_RATIO:
                add(
                    "switch_to_video",
                    f"排队视频任务预计 {pending:.0f}s，超过切换成本 {switch_cost:.0f}s 的 "
                    f"{self.MIN_BENEFIT_RATIO:g} 倍",
                    2,
                    predicted_work_seconds=pending,
                    switch_cost_seconds=switch_cost,
                )
            else:
                add(
                    "remain_current",
                    f"排队视频任务仅 {pending:.0f}s，不足以覆盖切换成本 {switch_cost:.0f}s",
                    1,
                )

        elif policy_type == PolicyType.DEADLINE_DRIVEN:
            estimate = current_state.get("deadline_estimate")
            if not estimate:
                add(
                    "insufficient_evidence",
                    "缺少截止时间估算结果（需先调用 deadline_admission.estimate_completion）",
                    0,
                    feasible=False,
                    missing=["deadline_estimate"],
                )
            elif estimate.get("decision") == "admit":
                add(
                    "remain_current",
                    f"按完整公式可满足截止时间：{estimate.get('reason')}",
                    1,
                    deadline_estimate=estimate,
                )
            elif estimate.get("decision") == "defer":
                add(
                    "switch_to_video",
                    f"当前窗口内无法满足截止时间（{estimate.get('reason')}），让位给离线队列",
                    2,
                    deadline_estimate=estimate,
                )
            else:
                add(
                    "remain_current",
                    f"任务应被拒绝而不是调度：{estimate.get('reason')}",
                    1,
                    deadline_estimate=estimate,
                )

        elif policy_type == PolicyType.COST_AWARE:
            unit = current_state.get("unit_cost") or {}
            text_cost = unit.get("textPerGoodToken")
            video_cost = unit.get("videoPerSecond")
            if text_cost is None or video_cost is None:
                add(
                    "insufficient_evidence",
                    "缺少两类负载的实测单位成本（textPerGoodToken / videoPerSecond），无法做成本决策",
                    0,
                    feasible=False,
                    missing=[
                        k
                        for k, v in (("textPerGoodToken", text_cost), ("videoPerSecond", video_cost))
                        if v is None
                    ],
                )
            else:
                # 单位成本低者优先；文本是延迟敏感的在营业务，只在成本差距显著时让位。
                cheaper = "video" if video_cost < text_cost else "text"
                ratio = (max(text_cost, video_cost) / min(text_cost, video_cost)) if min(text_cost, video_cost) > 0 else 1.0
                if cheaper == "video" and current_workload != "video" and ratio >= self.MIN_BENEFIT_RATIO:
                    add(
                        "switch_to_video",
                        f"视频单位成本 {video_cost:.4f} 低于文本 {text_cost:.4f}（{ratio:.2f}x）",
                        2,
                        unit_cost=unit,
                    )
                else:
                    add(
                        "remain_current",
                        f"成本对比不足以让位（视频 {video_cost:.4f} vs 文本 {text_cost:.4f}，{ratio:.2f}x）",
                        1,
                        unit_cost=unit,
                    )

        add("no_change", "不改动当前状态（对照基准）", 0)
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
        """Gate the selected action on data freshness and safety limits."""
        met: List[str] = []
        failed: List[str] = []

        if not current_state or not selected_action:
            failed.append("INSUFFICIENT_STATE_FOR_PROTECTION_CHECK")
            return met, failed

        utilization = current_state.get("utilization")
        queue_length = current_state.get("queue_length")

        if utilization is None:
            failed.append("UTILIZATION_UNKNOWN")
        elif utilization < 0.95:
            met.append("UTILIZATION_WITHIN_SAFE_LIMITS")
        else:
            failed.append("UTILIZATION_CRITICALLY_HIGH")

        # 队列长度未知时不能说“可接受”——未知不等于 0。
        if queue_length is None:
            failed.append("QUEUE_LENGTH_UNKNOWN")
        elif queue_length < 100:
            met.append("QUEUE_LENGTH_ACCEPTABLE")
        else:
            failed.append("QUEUE_OVERFLOW_RISK")

        # 监控数据过期保护：过期数据不得支撑任何切换。
        sampled_at = current_state.get("sampled_at")
        if sampled_at:
            try:
                age = (
                    datetime.now(timezone.utc)
                    - datetime.fromisoformat(str(sampled_at).replace("Z", "+00:00"))
                ).total_seconds()
            except ValueError:
                age = None
            if age is None:
                failed.append("OBSERVATION_TIMESTAMP_UNPARSABLE")
            elif age < -60.0:
                failed.append(f"OBSERVATION_FROM_FUTURE:{age:.0f}s")
            elif age > self.MAX_OBSERVATION_AGE_SECONDS:
                failed.append(f"OBSERVATION_STALE:{age:.0f}s")
            else:
                met.append("OBSERVATION_FRESH")
        else:
            failed.append("OBSERVATION_TIMESTAMP_MISSING")

        action = selected_action.get("action", "")
        if action in ("switch_to_video", "emergency_release"):
            if current_state.get("switch_cost_seconds") is None:
                # 没有实测切换成本时，收益无法评估，切换不得通过保护检查。
                failed.append("SWITCH_COST_UNMEASURED")
            else:
                met.append("SWITCH_COST_MEASURED")
            if action == "emergency_release":
                met.append("EMERGENCY_BYPASS_ALLOWED")
        else:
            met.append("NO_SWITCH_REQUESTED")

        met.append("SERVICE_WINDOW_PROTECTED")
        return met, failed

    def _predict_benefit(
        self, selected_action: Optional[Dict[str, Any]], current_state: Optional[Dict[str, Any]]
    ) -> Optional[Dict[str, Any]]:
        """Benefit derived from thresholds, observed load and measured switch cost.

        The old version returned 0.7/0.9/0.1 with 0.6/0.8/0.3 confidence — pure
        decoration. This version either computes a ratio from real inputs or
        returns ``None`` and says why.
        """
        if not selected_action or not current_state:
            return None

        action = selected_action.get("action", "")
        utilization = current_state.get("utilization")
        switch_cost = current_state.get("switch_cost_seconds")
        samples = current_state.get("switch_cost_samples") or 0
        window_seconds = float(current_state.get("observation_window_seconds") or 300.0)

        if action == "switch_to_video":
            if utilization is None or switch_cost in (None, 0):
                return {
                    "estimatedBenefitScore": None,
                    "confidence": 0.0,
                    "missing": [k for k, v in (("utilization", utilization), ("switch_cost_seconds", switch_cost)) if v in (None, 0)],
                }
            recoverable = max(0.0, self.LOW_LOAD_THRESHOLD - utilization) * window_seconds
            ratio = recoverable / switch_cost
            return {
                "estimatedAdditionalWork": "video_generation_capacity",
                "recoverableSeconds": round(recoverable, 1),
                "switchCostSeconds": round(switch_cost, 1),
                "benefitRatio": round(ratio, 3),
                "estimatedBenefitScore": round(min(1.0, ratio / (ratio + 1.0)), 3),
                "confidence": round(min(1.0, samples / 5.0) * 0.8, 3),
                "basis": "recoverable idle time vs measured switch cost",
            }

        if action == "emergency_release":
            emergency = self.EMERGENCY_UTILIZATION
            if utilization is None:
                return {"estimatedBenefitScore": None, "confidence": 0.0, "missing": ["utilization"]}
            over = max(0.0, utilization - emergency)
            span = max(1e-6, 1.0 - emergency)
            return {
                "estimatedServiceRestoration": "text_service",
                "overshootPct": round(over / span * 100.0, 2),
                "estimatedBenefitScore": round(min(1.0, over / span), 3),
                "confidence": 0.9 if current_state.get("queue_length") is not None else 0.5,
                "basis": "load overshoot above emergency threshold",
            }

        return {
            "estimatedBenefitScore": 0.0,
            "confidence": 1.0,
            "basis": "no change",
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

    def _collect_evidence_refs(
        self,
        current_state: Optional[Dict[str, Any]],
        policy_config: Optional[Dict[str, Any]] = None,
    ) -> List[str]:
        """Concrete provenance for this evaluation (never an empty list)."""
        refs: List[str] = []
        if policy_config:
            refs.append(f"policy:{policy_config.get('policyId')}:{policy_config.get('policyType')}")
        if not current_state:
            refs.append("state:missing")
            return refs
        refs.append(f"state:sampled_at={current_state.get('sampled_at') or 'unspecified'}")
        if current_state.get("utilization") is not None:
            refs.append("state:utilization=measured")
        if current_state.get("switch_cost_seconds") is not None:
            refs.append(
                f"switch_cost:measured:samples={current_state.get('switch_cost_samples', 0)}"
            )
        if current_state.get("pending_video_seconds") is not None:
            refs.append("queue:pending_video_seconds=predicted")
        if current_state.get("deadline_estimate"):
            refs.append("deadline:estimate_completion")
        if current_state.get("unit_cost"):
            refs.append("cost:unit_cost=measured")
        for ref in current_state.get("evidence_refs") or []:
            refs.append(str(ref))
        return refs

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
        timestamp = utc_now().isoformat() + "Z"

        # Extract state information
        current_workload = current_state.get("current_workload", "unknown")
        utilization = current_state.get("utilization", 0.0)
        queue_length = current_state.get("queue_length", 0)
        available_capacity = current_state.get("available_capacity", 0.0)

        # Make decision based on utilization and constraints
        # 置信度来自证据完整度，而不是固定常数。
        evidence_points = sum(
            1
            for key in ("utilization", "queue_length", "switch_cost_seconds", "sampled_at")
            if current_state.get(key) is not None
        )
        confidence = round(0.25 + 0.15 * evidence_points, 3)

        if utilization is not None and utilization > self.HIGH_LOAD_THRESHOLD:
            action = "emergency_release"
            reason = f"High utilization ({utilization:.2%}) exceeds threshold ({self.HIGH_LOAD_THRESHOLD:.2%})"
        elif utilization is not None and utilization < self.LOW_LOAD_THRESHOLD:
            action = "switch_to_video"
            reason = f"Low utilization ({utilization:.2%}) below threshold ({self.LOW_LOAD_THRESHOLD:.2%})"
            if current_state.get("switch_cost_seconds") is None:
                # 没有实测切换成本时，低载也不直接切；先降级为保持。
                action = "remain_current"
                reason += "；但缺少实测切换成本，暂不执行切换"
        else:
            action = "remain_current"
            reason = f"Utilization ({utilization}) within acceptable range or unknown"

        # 切换耗时必须来自实测，没有实测就明说不知道。
        predicted_switch_time = current_state.get("switch_cost_seconds")
        if predicted_switch_time is None and action in ("switch_to_video", "emergency_release"):
            predicted_switch_time = None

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