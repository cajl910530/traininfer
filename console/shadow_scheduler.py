#!/usr/bin/env python3
"""Shadow scheduling for TrainInfer v2.1 (P4-7).

Shadow mode runs the **real** policy engine against the live state and records
what it *would* do, without ever touching the cluster. The actual decision is
recorded separately, and the two are compared into a divergence report.

Design rules that keep this honest:

* The shadow action is never caller-supplied: it always comes from
  ``PolicyEvaluator.evaluate_policy``, which is now a thin adapter over the
  single unified implementation ``decision_center.evaluate`` (legacy
  strategies are evaluated there and stored in the decision-center audit DB).
  Shadow mode executes nothing.
* State is built from measured sources only. A missing field stays missing and
  is surfaced as ``missingFields`` / ``UTILIZATION_UNKNOWN``-style protection
  failures, instead of being defaulted to a comfortable zero.
* ``shadowConfidence`` is derived from evidence completeness, not invented:
  1.0 = all protection conditions met on fresh measured data, 0.5 = decision
  pending (debounce not confirmed), 0.0 = insufficient evidence.
* Sampling is deterministic on ``(session, snapshot)`` so a replay of the same
  inputs samples the same points.
* Shadow decisions are marked ``executed: false`` and no write path to K8s is
  reachable from this module.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from _timeutil import utc_now

# The policy engine and the debouncer speak slightly different dialects.
# Everything is normalised into the three canonical decisions before comparison.
CANONICAL_ACTIONS = ("switch_to_video", "switch_to_text", "hold")

ACTION_ALIASES = {
    "switch_to_video": "switch_to_video",
    "emergency_release": "switch_to_text",
    "switch_to_text": "switch_to_text",
    "remain_current": "hold",
    "no_change": "hold",
    "follow_schedule": "hold",
    "hold": "hold",
    "insufficient_evidence": "hold",
}

# Evidence grade -> confidence. Documented, not tuned.
CONFIDENCE_FULL = 1.0
CONFIDENCE_PENDING = 0.5
CONFIDENCE_NONE = 0.0

DEFAULT_MAX_OBSERVATION_AGE_SECONDS = 300.0

# Debouncer reasons that mean "the observation window is not confirmed yet".
# These produce a hold, so the shadow verdict must not be treated as final.
PENDING_DEBOUNCE_REASONS = frozenset(
    {
        "insufficient_confirmation",
        "clock_skew",
        "stale_observation",
        "utilization_unknown",
    }
)


class ShadowSchedulingError(RuntimeError):
    """Raised when a shadow decision cannot be produced from real inputs."""


def canonical_action(raw: Optional[str]) -> Optional[str]:
    """Map a policy/actual action label into the canonical vocabulary."""
    if raw is None:
        return None
    return ACTION_ALIASES.get(str(raw).strip())


def _parse_ts(value: Any) -> Optional[datetime]:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _deterministic_sample(session_id: str, snapshot_key: str) -> float:
    digest = hashlib.sha256(f"{session_id}|{snapshot_key}".encode()).hexdigest()
    # First 8 hex chars -> [0, 1)
    return int(digest[:8], 16) / float(0xFFFFFFFF + 1)


class ShadowScheduler:
    """Computes shadow decisions with the real policy engine."""

    def __init__(
        self,
        data_dir: Optional[str] = None,
        shadow=None,
        evaluator=None,
        profiling_db: Optional[str] = None,
    ):
        self.data_dir = Path(
            data_dir or os.environ.get("TRAININFER_DATA_DIR", "data")
        )
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.shadow_db_path = self.data_dir / "shadow_mode.db"
        self.profiling_db_path = (
            Path(profiling_db) if profiling_db else self.data_dir / "profiling.db"
        )
        self._shadow = shadow
        self._evaluator = evaluator

    # -- lazily constructed collaborators -------------------------------
    @property
    def shadow(self):
        if self._shadow is None:
            import shadow_mode

            self._shadow = shadow_mode.ShadowMode(str(self.shadow_db_path))
        return self._shadow

    @property
    def evaluator(self):
        if self._evaluator is None:
            import policy_evaluator

            self._evaluator = policy_evaluator.PolicyEvaluator(
                str(self.data_dir / "policy_evaluator.db")
            )
        return self._evaluator

    # -- state ---------------------------------------------------------
    def build_state(
        self,
        pool_id: str = "default",
        current_workload: Optional[str] = None,
        max_age_seconds: float = DEFAULT_MAX_OBSERVATION_AGE_SECONDS,
        switch_cost_seconds: Optional[float] = None,
        queue_length: Optional[int] = None,
        extra: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Build a policy input state from measured sources.

        Every field that cannot be measured is reported in ``missing_fields``
        and left as ``None`` — never zero-filled.
        """
        missing: List[str] = []

        utilization = None
        sampled_at = None
        source = None
        rows = self._read_gpu_usage(limit=24)
        if rows:
            latest = rows[0]
            sampled_at = latest.get("timestamp")
            age = None
            parsed = _parse_ts(sampled_at)
            if parsed is None:
                missing.append("sampled_at")
            else:
                age = (datetime.now(timezone.utc) - parsed).total_seconds()
                if age > max_age_seconds or age < -60.0:
                    # 过期/未来样本不能支撑决策
                    missing.append("utilization(fresh)")
                    sampled_at = None
            if sampled_at and latest.get("utilization") is not None:
                utilization = float(latest["utilization"])
                if utilization > 1.0:  # 采集端用百分数时归一
                    utilization = utilization / 100.0
                source = latest.get("source")
            elif sampled_at:
                missing.append("utilization")
        else:
            missing.append("gpu_usage")

        if current_workload is None:
            missing.append("current_workload")
        if switch_cost_seconds is None:
            missing.append("switch_cost_seconds")
        if queue_length is None:
            missing.append("queue_length")

        state: Dict[str, Any] = {
            "pool_id": pool_id,
            "current_workload": current_workload,
            "utilization": utilization,
            "queue_length": queue_length,
            "switch_cost_seconds": switch_cost_seconds,
            "sampled_at": sampled_at,
            "observation_source": source,
            "missing_fields": missing,
            "evidence_refs": (
                [f"gpu_usage:{sampled_at}"] if sampled_at and utilization is not None else []
            ),
        }
        if extra:
            state.update(extra)
        return state

    def _read_gpu_usage(self, limit: int = 24) -> List[Dict[str, Any]]:
        if not self.profiling_db_path.exists():
            return []
        try:
            with sqlite3.connect(str(self.profiling_db_path)) as conn:
                conn.row_factory = sqlite3.Row
                cursor = conn.execute(
                    """
                    SELECT timestamp, gpu_id, utilization, source
                    FROM gpu_usage ORDER BY timestamp DESC LIMIT ?
                    """,
                    (limit,),
                )
                return [dict(row) for row in cursor.fetchall()]
        except sqlite3.Error:
            return []

    # -- observe -------------------------------------------------------
    def observe(
        self,
        session_id: str,
        current_state: Optional[Dict[str, Any]] = None,
        policy_id: Optional[str] = None,
        observed_at: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Compute a shadow decision with the real policy and persist it.

        Returns a payload describing the shadow decision. It never executes.
        """
        session = self.shadow.get_session(session_id)
        if session is None:
            raise ShadowSchedulingError(f"session {session_id} not found")
        # 影子模式没有副作用：NOT_STARTED 的会话在第一次观测时自动开始，
        # 避免"建了会话却永远收不到影子决策"的半接线状态。
        if getattr(session.status, "value", session.status) == "not_started":
            self.shadow.start_session(session_id)
            session = self.shadow.get_session(session_id) or session
        if getattr(session.status, "value", session.status) != "running":
            raise ShadowSchedulingError(
                f"session {session_id} is {getattr(session.status, 'value', session.status)}, not running"
            )
        resolved_policy = policy_id or session.policy_id

        state = current_state if current_state is not None else self.build_state()
        snapshot_key = json.dumps(
            {
                "utilization": state.get("utilization"),
                "queue_length": state.get("queue_length"),
                "switch_cost_seconds": state.get("switch_cost_seconds"),
                "current_workload": state.get("current_workload"),
                "sampled_at": state.get("sampled_at"),
            },
            sort_keys=True,
        )
        sample_value = _deterministic_sample(session_id, snapshot_key)
        if session.sample_rate < 1.0 and sample_value >= session.sample_rate:
            return {
                "sampled": False,
                "sampleValue": round(sample_value, 6),
                "sampleRate": session.sample_rate,
                "reason": "SAMPLE_RATE_SKIPPED",
                "executed": False,
            }

        now = observed_at or (utc_now().isoformat() + "Z")
        evaluation = self.evaluator.evaluate_policy(
            resolved_policy,
            start_time=now,
            end_time=now,
            evaluation_mode=self._observe_mode(),
            current_state=state,
        )

        selected = evaluation.selected_action or {}
        raw_action = selected.get("action")
        shadow_action = canonical_action(raw_action)
        missing_fields = list(state.get("missing_fields") or [])
        failed_conditions = list(evaluation.protection_conditions_failed or [])
        met_conditions = list(evaluation.protection_conditions_met or [])

        debounce = selected.get("debounce") or {}
        pending = False
        if debounce:
            explicit = debounce.get("confirmed")
            if explicit is None:
                pending = debounce.get("reason") in PENDING_DEBOUNCE_REASONS
            else:
                pending = not explicit

        if shadow_action is None:
            shadow_action = "hold"
            missing_fields.append("policy_action")
            confidence = CONFIDENCE_NONE
            basis = "no_action_from_policy"
        elif raw_action == "insufficient_evidence":
            confidence = CONFIDENCE_NONE
            basis = "insufficient_evidence"
            for field in selected.get("missing") or []:
                if field not in missing_fields:
                    missing_fields.append(field)
        elif pending:
            confidence = CONFIDENCE_PENDING
            basis = "debounce_pending"
        elif failed_conditions:
            confidence = CONFIDENCE_PENDING
            basis = "protection_conditions_failed"
        elif missing_fields:
            confidence = CONFIDENCE_PENDING
            basis = "input_fields_missing"
        else:
            confidence = CONFIDENCE_FULL
            basis = "measured_inputs_and_protections_met"

        reason_parts = [str(selected.get("description") or evaluation.selection_reason or "")]
        if pending:
            detail = str(debounce.get("message") or "")
            if detail and detail not in reason_parts[0]:
                reason_parts.append(detail)
        shadow_reason = " | ".join(part for part in reason_parts if part) or "无可用策略理由"

        predicted_benefit = None
        benefit = evaluation.predicted_benefit or {}
        if isinstance(benefit, dict):
            predicted_benefit = benefit.get("estimatedBenefitScore")

        baseline = None
        if session.baseline_policy_id:
            baseline = self._evaluate_baseline(
                session.baseline_policy_id, state, now
            )

        decision = self.shadow.record_shadow_decision(
            session_id=session_id,
            input_state=state,
            shadow_action=shadow_action,
            shadow_reason=shadow_reason,
            shadow_confidence=confidence,
            predicted_benefit=predicted_benefit,
            policy_id=resolved_policy,
            policy_evaluation_id=evaluation.evaluation_id,
            confidence_basis=basis,
            missing_fields=missing_fields,
            protection_conditions_met=met_conditions,
            protection_conditions_failed=failed_conditions,
            baseline=baseline,
        )

        return {
            "sampled": True,
            "decisionId": decision.decision_id,
            "sessionId": session_id,
            "policyId": resolved_policy,
            "policyEvaluationId": evaluation.evaluation_id,
            "shadowAction": shadow_action,
            "shadowReason": shadow_reason,
            "shadowConfidence": confidence,
            "confidenceBasis": basis,
            "missingFields": missing_fields,
            "protectionConditionsMet": met_conditions,
            "protectionConditionsFailed": failed_conditions,
            "predictedBenefit": predicted_benefit,
            "counterfactualBaseline": evaluation.counterfactual_baseline,
            "baseline": baseline,
            "inputState": state,
            "executed": False,
        }

    def _observe_mode(self):
        import policy_evaluator

        return policy_evaluator.EvaluationMode.OBSERVE

    def _evaluate_baseline(
        self, baseline_policy_id: str, state: Dict[str, Any], now: str
    ) -> Optional[Dict[str, Any]]:
        try:
            evaluation = self.evaluator.evaluate_policy(
                baseline_policy_id,
                start_time=now,
                end_time=now,
                evaluation_mode=self._observe_mode(),
                current_state=state,
            )
        except ValueError as exc:  # baseline policy not configured
            return {"policyId": baseline_policy_id, "error": str(exc)}
        selected = evaluation.selected_action or {}
        return {
            "policyId": baseline_policy_id,
            "policyEvaluationId": evaluation.evaluation_id,
            "action": canonical_action(selected.get("action")),
            "reason": selected.get("description") or evaluation.selection_reason,
        }

    # -- actual --------------------------------------------------------
    def record_actual(
        self,
        decision_id: str,
        actual_action: str,
        actual_reason: Optional[str] = None,
        actual_benefit: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Attach the real decision to a shadow decision and compare them."""
        canonical = canonical_action(actual_action)
        if canonical is None:
            raise ShadowSchedulingError(
                f"unknown actual action {actual_action!r}; expected one of {CANONICAL_ACTIONS}"
            )
        ok = self.shadow.record_actual_decision(
            decision_id=decision_id,
            actual_action=canonical,
            actual_reason=actual_reason
            or f"ops recorded {actual_action!r} (raw)",
            actual_benefit=actual_benefit,
        )
        if not ok:
            raise ShadowSchedulingError(f"shadow decision {decision_id} not found")
        decision = self.shadow.get_decision(decision_id)
        if decision is None:
            raise ShadowSchedulingError(f"shadow decision {decision_id} missing after update")
        return decision.to_dict()

    # -- report --------------------------------------------------------
    def report(self, session_id: str) -> Dict[str, Any]:
        return self.shadow.generate_divergence_report(session_id).to_dict()


_scheduler: Optional[ShadowScheduler] = None


def get_shadow_scheduler(data_dir: Optional[str] = None) -> ShadowScheduler:
    """Process-wide singleton, rebuilt when the data dir changes."""
    global _scheduler
    resolved = str(data_dir or os.environ.get("TRAININFER_DATA_DIR", "data"))
    if _scheduler is None or _scheduler.data_dir != Path(resolved):
        _scheduler = ShadowScheduler(data_dir=resolved)
    return _scheduler
