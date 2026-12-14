#!/usr/bin/env python3
"""Cost Calculator for TrainInfer v2.1.

Implements cost calculation and value reporting as described in SOLUTION.md section 6.
Calculates card-hours, energy consumption, and cost analysis for different workloads.
"""

from _timeutil import utc_now  # noqa: E402
import hashlib
import json
import os
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple


class BaselineType(str, Enum):
    """Types of baselines for comparison."""

    REAL_DUAL_CARD = "real_dual_card"  # Actual dual-card setup
    SERIAL_TEST = "serial_test"  # Serial test on same machine
    REPLAY_ESTIMATE = "replay_estimate"  # Historical replay estimate
    THEORETICAL_RENTAL = "theoretical_rental"  # Theoretical rental cost


class WorkloadCategory(str, Enum):
    """Workload categories for cost attribution."""

    TEXT_SERVICE = "text_service"
    VIDEO_GENERATION = "video_generation"
    TRAINING = "training"
    TRANSITION = "transition"
    INFRASTRUCTURE = "infrastructure"
    UNATTRIBUTED = "unattributed"


@dataclass
class PricingConfig:
    """Pricing configuration for cost calculation."""

    config_id: str
    currency: str  # CNY, USD, etc.
    card_hour_rate: float  # Price per card-hour
    includes_electricity: bool  # Whether rate includes electricity
    electricity_rate: Optional[float] = None  # Electricity rate per kWh if not included
    other_costs: Dict[str, float] = None  # Other cost components
    effective_from: str = ""
    effective_to: Optional[str] = None

    def __post_init__(self):
        if self.effective_from == "":
            self.effective_from = utc_now().isoformat() + "Z"
        if self.other_costs is None:
            self.other_costs = {}

    def to_dict(self) -> Dict[str, Any]:
        return {
            "configId": self.config_id,
            "currency": self.currency,
            "cardHourRate": self.card_hour_rate,
            "includesElectricity": self.includes_electricity,
            "electricityRate": self.electricity_rate,
            "otherCosts": self.other_costs,
            "effectiveFrom": self.effective_from,
            "effectiveTo": self.effective_to,
        }

    def calculate_card_cost(self, card_hours: float) -> float:
        """Calculate cost for given card hours."""
        base_cost = card_hours * self.card_hour_rate

        if not self.includes_electricity and self.electricity_rate:
            # Electricity cost would be added separately based on energy consumption
            pass

        # Add other costs
        other_cost = sum(self.other_costs.values()) * card_hours

        return base_cost + other_cost


@dataclass
class WorkloadMetrics:
    """Workload metrics for cost analysis."""

    pool_id: str
    workload_category: WorkloadCategory
    start_time: str
    end_time: str

    # Text service metrics
    text_requests_total: int = 0
    text_requests_successful: int = 0
    text_requests_qualified: int = 0  # Meet SLO
    text_latency_p50_ms: Optional[float] = None
    text_latency_p95_ms: Optional[float] = None
    text_latency_p99_ms: Optional[float] = None

    # Video generation metrics
    video_jobs_submitted: int = 0
    video_jobs_completed: int = 0
    video_jobs_failed: int = 0
    video_jobs_deferred: int = 0
    video_avg_duration_seconds: Optional[float] = None

    # Training metrics
    training_steps_committed: int = 0
    training_samples_processed: int = 0
    training_recompute_steps: int = 0

    # Resource usage
    card_hours_used: float = 0.0
    energy_kwh_used: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "poolId": self.pool_id,
            "workloadCategory": self.workload_category.value,
            "startTime": self.start_time,
            "endTime": self.end_time,
            "textRequestsTotal": self.text_requests_total,
            "textRequestsSuccessful": self.text_requests_successful,
            "textRequestsQualified": self.text_requests_qualified,
            "textLatencyP50Ms": self.text_latency_p50_ms,
            "textLatencyP95Ms": self.text_latency_p95_ms,
            "textLatencyP99Ms": self.text_latency_p99_ms,
            "videoJobsSubmitted": self.video_jobs_submitted,
            "videoJobsCompleted": self.video_jobs_completed,
            "videoJobsFailed": self.video_jobs_failed,
            "videoJobsDeferred": self.video_jobs_deferred,
            "videoAvgDurationSeconds": self.video_avg_duration_seconds,
            "trainingStepsCommitted": self.training_steps_committed,
            "trainingSamplesProcessed": self.training_samples_processed,
            "trainingRecomputeSteps": self.training_recompute_steps,
            "cardHoursUsed": self.card_hours_used,
            "energyKwhUsed": self.energy_kwh_used,
        }


@dataclass
class ValueReport:
    """Value report for a specific time period."""

    report_id: str
    pool_id: str
    night: str  # Business date
    baseline_id: Optional[str]
    baseline_type: Optional[BaselineType]

    # Coverage and quality
    coverage_percentage: float
    missing_data_reasons: List[str]

    # Cost breakdown
    total_cost: float
    currency: str
    cost_breakdown: Dict[str, float]  # Category -> cost

    # Productivity metrics
    qualified_requests: int
    completed_videos: int
    training_steps: int

    # Efficiency metrics
    cost_per_qualified_request: Optional[float]
    cost_per_video: Optional[float]
    cost_per_training_step: Optional[float]

    # Comparison with baseline
    baseline_comparison: Optional[Dict[str, Any]]
    is_comparable: bool
    non_comparable_reasons: List[str]

    # Evidence
    evidence_refs: List[str]
    raw_data_hash: str

    created_at: str
    card_hours: Optional[float] = None
    request_count: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "cardHours": self.card_hours,
            "requestCount": self.request_count,
            "reportId": self.report_id,
            "poolId": self.pool_id,
            "night": self.night,
            "baselineId": self.baseline_id,
            "baselineType": self.baseline_type.value if self.baseline_type else None,
            "coveragePercentage": self.coverage_percentage,
            "missingDataReasons": self.missing_data_reasons,
            "totalCost": self.total_cost,
            "currency": self.currency,
            "costBreakdown": self.cost_breakdown,
            "qualifiedRequests": self.qualified_requests,
            "completedVideos": self.completed_videos,
            "trainingSteps": self.training_steps,
            "costPerQualifiedRequest": self.cost_per_qualified_request,
            "costPerVideo": self.cost_per_video,
            "costPerTrainingStep": self.cost_per_training_step,
            "baselineComparison": self.baseline_comparison,
            "isComparable": self.is_comparable,
            "nonComparableReasons": self.non_comparable_reasons,
            "evidenceRefs": self.evidence_refs,
            "rawDataHash": self.raw_data_hash,
            "createdAt": self.created_at,
        }

    def compute_hash(self) -> str:
        """Compute hash for deduplication."""
        content = json.dumps(self.to_dict(), sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()


class CostCalculator:
    """Calculates costs and generates value reports."""

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "cost_calculator.db")
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Pricing configurations
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pricing_configs (
                    config_id TEXT PRIMARY KEY,
                    currency TEXT NOT NULL,
                    card_hour_rate REAL NOT NULL,
                    includes_electricity INTEGER NOT NULL,
                    electricity_rate REAL,
                    other_costs_json TEXT,
                    effective_from TEXT NOT NULL,
                    effective_to TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Workload metrics
            conn.execute("""
                CREATE TABLE IF NOT EXISTS workload_metrics (
                    metrics_id TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    workload_category TEXT NOT NULL,
                    start_time TEXT NOT NULL,
                    end_time TEXT NOT NULL,
                    metrics_json TEXT NOT NULL,
                    metrics_hash TEXT UNIQUE,
                    created_at TEXT NOT NULL
                )
            """)

            # Value reports
            conn.execute("""
                CREATE TABLE IF NOT EXISTS value_reports (
                    report_id TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    night TEXT NOT NULL,
                    baseline_id TEXT DEFAULT '',
                    baseline_type TEXT,
                    report_json TEXT NOT NULL,
                    report_hash TEXT UNIQUE,
                    revision INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    UNIQUE(pool_id, night, baseline_id, revision)
                )
            """)

            # Baselines
            conn.execute("""
                CREATE TABLE IF NOT EXISTS baselines (
                    baseline_id TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    baseline_type TEXT NOT NULL,
                    description TEXT,
                    config_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_metrics_pool_time
                ON workload_metrics (pool_id, start_time, end_time)
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_reports_pool_night
                ON value_reports (pool_id, night)
            """)

            conn.commit()

    def save_pricing_config(self, config: PricingConfig) -> bool:
        """Save pricing configuration."""
        now = utc_now().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO pricing_configs
                (config_id, currency, card_hour_rate, includes_electricity,
                 electricity_rate, other_costs_json, effective_from, effective_to, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    config.config_id,
                    config.currency,
                    config.card_hour_rate,
                    1 if config.includes_electricity else 0,
                    config.electricity_rate,
                    json.dumps(config.other_costs),
                    config.effective_from,
                    config.effective_to,
                    now,
                ),
            )
            conn.commit()
            return True

    def get_active_pricing_config(self, as_of_time: Optional[str] = None) -> Optional[PricingConfig]:
        """Get active pricing configuration for given time."""
        if as_of_time is None:
            as_of_time = utc_now().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                """
                SELECT * FROM pricing_configs
                WHERE effective_from <= ?
                AND (effective_to IS NULL OR effective_to > ?)
                ORDER BY effective_from DESC LIMIT 1
                """,
                (as_of_time, as_of_time),
            )

            row = cursor.fetchone()
            if row:
                return PricingConfig(
                    config_id=row["config_id"],
                    currency=row["currency"],
                    card_hour_rate=row["card_hour_rate"],
                    includes_electricity=bool(row["includes_electricity"]),
                    electricity_rate=row["electricity_rate"],
                    other_costs=json.loads(row["other_costs_json"]) if row["other_costs_json"] else {},
                    effective_from=row["effective_from"],
                    effective_to=row["effective_to"],
                )
            return None

    def save_workload_metrics(self, metrics: WorkloadMetrics) -> bool:
        """Save workload metrics."""
        metrics_hash = hashlib.sha256(
            json.dumps(metrics.to_dict(), sort_keys=True).encode()
        ).hexdigest()

        now = utc_now().isoformat() + "Z"
        metrics_id = f"metrics-{uuid.uuid4().hex[:12]}"

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO workload_metrics
                    (metrics_id, pool_id, workload_category, start_time, end_time,
                     metrics_json, metrics_hash, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        metrics_id,
                        metrics.pool_id,
                        metrics.workload_category.value,
                        metrics.start_time,
                        metrics.end_time,
                        json.dumps(metrics.to_dict()),
                        metrics_hash,
                        now,
                    ),
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                # Duplicate metrics - ignore
                return False

    def get_workload_metrics(
        self, pool_id: str, start_time: str, end_time: str
    ) -> List[WorkloadMetrics]:
        """Get workload metrics for pool and time range."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                """
                SELECT metrics_json FROM workload_metrics
                WHERE pool_id = ?
                AND start_time >= ?
                AND end_time <= ?
                ORDER BY start_time
                """,
                (pool_id, start_time, end_time),
            )

            metrics_list = []
            for row in cursor.fetchall():
                metrics_dict = json.loads(row["metrics_json"])
                metrics_list.append(
                    WorkloadMetrics(
                        pool_id=metrics_dict["poolId"],
                        workload_category=WorkloadCategory(metrics_dict["workloadCategory"]),
                        start_time=metrics_dict["startTime"],
                        end_time=metrics_dict["endTime"],
                        text_requests_total=metrics_dict["textRequestsTotal"],
                        text_requests_successful=metrics_dict["textRequestsSuccessful"],
                        text_requests_qualified=metrics_dict["textRequestsQualified"],
                        text_latency_p50_ms=metrics_dict["textLatencyP50Ms"],
                        text_latency_p95_ms=metrics_dict["textLatencyP95Ms"],
                        text_latency_p99_ms=metrics_dict["textLatencyP99Ms"],
                        video_jobs_submitted=metrics_dict["videoJobsSubmitted"],
                        video_jobs_completed=metrics_dict["videoJobsCompleted"],
                        video_jobs_failed=metrics_dict["videoJobsFailed"],
                        video_jobs_deferred=metrics_dict["videoJobsDeferred"],
                        video_avg_duration_seconds=metrics_dict["videoAvgDurationSeconds"],
                        training_steps_committed=metrics_dict["trainingStepsCommitted"],
                        training_samples_processed=metrics_dict["trainingSamplesProcessed"],
                        training_recompute_steps=metrics_dict["trainingRecomputeSteps"],
                        card_hours_used=metrics_dict["cardHoursUsed"],
                        energy_kwh_used=metrics_dict["energyKwhUsed"],
                    )
                )

            return metrics_list

    def save_baseline(self, baseline_id: str, pool_id: str, baseline_type: BaselineType,
                      description: str, config: Dict[str, Any]) -> bool:
        """Save baseline configuration."""
        now = utc_now().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO baselines
                (baseline_id, pool_id, baseline_type, description, config_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (baseline_id, pool_id, baseline_type.value, description, json.dumps(config), now),
            )
            conn.commit()
            return True

    def get_baseline(self, baseline_id: str) -> Optional[Dict[str, Any]]:
        """Get baseline configuration."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT * FROM baselines WHERE baseline_id = ?", (baseline_id,)
            )

            row = cursor.fetchone()
            if row:
                return {
                    "baselineId": row["baseline_id"],
                    "poolId": row["pool_id"],
                    "baselineType": row["baseline_type"],
                    "description": row["description"],
                    "config": json.loads(row["config_json"]),
                    "createdAt": row["created_at"],
                }
            return None

    def calculate_value_report(
        self,
        pool_id: str,
        night: str,
        baseline_id: Optional[str] = None,
    ) -> ValueReport:
        """Calculate value report for a pool and night."""
        # Get pricing config
        pricing_config = self.get_active_pricing_config()
        if not pricing_config:
            # No pricing config - can only report card hours
            currency = "UNKNOWN"
            card_hour_rate = 0.0
        else:
            currency = pricing_config.currency
            card_hour_rate = pricing_config.card_hour_rate

        # Get workload metrics for the night
        # Assume night is from 18:00 previous day to 18:00 current day
        night_start = f"{night}T18:00:00Z"
        night_end_dt = datetime.fromisoformat(night.replace("Z", "+00:00")) + timedelta(days=1)
        night_end = night_end_dt.isoformat().replace("+00:00", "Z")

        metrics_list = self.get_workload_metrics(pool_id, night_start, night_end)

        # Aggregate metrics
        total_card_hours = sum(m.card_hours_used for m in metrics_list)
        total_energy_kwh = sum(m.energy_kwh_used for m in metrics_list)

        qualified_requests = sum(m.text_requests_qualified for m in metrics_list)
        completed_videos = sum(m.video_jobs_completed for m in metrics_list)
        training_steps = sum(m.training_steps_committed for m in metrics_list)

        # Calculate costs
        total_cost = total_card_hours * card_hour_rate

        # Cost breakdown by category
        cost_breakdown = {}
        for category in WorkloadCategory:
            category_metrics = [m for m in metrics_list if m.workload_category == category]
            category_card_hours = sum(m.card_hours_used for m in category_metrics)
            category_cost = category_card_hours * card_hour_rate
            if category_cost > 0:
                cost_breakdown[category.value] = category_cost

        # Calculate unit costs
        cost_per_qualified_request = (total_cost / qualified_requests) if qualified_requests > 0 else None
        cost_per_video = (total_cost / completed_videos) if completed_videos > 0 else None
        cost_per_training_step = (total_cost / training_steps) if training_steps > 0 else None

        # Check coverage
        expected_metrics = 24 * 60 * 60 / 300  # Assuming 5-minute intervals
        actual_metrics = len(metrics_list)
        coverage_percentage = min((actual_metrics / expected_metrics * 100), 100) if expected_metrics > 0 else 0

        missing_data_reasons = []
        if coverage_percentage < 99:
            missing_data_reasons.append(f"Only {coverage_percentage:.1f}% data coverage")

        # Baseline comparison
        baseline_comparison = None
        is_comparable = False
        non_comparable_reasons = []
        baseline = None  # Explicit initialization

        if baseline_id:
            baseline = self.get_baseline(baseline_id)
            if baseline:
                # Simplified comparison - in practice would compare same workload
                baseline_comparison = {
                    "baselineId": baseline_id,
                    "baselineType": baseline["baselineType"],
                    "description": baseline["description"],
                }

                # For now, mark as not comparable without actual baseline data
                is_comparable = False
                non_comparable_reasons.append("Baseline data not available for comparison")
            else:
                non_comparable_reasons.append(f"Baseline {baseline_id} not found")
        else:
            non_comparable_reasons.append("No baseline specified for comparison")

        # Create report
        report_id = f"report-{uuid.uuid4().hex[:12]}"
        created_at = utc_now().isoformat() + "Z"

        # Compute raw data hash
        raw_data = {
            "pool_id": pool_id,
            "night": night,
            "metrics_count": len(metrics_list),
            "total_card_hours": total_card_hours,
            "total_energy_kwh": total_energy_kwh,
        }
        raw_data_hash = hashlib.sha256(json.dumps(raw_data, sort_keys=True).encode()).hexdigest()

        report = ValueReport(
            report_id=report_id,
            card_hours=total_card_hours if metrics_list else None,
            request_count=sum(m.text_requests_total for m in metrics_list) if metrics_list else None,
            pool_id=pool_id,
            night=night,
            baseline_id=baseline_id,
            baseline_type=BaselineType(baseline["baselineType"]) if baseline and "baselineType" in baseline else None,
            coverage_percentage=coverage_percentage,
            missing_data_reasons=missing_data_reasons,
            total_cost=total_cost,
            currency=currency,
            cost_breakdown=cost_breakdown,
            qualified_requests=qualified_requests,
            completed_videos=completed_videos,
            training_steps=training_steps,
            cost_per_qualified_request=cost_per_qualified_request,
            cost_per_video=cost_per_video,
            cost_per_training_step=cost_per_training_step,
            baseline_comparison=baseline_comparison,
            is_comparable=is_comparable,
            non_comparable_reasons=non_comparable_reasons,
            evidence_refs=[],  # Would reference actual evidence files
            raw_data_hash=raw_data_hash,
            created_at=created_at,
        )

        # Save report
        self._save_value_report(report)

        return report

    def _save_value_report(self, report: ValueReport):
        """Save value report to database."""
        report_hash = report.compute_hash()

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO value_reports
                    (report_id, pool_id, night, baseline_id, baseline_type,
                     report_json, report_hash, revision, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
                    """,
                    (
                        report.report_id,
                        report.pool_id,
                        report.night,
                        report.baseline_id,
                        report.baseline_type.value if report.baseline_type else None,
                        json.dumps(report.to_dict()),
                        report_hash,
                        report.created_at,
                    ),
                )
                conn.commit()
            except sqlite3.IntegrityError:
                # Report already exists - would create new revision in practice
                pass

    def get_value_report(self, report_id: str) -> Optional[ValueReport]:
        """Get value report by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT report_json FROM value_reports WHERE report_id = ?",
                (report_id,),
            )

            row = cursor.fetchone()
            if row:
                report_dict = json.loads(row["report_json"])
                return ValueReport(
                    report_id=report_dict["reportId"],
                    card_hours=report_dict.get("cardHours"),
                    request_count=report_dict.get("requestCount"),
                    pool_id=report_dict["poolId"],
                    night=report_dict["night"],
                    baseline_id=report_dict["baselineId"],
                    baseline_type=BaselineType(report_dict["baselineType"]) if report_dict["baselineType"] else None,
                    coverage_percentage=report_dict["coveragePercentage"],
                    missing_data_reasons=report_dict["missingDataReasons"],
                    total_cost=report_dict["totalCost"],
                    currency=report_dict["currency"],
                    cost_breakdown=report_dict["costBreakdown"],
                    qualified_requests=report_dict["qualifiedRequests"],
                    completed_videos=report_dict["completedVideos"],
                    training_steps=report_dict["trainingSteps"],
                    cost_per_qualified_request=report_dict["costPerQualifiedRequest"],
                    cost_per_video=report_dict["costPerVideo"],
                    cost_per_training_step=report_dict["costPerTrainingStep"],
                    baseline_comparison=report_dict["baselineComparison"],
                    is_comparable=report_dict["isComparable"],
                    non_comparable_reasons=report_dict["nonComparableReasons"],
                    evidence_refs=report_dict["evidenceRefs"],
                    raw_data_hash=report_dict["rawDataHash"],
                    created_at=report_dict["createdAt"],
                )
            return None

    def get_value_reports(
        self, pool_id: Optional[str] = None, night: Optional[str] = None
    ) -> List[ValueReport]:
        """Get value reports, optionally filtered by pool and night."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT report_json FROM value_reports WHERE 1=1"
            params = []

            if pool_id:
                query += " AND pool_id = ?"
                params.append(pool_id)

            if night:
                query += " AND night = ?"
                params.append(night)

            query += " ORDER BY created_at DESC"

            cursor = conn.execute(query, params)
            reports = []

            for row in cursor.fetchall():
                report_dict = json.loads(row["report_json"])
                reports.append(
                    ValueReport(
                        report_id=report_dict["reportId"],
                        card_hours=report_dict.get("cardHours"),
                        request_count=report_dict.get("requestCount"),
                        pool_id=report_dict["poolId"],
                        night=report_dict["night"],
                        baseline_id=report_dict["baselineId"],
                        baseline_type=BaselineType(report_dict["baselineType"]) if report_dict["baselineType"] else None,
                        coverage_percentage=report_dict["coveragePercentage"],
                        missing_data_reasons=report_dict["missingDataReasons"],
                        total_cost=report_dict["totalCost"],
                        currency=report_dict["currency"],
                        cost_breakdown=report_dict["costBreakdown"],
                        qualified_requests=report_dict["qualifiedRequests"],
                        completed_videos=report_dict["completedVideos"],
                        training_steps=report_dict["trainingSteps"],
                        cost_per_qualified_request=report_dict["costPerQualifiedRequest"],
                        cost_per_video=report_dict["costPerVideo"],
                        cost_per_training_step=report_dict["costPerTrainingStep"],
                        baseline_comparison=report_dict["baselineComparison"],
                        is_comparable=report_dict["isComparable"],
                        non_comparable_reasons=report_dict["nonComparableReasons"],
                        evidence_refs=report_dict["evidenceRefs"],
                        raw_data_hash=report_dict["rawDataHash"],
                        created_at=report_dict["createdAt"],
                    )
                )

            return reports


# Global singleton
_calculator: Optional[CostCalculator] = None


def get_cost_calculator(db_path: Optional[str] = None) -> CostCalculator:
    """Get or create the global CostCalculator instance.

    A cached instance is only reused when it points at the requested database;
    otherwise reports would silently read another deployment's pricing.
    """
    global _calculator
    if _calculator is not None and db_path is not None:
        if str(getattr(_calculator, "db_path", "")) != str(db_path):
            _calculator = CostCalculator(db_path)
    if _calculator is None:
        _calculator = CostCalculator(db_path)
    return _calculator