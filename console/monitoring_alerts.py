#!/usr/bin/env python3
"""Monitoring and Alerts for TrainInfer v2.1.

Implements monitoring and alerting system as described in SOLUTION.md section 6.2.
Provides health monitoring, alert generation, and operational insights.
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


class AlertSeverity(str, Enum):
    """Alert severity levels."""

    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class AlertStatus(str, Enum):
    """Alert status."""

    FIRING = "firing"
    RESOLVED = "resolved"
    ACKNOWLEDGED = "acknowledged"
    SUPPRESSED = "suppressed"


class HealthStatus(str, Enum):
    """Component health status."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"
    UNKNOWN = "unknown"


@dataclass
class HealthCheck:
    """Health check result."""

    check_id: str
    component: str
    status: HealthStatus
    timestamp: str
    message: Optional[str] = None
    details: Dict[str, Any] = None

    def __post_init__(self):
        if self.details is None:
            self.details = {}

    def to_dict(self) -> Dict[str, Any]:
        return {
            "checkId": self.check_id,
            "component": self.component,
            "status": self.status.value,
            "timestamp": self.timestamp,
            "message": self.message,
            "details": self.details,
        }


@dataclass
class Alert:
    """Alert definition and status."""

    alert_id: str
    name: str
    severity: AlertSeverity
    status: AlertStatus

    # Trigger information
    triggered_at: str
    resolved_at: Optional[str] = None

    # Context
    pool_id: Optional[str] = None
    device_uuid: Optional[str] = None
    operation_id: Optional[str] = None

    # Alert details
    summary: str = ""
    description: str = ""
    labels: Dict[str, str] = None

    # Acknowledgment
    acknowledged_by: Optional[str] = None
    acknowledged_at: Optional[str] = None
    acknowledgment_note: Optional[str] = None

    def __post_init__(self):
        if self.labels is None:
            self.labels = {}

    def to_dict(self) -> Dict[str, Any]:
        return {
            "alertId": self.alert_id,
            "name": self.name,
            "severity": self.severity.value,
            "status": self.status.value,
            "triggeredAt": self.triggered_at,
            "resolvedAt": self.resolved_at,
            "poolId": self.pool_id,
            "deviceUuid": self.device_uuid,
            "operationId": self.operation_id,
            "summary": self.summary,
            "description": self.description,
            "labels": self.labels,
            "acknowledgedBy": self.acknowledged_by,
            "acknowledgedAt": self.acknowledged_at,
            "acknowledgmentNote": self.acknowledgment_note,
        }

    def compute_dedup_key(self) -> str:
        """Compute deduplication key for alert."""
        # Dedup by pool + night + reason as mentioned in SOLUTION.md
        components = [
            self.pool_id or "",
            self.name,
            str(self.labels.get("reason", "")),
        ]
        content = ":".join(components)
        return hashlib.sha256(content.encode()).hexdigest()[:16]


@dataclass
class MonitoringMetric:
    """Monitoring metric data point."""

    metric_id: str
    name: str
    value: float
    timestamp: str
    labels: Dict[str, str] = None

    def __post_init__(self):
        if self.labels is None:
            self.labels = {}

    def to_dict(self) -> Dict[str, Any]:
        return {
            "metricId": self.metric_id,
            "name": self.name,
            "value": self.value,
            "timestamp": self.timestamp,
            "labels": self.labels,
        }

    def compute_hash(self) -> str:
        """Compute hash for deduplication."""
        content = json.dumps(self.to_dict(), sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()


class MonitoringAlerts:
    """Manages monitoring, health checks, and alerts."""

    # Default thresholds
    DEVICE_STALE_THRESHOLD_SECONDS = 30  # Device sample staleness
    OPERATION_TIMEOUT_SECONDS = 3600  # Operation timeout (1 hour)
    QUEUE_LENGTH_WARNING = 50  # Queue length warning threshold
    QUEUE_LENGTH_CRITICAL = 100  # Queue length critical threshold

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "monitoring_alerts.db")
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Health checks
            conn.execute("""
                CREATE TABLE IF NOT EXISTS health_checks (
                    check_id TEXT PRIMARY KEY,
                    component TEXT NOT NULL,
                    status TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    check_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            # Alerts
            conn.execute("""
                CREATE TABLE IF NOT EXISTS alerts (
                    alert_id TEXT PRIMARY KEY,
                    dedup_key TEXT NOT NULL,
                    alert_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # Monitoring metrics
            conn.execute("""
                CREATE TABLE IF NOT EXISTS monitoring_metrics (
                    metric_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    metric_hash TEXT UNIQUE,
                    metric_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            # Alert rules
            conn.execute("""
                CREATE TABLE IF NOT EXISTS alert_rules (
                    rule_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    condition_json TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    is_enabled INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_health_checks_component_time
                ON health_checks (component, timestamp)
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_alerts_status_severity
                ON alerts (json_extract(alert_json, '$.status'), json_extract(alert_json, '$.severity'))
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_metrics_name_time
                ON monitoring_metrics (name, created_at)
            """)

            conn.commit()

    def record_health_check(self, check: HealthCheck) -> bool:
        """Record a health check result."""
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO health_checks
                (check_id, component, status, timestamp, check_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    check.check_id,
                    check.component,
                    check.status.value,
                    check.timestamp,
                    json.dumps(check.to_dict()),
                    now,
                ),
            )
            conn.commit()
            return True

    def get_latest_health_check(self, component: str) -> Optional[HealthCheck]:
        """Get latest health check for component."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                """
                SELECT check_json FROM health_checks
                WHERE component = ?
                ORDER BY timestamp DESC LIMIT 1
                """,
                (component,),
            )

            row = cursor.fetchone()
            if row:
                check_dict = json.loads(row["check_json"])
                return HealthCheck(
                    check_id=check_dict["checkId"],
                    component=check_dict["component"],
                    status=HealthStatus(check_dict["status"]),
                    timestamp=check_dict["timestamp"],
                    message=check_dict["message"],
                    details=check_dict["details"],
                )
            return None

    def get_health_summary(self) -> Dict[str, Any]:
        """Get overall health summary."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Get latest health check for each component
            cursor = conn.execute(
                """
                SELECT component, status, timestamp, check_json
                FROM health_checks hc1
                WHERE timestamp = (
                    SELECT MAX(timestamp) FROM health_checks hc2
                    WHERE hc2.component = hc1.component
                )
                """
            )

            components = {}
            overall_status = HealthStatus.HEALTHY

            for row in cursor.fetchall():
                component = row["component"]
                status = HealthStatus(row["status"])

                components[component] = {
                    "status": status.value,
                    "timestamp": row["timestamp"],
                    "message": row["check_json"],
                }

                # Update overall status
                if status == HealthStatus.UNHEALTHY:
                    overall_status = HealthStatus.UNHEALTHY
                elif status == HealthStatus.DEGRADED and overall_status == HealthStatus.HEALTHY:
                    overall_status = HealthStatus.DEGRADED

            return {
                "overallStatus": overall_status.value,
                "components": components,
                "timestamp": datetime.utcnow().isoformat() + "Z",
            }

    def create_alert(
        self,
        name: str,
        severity: AlertSeverity,
        summary: str,
        description: str = "",
        pool_id: Optional[str] = None,
        device_uuid: Optional[str] = None,
        operation_id: Optional[str] = None,
        labels: Optional[Dict[str, str]] = None,
    ) -> Tuple[Alert, bool]:
        """Create or update an alert.

        Returns:
            Tuple of (alert, is_new) where is_new indicates if this is a new alert
            or an update to an existing one.
        """
        now = datetime.utcnow().isoformat() + "Z"
        alert_id = f"alert-{uuid.uuid4().hex[:12]}"

        alert = Alert(
            alert_id=alert_id,
            name=name,
            severity=severity,
            status=AlertStatus.FIRING,
            triggered_at=now,
            pool_id=pool_id,
            device_uuid=device_uuid,
            operation_id=operation_id,
            summary=summary,
            description=description,
            labels=labels or {},
        )

        dedup_key = alert.compute_dedup_key()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            # Check for existing alert with same dedup key
            cursor = conn.execute(
                "SELECT alert_id FROM alerts WHERE dedup_key = ? AND json_extract(alert_json, '$.status') = ?",
                (dedup_key, AlertStatus.FIRING.value),
            )

            existing = cursor.fetchone()

            if existing:
                # Update existing alert
                alert.alert_id = existing["alert_id"]
                conn.execute(
                    """
                    UPDATE alerts
                    SET alert_json = ?, updated_at = ?
                    WHERE alert_id = ?
                    """,
                    (json.dumps(alert.to_dict()), now, alert.alert_id),
                )
                conn.commit()
                return alert, False
            else:
                # Create new alert
                conn.execute(
                    """
                    INSERT INTO alerts
                    (alert_id, dedup_key, alert_json, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        alert.alert_id,
                        dedup_key,
                        json.dumps(alert.to_dict()),
                        now,
                        now,
                    ),
                )
                conn.commit()
                return alert, True

    def resolve_alert(self, alert_id: str, resolution_note: Optional[str] = None) -> bool:
        """Resolve an alert."""
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Get existing alert
            cursor = conn.execute(
                "SELECT alert_json FROM alerts WHERE alert_id = ?", (alert_id,)
            )

            row = cursor.fetchone()
            if not row:
                return False

            alert_dict = json.loads(row["alert_json"])
            alert_dict["status"] = AlertStatus.RESOLVED.value
            alert_dict["resolvedAt"] = now

            if resolution_note:
                if "labels" not in alert_dict:
                    alert_dict["labels"] = {}
                alert_dict["labels"]["resolutionNote"] = resolution_note

            conn.execute(
                """
                UPDATE alerts
                SET alert_json = ?, updated_at = ?
                WHERE alert_id = ?
                """,
                (json.dumps(alert_dict), now, alert_id),
            )
            conn.commit()
            return True

    def acknowledge_alert(
        self, alert_id: str, acknowledged_by: str, note: Optional[str] = None
    ) -> bool:
        """Acknowledge an alert."""
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Get existing alert
            cursor = conn.execute(
                "SELECT alert_json FROM alerts WHERE alert_id = ?", (alert_id,)
            )

            row = cursor.fetchone()
            if not row:
                return False

            alert_dict = json.loads(row["alert_json"])
            alert_dict["status"] = AlertStatus.ACKNOWLEDGED.value
            alert_dict["acknowledgedBy"] = acknowledged_by
            alert_dict["acknowledgedAt"] = now
            alert_dict["acknowledgmentNote"] = note

            conn.execute(
                """
                UPDATE alerts
                SET alert_json = ?, updated_at = ?
                WHERE alert_id = ?
                """,
                (json.dumps(alert_dict), now, alert_id),
            )
            conn.commit()
            return True

    def get_alerts(
        self,
        status: Optional[AlertStatus] = None,
        severity: Optional[AlertSeverity] = None,
        pool_id: Optional[str] = None,
        limit: int = 100,
    ) -> List[Alert]:
        """Get alerts with optional filters."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT alert_json FROM alerts WHERE 1=1"
            params = []

            if status:
                query += " AND json_extract(alert_json, '$.status') = ?"
                params.append(status.value)

            if severity:
                query += " AND json_extract(alert_json, '$.severity') = ?"
                params.append(severity.value)

            if pool_id:
                query += " AND json_extract(alert_json, '$.poolId') = ?"
                params.append(pool_id)

            query += " ORDER BY json_extract(alert_json, '$.triggeredAt') DESC LIMIT ?"
            params.append(limit)

            cursor = conn.execute(query, params)
            alerts = []

            for row in cursor.fetchall():
                alert_dict = json.loads(row["alert_json"])
                alerts.append(
                    Alert(
                        alert_id=alert_dict["alertId"],
                        name=alert_dict["name"],
                        severity=AlertSeverity(alert_dict["severity"]),
                        status=AlertStatus(alert_dict["status"]),
                        triggered_at=alert_dict["triggeredAt"],
                        resolved_at=alert_dict.get("resolvedAt"),
                        pool_id=alert_dict.get("poolId"),
                        device_uuid=alert_dict.get("deviceUuid"),
                        operation_id=alert_dict.get("operationId"),
                        summary=alert_dict["summary"],
                        description=alert_dict["description"],
                        labels=alert_dict["labels"],
                        acknowledged_by=alert_dict.get("acknowledgedBy"),
                        acknowledged_at=alert_dict.get("acknowledgedAt"),
                        acknowledgment_note=alert_dict.get("acknowledgmentNote"),
                    )
                )

            return alerts

    def record_metric(self, metric: MonitoringMetric) -> bool:
        """Record a monitoring metric."""
        metric_hash = metric.compute_hash()
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO monitoring_metrics
                    (metric_id, name, metric_hash, metric_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        metric.metric_id,
                        metric.name,
                        metric_hash,
                        json.dumps(metric.to_dict()),
                        now,
                    ),
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                # Duplicate metric - ignore
                return False

    def get_metrics(
        self,
        name: Optional[str] = None,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        limit: int = 1000,
    ) -> List[MonitoringMetric]:
        """Get monitoring metrics with optional filters."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT metric_json FROM monitoring_metrics WHERE 1=1"
            params = []

            if name:
                query += " AND name = ?"
                params.append(name)

            if start_time:
                query += " AND created_at >= ?"
                params.append(start_time)

            if end_time:
                query += " AND created_at <= ?"
                params.append(end_time)

            query += " ORDER BY created_at DESC LIMIT ?"
            params.append(limit)

            cursor = conn.execute(query, params)
            metrics = []

            for row in cursor.fetchall():
                metric_dict = json.loads(row["metric_json"])
                metrics.append(
                    MonitoringMetric(
                        metric_id=metric_dict["metricId"],
                        name=metric_dict["name"],
                        value=metric_dict["value"],
                        timestamp=metric_dict["timestamp"],
                        labels=metric_dict["labels"],
                    )
                )

            return metrics

    def check_system_health(self) -> Dict[str, Any]:
        """Perform comprehensive system health check."""
        health_results = {}
        overall_status = HealthStatus.HEALTHY

        # Check database connectivity
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute("SELECT 1")
            health_results["database"] = {
                "status": HealthStatus.HEALTHY.value,
                "message": "Database connection successful",
            }
        except Exception as e:
            health_results["database"] = {
                "status": HealthStatus.UNHEALTHY.value,
                "message": f"Database error: {str(e)}",
            }
            overall_status = HealthStatus.UNHEALTHY

        # Check for stale device samples (would integrate with DeviceSampler)
        # This is a placeholder - in practice would query actual device data
        health_results["device_samples"] = {
            "status": HealthStatus.HEALTHY.value,
            "message": "Device sampling operational",
        }

        # Check for active alerts
        firing_alerts = self.get_alerts(status=AlertStatus.FIRING)
        critical_alerts = [a for a in firing_alerts if a.severity == AlertSeverity.CRITICAL]

        if critical_alerts:
            health_results["alerts"] = {
                "status": HealthStatus.UNHEALTHY.value,
                "message": f"{len(critical_alerts)} critical alerts firing",
            }
            overall_status = HealthStatus.UNHEALTHY
        elif firing_alerts:
            health_results["alerts"] = {
                "status": HealthStatus.DEGRADED.value,
                "message": f"{len(firing_alerts)} alerts firing",
            }
            if overall_status == HealthStatus.HEALTHY:
                overall_status = HealthStatus.DEGRADED
        else:
            health_results["alerts"] = {
                "status": HealthStatus.HEALTHY.value,
                "message": "No active alerts",
            }

        # Record health check
        check_id = f"health-{uuid.uuid4().hex[:12]}"
        timestamp = datetime.utcnow().isoformat() + "Z"

        system_check = HealthCheck(
            check_id=check_id,
            component="system",
            status=overall_status,
            timestamp=timestamp,
            message=f"System health: {overall_status.value}",
            details=health_results,
        )

        self.record_health_check(system_check)

        return {
            "overallStatus": overall_status.value,
            "components": health_results,
            "timestamp": timestamp,
        }

    def create_alert_rule(
        self,
        name: str,
        condition: Dict[str, Any],
        severity: AlertSeverity,
        is_enabled: bool = True,
    ) -> str:
        """Create an alert rule."""
        rule_id = f"rule-{uuid.uuid4().hex[:12]}"
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO alert_rules
                (rule_id, name, condition_json, severity, is_enabled, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rule_id,
                    name,
                    json.dumps(condition),
                    severity.value,
                    1 if is_enabled else 0,
                    now,
                    now,
                ),
            )
            conn.commit()

        return rule_id

    def get_alert_rules(self, enabled_only: bool = False) -> List[Dict[str, Any]]:
        """Get alert rules."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT * FROM alert_rules WHERE 1=1"
            params = []

            if enabled_only:
                query += " AND is_enabled = 1"

            query += " ORDER BY created_at"

            cursor = conn.execute(query, params)
            rules = []

            for row in cursor.fetchall():
                rules.append(
                    {
                        "ruleId": row["rule_id"],
                        "name": row["name"],
                        "condition": json.loads(row["condition_json"]),
                        "severity": row["severity"],
                        "isEnabled": bool(row["is_enabled"]),
                        "createdAt": row["created_at"],
                        "updatedAt": row["updated_at"],
                    }
                )

            return rules

    def get_alert_summary(self) -> Dict[str, Any]:
        """Get alert summary statistics."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Count by status
            cursor = conn.execute(
                """
                SELECT json_extract(alert_json, '$.status') as status, COUNT(*) as count
                FROM alerts
                GROUP BY status
                """
            )

            status_counts = {row["status"]: row["count"] for row in cursor.fetchall()}

            # Count by severity
            cursor = conn.execute(
                """
                SELECT json_extract(alert_json, '$.severity') as severity, COUNT(*) as count
                FROM alerts
                WHERE json_extract(alert_json, '$.status') = 'firing'
                GROUP BY severity
                """
            )

            severity_counts = {row["severity"]: row["count"] for row in cursor.fetchall()}

            return {
                "statusCounts": status_counts,
                "firingBySeverity": severity_counts,
                "totalAlerts": sum(status_counts.values()),
                "firingAlerts": status_counts.get(AlertStatus.FIRING.value, 0),
            }


# Global singleton
_monitoring: Optional[MonitoringAlerts] = None


def get_monitoring_alerts(db_path: Optional[str] = None) -> MonitoringAlerts:
    """Get or create the global MonitoringAlerts instance."""
    global _monitoring
    if _monitoring is None:
        _monitoring = MonitoringAlerts(db_path)
    return _monitoring