#!/usr/bin/env python3
"""Device Sampler for TrainInfer v2.1.

Implements device sampling and card-hour calculation as described in SOLUTION.md section 6.
Collects device telemetry and calculates utilization metrics for cost analysis.
"""

from _timeutil import utc_now  # noqa: E402
import hashlib
import json
import os
import sqlite3
import statistics
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple


class WorkloadType(str, Enum):
    """Types of workloads that can run on devices."""

    TEXT = "text"
    VIDEO = "video"
    TRAIN = "train"
    TRANSITION = "transition"
    IDLE = "idle"
    UNKNOWN = "unknown"


@dataclass
class DeviceSample:
    """Device telemetry sample."""

    sample_id: str
    device_uuid: str
    node_uid: str
    sample_at: str
    collector_id: str
    busy_pct: float  # GPU utilization percentage
    memory_bytes: int  # Memory used in bytes
    power_w: float  # Power consumption in watts
    temperature_c: float  # Temperature in Celsius
    owner: Optional[str]  # Current owner (workload type)
    quality: str  # Data quality: good, stale, missing
    metadata: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "sampleId": self.sample_id,
            "deviceUuid": self.device_uuid,
            "nodeUid": self.node_uid,
            "sampleAt": self.sample_at,
            "collectorId": self.collector_id,
            "busyPct": self.busy_pct,
            "memoryBytes": self.memory_bytes,
            "powerW": self.power_w,
            "temperatureC": self.temperature_c,
            "owner": self.owner,
            "quality": self.quality,
            "metadata": self.metadata,
        }

    def compute_hash(self) -> str:
        """Compute hash for deduplication."""
        content = json.dumps(self.to_dict(), sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()


@dataclass
class TimeInterval:
    """Time interval with workload assignment."""

    start_time: str
    end_time: str
    workload_type: WorkloadType
    device_uuid: str
    duration_seconds: float

    def to_dict(self) -> Dict[str, Any]:
        return {
            "startTime": self.start_time,
            "endTime": self.end_time,
            "workloadType": self.workload_type.value,
            "deviceUuid": self.device_uuid,
            "durationSeconds": self.duration_seconds,
        }


@dataclass
class CardHourSummary:
    """Card-hour summary for a device."""

    device_uuid: str
    total_card_hours: float
    text_card_hours: float
    video_card_hours: float
    train_card_hours: float
    transition_card_hours: float
    idle_card_hours: float
    unknown_card_hours: float
    busy_percentage: float  # Percentage of time not idle
    average_power_w: float
    total_energy_kwh: float
    sample_count: int
    coverage_percentage: float  # Percentage of time with valid samples

    def to_dict(self) -> Dict[str, Any]:
        return {
            "deviceUuid": self.device_uuid,
            "totalCardHours": self.total_card_hours,
            "textCardHours": self.text_card_hours,
            "videoCardHours": self.video_card_hours,
            "trainCardHours": self.train_card_hours,
            "transitionCardHours": self.transition_card_hours,
            "idleCardHours": self.idle_card_hours,
            "unknownCardHours": self.unknown_card_hours,
            "busyPercentage": self.busy_percentage,
            "averagePowerW": self.average_power_w,
            "totalEnergyKwh": self.total_energy_kwh,
            "sampleCount": self.sample_count,
            "coveragePercentage": self.coverage_percentage,
        }


class DeviceSampler:
    """Collects device samples and calculates utilization metrics."""

    # Sampling configuration
    DEFAULT_SAMPLE_INTERVAL_SECONDS = 5  # 5 seconds as recommended in SOLUTION.md
    STALE_THRESHOLD_CYCLES = 3  # Consider stale after 3 missed cycles

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "device_sampler.db")
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Device samples table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS device_samples (
                    sample_id TEXT PRIMARY KEY,
                    device_uuid TEXT NOT NULL,
                    node_uid TEXT NOT NULL,
                    sample_at TEXT NOT NULL,
                    collector_id TEXT NOT NULL,
                    busy_pct REAL NOT NULL,
                    memory_bytes INTEGER NOT NULL,
                    power_w REAL NOT NULL,
                    temperature_c REAL NOT NULL,
                    owner TEXT,
                    quality TEXT NOT NULL,
                    metadata_json TEXT,
                    sample_hash TEXT UNIQUE,
                    created_at TEXT NOT NULL
                )
            """)

            # Device intervals table (for workload time segmentation)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS device_intervals (
                    interval_id TEXT PRIMARY KEY,
                    device_uuid TEXT NOT NULL,
                    start_time TEXT NOT NULL,
                    end_time TEXT NOT NULL,
                    workload_type TEXT NOT NULL,
                    duration_seconds REAL NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            # Device registry
            conn.execute("""
                CREATE TABLE IF NOT EXISTS device_registry (
                    device_uuid TEXT PRIMARY KEY,
                    node_uid TEXT NOT NULL,
                    device_model TEXT,
                    memory_total_bytes INTEGER,
                    last_seen TEXT,
                    registered_at TEXT NOT NULL,
                    is_active INTEGER DEFAULT 1
                )
            """)

            # Indexes for efficient querying
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_samples_device_time
                ON device_samples (device_uuid, sample_at)
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_intervals_device_time
                ON device_intervals (device_uuid, start_time, end_time)
            """)

            conn.commit()

    def register_device(
        self,
        device_uuid: str,
        node_uid: str,
        device_model: Optional[str] = None,
        memory_total_bytes: Optional[int] = None,
    ) -> bool:
        """Register a device for sampling."""
        now = utc_now().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO device_registry
                (device_uuid, node_uid, device_model, memory_total_bytes,
                 last_seen, registered_at, is_active)
                VALUES (?, ?, ?, ?, ?, ?, 1)
                """,
                (device_uuid, node_uid, device_model, memory_total_bytes, now, now),
            )
            conn.commit()
            return True

    def record_sample(self, sample: DeviceSample) -> bool:
        """Record a device sample."""
        sample_hash = sample.compute_hash()
        now = utc_now().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO device_samples
                    (sample_id, device_uuid, node_uid, sample_at, collector_id,
                     busy_pct, memory_bytes, power_w, temperature_c, owner,
                     quality, metadata_json, sample_hash, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        sample.sample_id,
                        sample.device_uuid,
                        sample.node_uid,
                        sample.sample_at,
                        sample.collector_id,
                        sample.busy_pct,
                        sample.memory_bytes,
                        sample.power_w,
                        sample.temperature_c,
                        sample.owner,
                        sample.quality,
                        json.dumps(sample.metadata),
                        sample_hash,
                        now,
                    ),
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                # Duplicate sample hash - ignore
                return False

    def get_samples(
        self,
        device_uuid: str,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        limit: int = 1000,
    ) -> List[DeviceSample]:
        """Get device samples within time range."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = """
                SELECT * FROM device_samples
                WHERE device_uuid = ?
            """
            params = [device_uuid]

            if start_time:
                query += " AND sample_at >= ?"
                params.append(start_time)

            if end_time:
                query += " AND sample_at <= ?"
                params.append(end_time)

            query += " ORDER BY sample_at ASC LIMIT ?"
            params.append(limit)

            cursor = conn.execute(query, params)
            samples = []

            for row in cursor.fetchall():
                samples.append(
                    DeviceSample(
                        sample_id=row["sample_id"],
                        device_uuid=row["device_uuid"],
                        node_uid=row["node_uid"],
                        sample_at=row["sample_at"],
                        collector_id=row["collector_id"],
                        busy_pct=row["busy_pct"],
                        memory_bytes=row["memory_bytes"],
                        power_w=row["power_w"],
                        temperature_c=row["temperature_c"],
                        owner=row["owner"],
                        quality=row["quality"],
                        metadata=json.loads(row["metadata_json"]) if row["metadata_json"] else {},
                    )
                )

            return samples

    def get_latest_samples(self, limit: int = 100) -> List[DeviceSample]:
        """Get latest samples across all devices (for API GET endpoint).

        Issue #8 fix: GET /api/v2/devices/samples must return samples written by POST.
        """
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                """SELECT * FROM device_samples
                   ORDER BY sample_at DESC LIMIT ?""",
                (limit,),
            )
            samples = []

            for row in cursor.fetchall():
                samples.append(
                    DeviceSample(
                        sample_id=row["sample_id"],
                        device_uuid=row["device_uuid"],
                        node_uid=row["node_uid"],
                        sample_at=row["sample_at"],
                        collector_id=row["collector_id"],
                        busy_pct=row["busy_pct"],
                        memory_bytes=row["memory_bytes"],
                        power_w=row["power_w"],
                        temperature_c=row["temperature_c"],
                        owner=row["owner"],
                        quality=row["quality"],
                        metadata=json.loads(row["metadata_json"]) if row["metadata_json"] else {},
                    )
                )

            return samples

    def segment_time_intervals(
        self, device_uuid: str, start_time: str, end_time: str
    ) -> List[TimeInterval]:
        """Segment time into intervals based on workload ownership.

        Analyzes device samples to determine which workload owned the device
        during different time periods.
        """
        samples = self.get_samples(device_uuid, start_time, end_time)

        if not samples:
            return []

        # Sort samples by time
        samples.sort(key=lambda s: s.sample_at)

        intervals = []
        current_workload = WorkloadType.UNKNOWN
        interval_start = samples[0].sample_at
        total_duration = 0

        # Parse start time for duration calculation
        start_dt = datetime.fromisoformat(samples[0].sample_at.replace("Z", "+00:00"))

        for i, sample in enumerate(samples):
            sample_dt = datetime.fromisoformat(sample.sample_at.replace("Z", "+00:00"))
            sample_workload = WorkloadType(sample.owner) if sample.owner else WorkloadType.UNKNOWN

            # Check if workload changed
            if sample_workload != current_workload:
                # End current interval
                if current_workload != WorkloadType.UNKNOWN:
                    duration = (sample_dt - start_dt).total_seconds()
                    if duration > 0:
                        intervals.append(
                            TimeInterval(
                                start_time=interval_start,
                                end_time=sample.sample_at,
                                workload_type=current_workload,
                                device_uuid=device_uuid,
                                duration_seconds=duration,
                            )
                        )
                        total_duration += duration

                # Start new interval
                current_workload = sample_workload
                interval_start = sample.sample_at
                start_dt = sample_dt

        # Add final interval
        if current_workload != WorkloadType.UNKNOWN:
            end_dt = datetime.fromisoformat(end_time.replace("Z", "+00:00"))
            duration = (end_dt - start_dt).total_seconds()
            if duration > 0:
                intervals.append(
                    TimeInterval(
                        start_time=interval_start,
                        end_time=end_time,
                        workload_type=current_workload,
                        device_uuid=device_uuid,
                        duration_seconds=duration,
                    )
                )
                total_duration += duration

        # Save intervals to database
        self._save_intervals(device_uuid, intervals)

        return intervals

    def _save_intervals(self, device_uuid: str, intervals: List[TimeInterval]):
        """Save time intervals to database."""
        now = utc_now().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            for interval in intervals:
                interval_id = f"interval-{uuid.uuid4().hex[:12]}"
                conn.execute(
                    """
                    INSERT OR REPLACE INTO device_intervals
                    (interval_id, device_uuid, start_time, end_time,
                     workload_type, duration_seconds, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        interval_id,
                        device_uuid,
                        interval.start_time,
                        interval.end_time,
                        interval.workload_type.value,
                        interval.duration_seconds,
                        now,
                    ),
                )
            conn.commit()

    def calculate_card_hours(
        self, device_uuid: str, start_time: str, end_time: str
    ) -> CardHourSummary:
        """Calculate card-hour summary for a device over time period."""
        # Get samples and segments
        samples = self.get_samples(device_uuid, start_time, end_time)

        if not samples:
            return CardHourSummary(
                device_uuid=device_uuid,
                total_card_hours=0.0,
                text_card_hours=0.0,
                video_card_hours=0.0,
                train_card_hours=0.0,
                transition_card_hours=0.0,
                idle_card_hours=0.0,
                unknown_card_hours=0.0,
                busy_percentage=0.0,
                average_power_w=0.0,
                total_energy_kwh=0.0,
                sample_count=0,
                coverage_percentage=0.0,
            )

        # Segment time
        intervals = self.segment_time_intervals(device_uuid, start_time, end_time)

        # Calculate hours by workload type
        text_hours = sum(i.duration_seconds for i in intervals if i.workload_type == WorkloadType.TEXT) / 3600
        video_hours = sum(i.duration_seconds for i in intervals if i.workload_type == WorkloadType.VIDEO) / 3600
        train_hours = sum(i.duration_seconds for i in intervals if i.workload_type == WorkloadType.TRAIN) / 3600
        transition_hours = sum(i.duration_seconds for i in intervals if i.workload_type == WorkloadType.TRANSITION) / 3600
        idle_hours = sum(i.duration_seconds for i in intervals if i.workload_type == WorkloadType.IDLE) / 3600
        unknown_hours = sum(i.duration_seconds for i in intervals if i.workload_type == WorkloadType.UNKNOWN) / 3600

        total_hours = text_hours + video_hours + train_hours + transition_hours + idle_hours + unknown_hours

        # Calculate busy percentage (not idle)
        busy_hours = text_hours + video_hours + train_hours + transition_hours
        busy_percentage = (busy_hours / total_hours * 100) if total_hours > 0 else 0

        # Calculate average power and energy
        power_values = [s.power_w for s in samples if s.power_w > 0]
        avg_power = statistics.mean(power_values) if power_values else 0

        # Energy in kWh: avg_power (W) * total_seconds / 3600000
        total_seconds = (
            datetime.fromisoformat(end_time.replace("Z", "+00:00"))
            - datetime.fromisoformat(start_time.replace("Z", "+00:00"))
        ).total_seconds()
        energy_kwh = (avg_power * total_seconds) / 3600000

        # Calculate coverage percentage
        expected_samples = int(total_seconds / self.DEFAULT_SAMPLE_INTERVAL_SECONDS)
        coverage_percentage = (len(samples) / expected_samples * 100) if expected_samples > 0 else 0

        return CardHourSummary(
            device_uuid=device_uuid,
            total_card_hours=total_hours,
            text_card_hours=text_hours,
            video_card_hours=video_hours,
            train_card_hours=train_hours,
            transition_card_hours=transition_hours,
            idle_card_hours=idle_hours,
            unknown_card_hours=unknown_hours,
            busy_percentage=busy_percentage,
            average_power_w=avg_power,
            total_energy_kwh=energy_kwh,
            sample_count=len(samples),
            coverage_percentage=min(coverage_percentage, 100),  # Cap at 100%
        )

    def get_device_registry(self) -> List[Dict[str, Any]]:
        """Get list of registered devices."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM device_registry WHERE is_active = 1 ORDER BY device_uuid"
            )

            devices = []
            for row in cursor.fetchall():
                devices.append(
                    {
                        "deviceUuid": row["device_uuid"],
                        "nodeUid": row["node_uid"],
                        "deviceModel": row["device_model"],
                        "memoryTotalBytes": row["memory_total_bytes"],
                        "lastSeen": row["last_seen"],
                        "registeredAt": row["registered_at"],
                    }
                )

            return devices

    def check_device_health(self, device_uuid: str) -> Dict[str, Any]:
        """Check device health based on recent samples."""
        # Get recent samples (last 5 minutes)
        end_time = utc_now().isoformat() + "Z"
        start_time = (utc_now() - timedelta(minutes=5)).isoformat() + "Z"

        samples = self.get_samples(device_uuid, start_time, end_time, limit=100)

        if not samples:
            return {
                "deviceUuid": device_uuid,
                "status": "no_data",
                "message": "No recent samples available",
                "lastSample": None,
            }

        # Check for staleness
        latest_sample = max(samples, key=lambda s: s.sample_at)
        latest_time = datetime.fromisoformat(latest_sample.sample_at.replace("Z", "+00:00"))
        current_time = utc_now().replace(tzinfo=latest_time.tzinfo)
        time_since_last = (current_time - latest_time).total_seconds()

        stale_threshold = self.DEFAULT_SAMPLE_INTERVAL_SECONDS * self.STALE_THRESHOLD_CYCLES
        is_stale = time_since_last > stale_threshold

        # Check data quality
        good_samples = [s for s in samples if s.quality == "good"]
        quality_percentage = len(good_samples) / len(samples) * 100 if samples else 0

        status = "healthy"
        if is_stale:
            status = "stale"
        elif quality_percentage < 80:
            status = "degraded"

        return {
            "deviceUuid": device_uuid,
            "status": status,
            "lastSample": latest_sample.sample_at,
            "secondsSinceLastSample": time_since_last,
            "sampleCount": len(samples),
            "qualityPercentage": quality_percentage,
            "isStale": is_stale,
        }


# Global singleton
_sampler: Optional[DeviceSampler] = None


def get_device_sampler(db_path: Optional[str] = None) -> DeviceSampler:
    """Get or create the global DeviceSampler instance.

    A cached instance is only reused when it points at the requested database.
    Silently keeping a sampler bound to another path would write samples into
    the wrong store — exactly the kind of invisible data corruption this
    platform must not have.
    """
    global _sampler
    if _sampler is not None and db_path is not None:
        if str(getattr(_sampler, "db_path", "")) != str(db_path):
            _sampler = DeviceSampler(db_path)
    if _sampler is None:
        _sampler = DeviceSampler(db_path)
    return _sampler