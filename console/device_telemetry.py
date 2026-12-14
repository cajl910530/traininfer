"""Device telemetry and identity management for TrainInfer v2.0.

Implements device UUID tracking, utilization monitoring, power consumption,
and data quality assessment for physical GPU devices.
"""

import hashlib
import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional
from zoneinfo import ZoneInfo


class DeviceTelemetryError(Exception):
    """Base exception for device telemetry errors."""
    pass


class DeviceIdentity:
    """Represents a physical device identity.

    Pool key = clusterUID + nodeUID + device UUID
    HAMi logical quotas do not represent physical card count.
    """

    def __init__(
        self,
        cluster_uid: str,
        node_uid: str,
        device_uuid: str,
        device_model: Optional[str] = None,
        vendor: Optional[str] = None,
    ):
        self.cluster_uid = cluster_uid
        self.node_uid = node_uid
        self.device_uuid = device_uuid
        self.device_model = device_model
        self.vendor = vendor

    @property
    def pool_key(self) -> str:
        """Generate unique pool key for this device."""
        return f"{self.cluster_uid}:{self.node_uid}:{self.device_uuid}"

    @property
    def display_name(self) -> str:
        """Human-readable device name."""
        if self.device_model:
            return f"{self.vendor or 'GPU'} {self.device_model}"
        return f"{self.device_uuid[:8]}..."

    def to_dict(self) -> Dict:
        return {
            "clusterUid": self.cluster_uid,
            "nodeUid": self.node_uid,
            "deviceUuid": self.device_uuid,
            "deviceModel": self.device_model,
            "vendor": self.vendor,
            "poolKey": self.pool_key,
            "displayName": self.display_name,
        }


class DeviceSample:
    """Represents a single telemetry sample from a device."""

    def __init__(
        self,
        device_uuid: str,
        sample_at: str,
        collector_id: str,
        busy_pct: Optional[float] = None,
        memory_bytes: Optional[int] = None,
        power_w: Optional[float] = None,
        owner: Optional[str] = None,
        quality: str = "unknown",
        extra: Optional[Dict] = None,
    ):
        self.device_uuid = device_uuid
        self.sample_at = sample_at
        self.collector_id = collector_id
        self.busy_pct = busy_pct
        self.memory_bytes = memory_bytes
        self.power_w = power_w
        self.owner = owner
        self.quality = quality  # good, degraded, stale, unknown
        self.extra = extra or {}

    def to_dict(self) -> Dict:
        return {
            "deviceUuid": self.device_uuid,
            "sampleAt": self.sample_at,
            "collectorId": self.collector_id,
            "busyPct": self.busy_pct,
            "memoryBytes": self.memory_bytes,
            "powerW": self.power_w,
            "owner": self.owner,
            "quality": self.quality,
            "extra": self.extra,
        }


class DeviceTelemetryStore:
    """SQLite-backed device telemetry storage."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Device identity table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS devices (
                    device_uuid TEXT PRIMARY KEY,
                    cluster_uid TEXT NOT NULL,
                    node_uid TEXT NOT NULL,
                    device_model TEXT,
                    vendor TEXT,
                    pool_key TEXT NOT NULL UNIQUE,
                    registered_at TEXT NOT NULL,
                    last_seen_at TEXT,
                    is_active INTEGER DEFAULT 1
                )
            """)

            # Device samples table - time-series data
            conn.execute("""
                CREATE TABLE IF NOT EXISTS device_samples (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    device_uuid TEXT NOT NULL,
                    sample_at TEXT NOT NULL,
                    collector_id TEXT NOT NULL,
                    busy_pct REAL,
                    memory_bytes INTEGER,
                    power_w REAL,
                    owner TEXT,
                    quality TEXT NOT NULL,
                    extra TEXT,
                    created_at TEXT NOT NULL,
                    UNIQUE(device_uuid, sample_at, collector_id)
                )
            """)

            # Device allocation table - tracks which workload owns the device
            conn.execute("""
                CREATE TABLE IF NOT EXISTS device_allocations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    device_uuid TEXT NOT NULL,
                    workload_uid TEXT NOT NULL,
                    workload_name TEXT,
                    allocated_at TEXT NOT NULL,
                    released_at TEXT,
                    is_active INTEGER DEFAULT 1
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_devices_pool_key
                ON devices(pool_key)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_samples_device_time
                ON device_samples(device_uuid, sample_at DESC)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_samples_time
                ON device_samples(sample_at DESC)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_allocations_device
                ON device_allocations(device_uuid, is_active)
            """)

    def register_device(self, identity: DeviceIdentity) -> Dict:
        """Register a physical device."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO devices
                   (device_uuid, cluster_uid, node_uid, device_model, vendor,
                    pool_key, registered_at, last_seen_at, is_active)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)""",
                (
                    identity.device_uuid,
                    identity.cluster_uid,
                    identity.node_uid,
                    identity.device_model,
                    identity.vendor,
                    identity.pool_key,
                    now,
                    now,
                )
            )

        return identity.to_dict()

    def record_sample(self, sample: DeviceSample) -> bool:
        """Record a telemetry sample."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """INSERT OR IGNORE INTO device_samples
                       (device_uuid, sample_at, collector_id, busy_pct,
                        memory_bytes, power_w, owner, quality, extra, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        sample.device_uuid,
                        sample.sample_at,
                        sample.collector_id,
                        sample.busy_pct,
                        sample.memory_bytes,
                        sample.power_w,
                        sample.owner,
                        sample.quality,
                        json.dumps(sample.extra),
                        now,
                    )
                )

                # Update device last_seen
                conn.execute(
                    """UPDATE devices
                       SET last_seen_at = ?
                       WHERE device_uuid = ?""",
                    (now, sample.device_uuid)
                )

                return True
            except sqlite3.IntegrityError:
                # Duplicate sample, ignore
                return False

    def get_device(self, device_uuid: str) -> Optional[Dict]:
        """Get device identity."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM devices WHERE device_uuid = ?", (device_uuid,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            return dict(row)

    def get_device_samples(
        self,
        device_uuid: str,
        since: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict]:
        """Get telemetry samples for a device."""
        query = "SELECT * FROM device_samples WHERE device_uuid = ?"
        params = [device_uuid]

        if since:
            query += " AND sample_at >= ?"
            params.append(since)

        query += " ORDER BY sample_at DESC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            samples = []
            for row in rows:
                sample = dict(row)
                if sample.get("extra"):
                    sample["extra"] = json.loads(sample["extra"])
                samples.append(sample)

            return samples

    def get_latest_samples(self, limit: int = 100) -> List[Dict]:
        """Get latest sample from each device."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute("""
                SELECT ds.* FROM device_samples ds
                INNER JOIN (
                    SELECT device_uuid, MAX(sample_at) as max_time
                    FROM device_samples
                    GROUP BY device_uuid
                ) latest ON ds.device_uuid = latest.device_uuid
                AND ds.sample_at = latest.max_time
                ORDER BY ds.device_uuid
                LIMIT ?
            """, (limit,))
            rows = cursor.fetchall()

            samples = []
            for row in rows:
                sample = dict(row)
                if sample.get("extra"):
                    sample["extra"] = json.loads(sample["extra"])
                samples.append(sample)

            return samples

    def allocate_device(
        self,
        device_uuid: str,
        workload_uid: str,
        workload_name: Optional[str] = None,
    ) -> bool:
        """Allocate a device to a workload."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            # Check if already allocated
            cursor = conn.execute(
                """SELECT id FROM device_allocations
                   WHERE device_uuid = ? AND is_active = 1""",
                (device_uuid,)
            )
            if cursor.fetchone():
                # Already allocated
                return False

            conn.execute(
                """INSERT INTO device_allocations
                   (device_uuid, workload_uid, workload_name, allocated_at, is_active)
                   VALUES (?, ?, ?, ?, 1)""",
                (device_uuid, workload_uid, workload_name, now)
            )

            return True

    def release_device(self, device_uuid: str) -> bool:
        """Release a device from its current workload."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute(
                """UPDATE device_allocations
                   SET released_at = ?, is_active = 0
                   WHERE device_uuid = ? AND is_active = 1""",
                (now, device_uuid)
            )

            return cursor.rowcount > 0

    def get_device_allocation(self, device_uuid: str) -> Optional[Dict]:
        """Get current allocation for a device."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM device_allocations
                   WHERE device_uuid = ? AND is_active = 1
                   ORDER BY allocated_at DESC LIMIT 1""",
                (device_uuid,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            return dict(row)

    def list_devices(self, active_only: bool = True) -> List[Dict]:
        """List all registered devices."""
        query = "SELECT * FROM devices"
        if active_only:
            query += " WHERE is_active = 1"
        query += " ORDER BY device_uuid"

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query)
            rows = cursor.fetchall()

            return [dict(row) for row in rows]

    def assess_data_quality(
        self,
        device_uuid: str,
        expected_interval_seconds: int = 5,
        stale_threshold_cycles: int = 3,
    ) -> Dict:
        """Assess data quality for a device.

        Returns:
            Dict with quality assessment: good, degraded, stale, unknown
        """
        samples = self.get_device_samples(device_uuid, limit=10)

        if not samples:
            return {"quality": "unknown", "reason": "no_samples"}

        # Check time since last sample
        latest_sample = samples[0]
        latest_time = datetime.fromisoformat(latest_sample["sample_at"].replace("Z", "+00:00"))
        now = datetime.now(timezone.utc)
        age_seconds = (now - latest_time).total_seconds()

        stale_threshold = expected_interval_seconds * stale_threshold_cycles

        if age_seconds > stale_threshold:
            return {
                "quality": "stale",
                "reason": f"last_sample_age={age_seconds:.1f}s",
                "age_seconds": age_seconds,
            }

        # Check for gaps in sampling
        if len(samples) >= 2:
            intervals = []
            for i in range(len(samples) - 1):
                t1 = datetime.fromisoformat(samples[i]["sample_at"].replace("Z", "+00:00"))
                t2 = datetime.fromisoformat(samples[i + 1]["sample_at"].replace("Z", "+00:00"))
                intervals.append((t1 - t2).total_seconds())

            avg_interval = sum(intervals) / len(intervals)
            max_gap = max(intervals)

            if max_gap > stale_threshold:
                return {
                    "quality": "degraded",
                    "reason": f"max_gap={max_gap:.1f}s",
                    "avg_interval": avg_interval,
                    "max_gap": max_gap,
                }

        return {
            "quality": "good",
            "reason": "sampling_normal",
            "sample_count": len(samples),
        }

    def calculate_card_hours(
        self,
        pool_id: str,
        start_time: str,
        end_time: str,
    ) -> Dict:
        """Calculate card-hours for a time period.

        Card-hours = sum of allocated seconds per physical card / 3600
        """
        # Get all devices in the pool
        devices = self.list_devices(active_only=False)

        # For each device, calculate allocated time in the period
        total_seconds = 0
        device_details = []

        for device in devices:
            device_uuid = device["device_uuid"]
            allocations = self._get_allocations_in_period(
                device_uuid, start_time, end_time
            )

            device_seconds = 0
            for alloc in allocations:
                # Calculate overlap with period
                alloc_start = datetime.fromisoformat(alloc["allocated_at"].replace("Z", "+00:00"))
                alloc_end = datetime.fromisoformat(alloc["released_at"].replace("Z", "+00:00")) if alloc["released_at"] else datetime.now(timezone.utc)

                period_start = datetime.fromisoformat(start_time.replace("Z", "+00:00"))
                period_end = datetime.fromisoformat(end_time.replace("Z", "+00:00"))

                overlap_start = max(alloc_start, period_start)
                overlap_end = min(alloc_end, period_end)

                if overlap_start < overlap_end:
                    device_seconds += (overlap_end - overlap_start).total_seconds()

            total_seconds += device_seconds
            device_details.append({
                "deviceUuid": device_uuid,
                "allocatedSeconds": device_seconds,
                "cardHours": device_seconds / 3600,
            })

        return {
            "poolId": pool_id,
            "startTime": start_time,
            "endTime": end_time,
            "totalCardHours": total_seconds / 3600,
            "deviceDetails": device_details,
        }

    def _get_allocations_in_period(
        self,
        device_uuid: str,
        start_time: str,
        end_time: str,
    ) -> List[Dict]:
        """Get allocations that overlap with the time period."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM device_allocations
                   WHERE device_uuid = ?
                   AND allocated_at <= ?
                   AND (released_at IS NULL OR released_at >= ?)
                   ORDER BY allocated_at""",
                (device_uuid, end_time, start_time)
            )
            rows = cursor.fetchall()

            return [dict(row) for row in rows]


# Global instance
_telemetry_store: Optional[DeviceTelemetryStore] = None


def get_telemetry_store(db_path: Path) -> DeviceTelemetryStore:
    """Get or create the global telemetry store instance."""
    global _telemetry_store
    if _telemetry_store is None:
        _telemetry_store = DeviceTelemetryStore(db_path)
    return _telemetry_store