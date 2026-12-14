"""HandoffPolicy contract and configuration loader for TrainInfer v2.1.

Validates time-sharing handoff policies according to the design specification.
Policies control when video/text workloads can run on shared GPU resources.

Enhanced in v2.1 to include:
- Policy storage and versioning
- Active policy management per pool
- Policy revision tracking
"""

from _timeutil import utc_now  # noqa: E402
import json
import os
import re
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta
from typing import Dict, List, Optional, Tuple, Any
from zoneinfo import ZoneInfo


class HandoffPolicyValidator:
    """Validates HandoffPolicy configurations."""

    # Time format: HH:MM in 24-hour clock
    TIME_PATTERN = re.compile(r"^([01]?[0-9]|2[0-3]):[0-5][0-9]$")

    # Valid modes
    VALID_MODES = {"observe", "shadow", "active"}

    # Valid overrun policies
    VALID_OVERRUN_POLICIES = {"preserve-running", "force-stop", "wait"}

    def __init__(self):
        self.errors: List[str] = []

    def validate(self, policy: Dict) -> Tuple[bool, List[str]]:
        """Validate a HandoffPolicy configuration.

        Returns:
            Tuple of (is_valid, list_of_error_messages)
        """
        self.errors = []

        # Check required top-level fields
        self._validate_metadata(policy)
        self._validate_spec(policy)

        return len(self.errors) == 0, self.errors

    def _validate_metadata(self, policy: Dict):
        """Validate metadata section."""
        metadata = policy.get("metadata")
        if not metadata:
            self.errors.append("metadata 字段必填")
            return

        if not isinstance(metadata, dict):
            self.errors.append("metadata 必须是对象")
            return

        if not metadata.get("name"):
            self.errors.append("metadata.name 必填")

        if not metadata.get("namespace"):
            self.errors.append("metadata.namespace 必填")

        # Validate apiVersion and kind
        if policy.get("apiVersion") != "traininfer.io/v2alpha1":
            self.errors.append("apiVersion 必须是 traininfer.io/v2alpha1")

        if policy.get("kind") != "HandoffPolicy":
            self.errors.append("kind 必须是 HandoffPolicy")

    def _validate_spec(self, policy: Dict):
        """Validate spec section."""
        spec = policy.get("spec")
        if not spec:
            self.errors.append("spec 字段必填")
            return

        if not isinstance(spec, dict):
            self.errors.append("spec 必须是对象")
            return

        # Required fields
        required_fields = [
            "poolRef",
            "mode",
            "timeZone",
            "textRef",
            "videoRef",
            "videoStart",
            "videoAdmissionEnd",
            "textReadyBy",
        ]

        for field in required_fields:
            if not spec.get(field):
                self.errors.append(f"spec.{field} 必填")

        # Validate mode
        mode = spec.get("mode")
        if mode and mode not in self.VALID_MODES:
            self.errors.append(
                f"spec.mode 必须是 {', '.join(self.VALID_MODES)} 之一"
            )

        # Validate timeZone
        timezone = spec.get("timeZone")
        if timezone:
            try:
                ZoneInfo(timezone)
            except Exception:
                self.errors.append(f"spec.timeZone 无效: {timezone}")

        # Validate time fields
        self._validate_time_field(spec, "videoStart")
        self._validate_time_field(spec, "videoAdmissionEnd")
        self._validate_time_field(spec, "textReadyBy")

        # Validate time ordering
        self._validate_time_ordering(spec)

        # Validate workload references are different
        text_ref = spec.get("textRef")
        video_ref = spec.get("videoRef")
        if text_ref and video_ref and text_ref == video_ref:
            self.errors.append("spec.textRef 和 spec.videoRef 不能相同")

        # Validate optional timeout fields
        timeout_fields = [
            "drainSeconds",
            "releaseSeconds",
            "readySeconds",
            "probeSeconds",
            "videoSmokeSeconds",
            "safetySeconds",
            "retryCooldownSeconds",
        ]

        for field in timeout_fields:
            value = spec.get(field)
            if value is not None:
                if not isinstance(value, (int, float)) or value < 0:
                    self.errors.append(f"spec.{field} 必须是非负数")

        # Validate overrunPolicy
        overrun_policy = spec.get("overrunPolicy")
        if overrun_policy and overrun_policy not in self.VALID_OVERRUN_POLICIES:
            self.errors.append(
                f"spec.overrunPolicy 必须是 {', '.join(self.VALID_OVERRUN_POLICIES)} 之一"
            )

    def _validate_time_field(self, spec: Dict, field: str):
        """Validate a time field (HH:MM format)."""
        value = spec.get(field)
        if value is None:
            return

        if not isinstance(value, str):
            self.errors.append(f"spec.{field} 必须是字符串")
            return

        if not self.TIME_PATTERN.match(value):
            self.errors.append(f"spec.{field} 格式错误，必须是 HH:MM (24小时制)")

    def _validate_time_ordering(self, spec: Dict):
        """Validate that time fields are in correct order.

        Expected order: videoStart (evening) -> videoAdmissionEnd (morning) -> textReadyBy (morning)
        For example: 23:00 -> 07:40 -> 08:00
        """
        video_start = spec.get("videoStart")
        video_admission_end = spec.get("videoAdmissionEnd")
        text_ready_by = spec.get("textReadyBy")

        if not all([video_start, video_admission_end, text_ready_by]):
            return  # Missing fields, skip ordering check

        try:
            vs = self._parse_time(video_start)
            vae = self._parse_time(video_admission_end)
            trb = self._parse_time(text_ready_by)
        except Exception:
            return  # Parse errors already reported

        # videoStart should be in evening (e.g., 23:00)
        # videoAdmissionEnd should be in morning (e.g., 07:40)
        # textReadyBy should be after videoAdmissionEnd (e.g., 08:00)

        # Check that videoStart is evening time (>= 18:00 or <= 06:00)
        if 6 <= vs.hour < 18:
            self.errors.append("spec.videoStart 应该是晚间时间 (>= 18:00 或 <= 06:00)")

        # Check that videoAdmissionEnd is morning time (< 18:00)
        if vae.hour >= 18:
            self.errors.append("spec.videoAdmissionEnd 应该是上午时间 (< 18:00)")

        # textReadyBy should be after videoAdmissionEnd (both in morning)
        if trb < vae:
            self.errors.append("spec.textReadyBy 必须晚于 spec.videoAdmissionEnd")

    def _parse_time(self, time_str: str) -> time:
        """Parse HH:MM string to time object."""
        hour, minute = map(int, time_str.split(":"))
        return time(hour, minute)

    def validate_time_window(self, policy: Dict, check_time: Optional[datetime] = None) -> Dict:
        """Check if a given time falls within the video admission window.

        Returns:
            Dict with keys:
                - in_video_window: bool
                - in_text_window: bool
                - next_boundary: str (description of next transition)
                - next_boundary_time: datetime (when next transition occurs)
        """
        spec = policy.get("spec", {})

        video_start = spec.get("videoStart")
        video_admission_end = spec.get("videoAdmissionEnd")
        text_ready_by = spec.get("textReadyBy")
        timezone_str = spec.get("timeZone", "Asia/Shanghai")

        if not all([video_start, video_admission_end, text_ready_by]):
            return {"error": "策略缺少必需的时间字段"}

        try:
            tz = ZoneInfo(timezone_str)
            now = check_time.astimezone(tz) if check_time else datetime.now(tz)

            vs = self._parse_time(video_start)
            vae = self._parse_time(video_admission_end)
            trb = self._parse_time(text_ready_by)

            # Create today's timestamps in the policy timezone
            video_start_today = now.replace(hour=vs.hour, minute=vs.minute, second=0, microsecond=0)
            video_admission_end_today = now.replace(hour=vae.hour, minute=vae.minute, second=0, microsecond=0)
            text_ready_by_today = now.replace(hour=trb.hour, minute=trb.minute, second=0, microsecond=0)

            # Determine if we're in video window
            # Video window: [videoStart, videoAdmissionEnd) next day
            if vs.hour > vae.hour:  # Crosses midnight (e.g., 23:00 -> 07:40)
                if now.time() >= vs:
                    # We're after videoStart today, window extends to tomorrow morning
                    in_video = True
                    next_boundary = text_ready_by_today + timedelta(days=1)
                    next_boundary_desc = f"明天 {text_ready_by} 恢复文本"
                elif now.time() < vae:
                    # We're before videoAdmissionEnd, window started yesterday
                    in_video = True
                    next_boundary = text_ready_by_today
                    next_boundary_desc = f"今天 {text_ready_by} 恢复文本"
                else:
                    # We're in text window
                    in_video = False
                    if now.time() < vs:
                        next_boundary = video_start_today
                        next_boundary_desc = f"今天 {video_start} 开始视频"
                    else:
                        next_boundary = video_start_today + timedelta(days=1)
                        next_boundary_desc = f"明天 {video_start} 开始视频"
            else:  # Same day (e.g., 09:00 -> 17:00)
                if vs <= now.time() < vae:
                    in_video = True
                    next_boundary = video_admission_end_today
                    next_boundary_desc = f"今天 {video_admission_end} 结束视频"
                else:
                    in_video = False
                    if now.time() < vs:
                        next_boundary = video_start_today
                        next_boundary_desc = f"今天 {video_start} 开始视频"
                    else:
                        next_boundary = video_start_today + timedelta(days=1)
                        next_boundary_desc = f"明天 {video_start} 开始视频"

            return {
                "in_video_window": in_video,
                "in_text_window": not in_video,
                "next_boundary": next_boundary_desc,
                "next_boundary_time": next_boundary.isoformat(),
                "current_time": now.isoformat(),
            }

        except Exception as e:
            return {"error": f"时间窗口计算失败: {e}"}


def validate_handoff_policy(policy: Dict) -> Tuple[bool, List[str]]:
    """Convenience function to validate a HandoffPolicy.

    Args:
        policy: Policy dictionary

    Returns:
        Tuple of (is_valid, list_of_error_messages)
    """
    validator = HandoffPolicyValidator()
    return validator.validate(policy)


def check_time_window(policy: Dict, check_time: Optional[datetime] = None) -> Dict:
    """Convenience function to check time window for a policy.

    Args:
        policy: Policy dictionary
        check_time: Optional time to check (defaults to now)

    Returns:
        Dict with window status information
    """
    validator = HandoffPolicyValidator()
    return validator.validate_time_window(policy, check_time)


@dataclass
class HandoffPolicySpec:
    """HandoffPolicy specification as defined in SOLUTION.md v2.1."""

    pool_ref: str
    mode: str  # observe, shadow, active
    time_zone: str
    text_ref: str
    video_ref: str
    video_start: str  # HH:MM format
    video_admission_end: str  # HH:MM format
    text_ready_by: str  # HH:MM format
    drain_seconds: int = 420
    release_seconds: int = 100
    ready_seconds: int = 480
    probe_seconds: int = 90
    video_smoke_seconds: int = 150
    safety_seconds: int = 60
    retry_cooldown_seconds: int = 900
    overrun_policy: str = "preserve-running"

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "HandoffPolicySpec":
        """Create from dictionary."""
        return cls(
            pool_ref=data["poolRef"],
            mode=data.get("mode", "observe"),
            time_zone=data.get("timeZone", "Asia/Shanghai"),
            text_ref=data["textRef"],
            video_ref=data["videoRef"],
            video_start=data["videoStart"],
            video_admission_end=data["videoAdmissionEnd"],
            text_ready_by=data["textReadyBy"],
            drain_seconds=int(data.get("drainSeconds", 420)),
            release_seconds=int(data.get("releaseSeconds", 100)),
            ready_seconds=int(data.get("readySeconds", 480)),
            probe_seconds=int(data.get("probeSeconds", 90)),
            video_smoke_seconds=int(data.get("videoSmokeSeconds", 150)),
            safety_seconds=int(data.get("safetySeconds", 60)),
            retry_cooldown_seconds=int(data.get("retryCooldownSeconds", 900)),
            overrun_policy=data.get("overrunPolicy", "preserve-running"),
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "poolRef": self.pool_ref,
            "mode": self.mode,
            "timeZone": self.time_zone,
            "textRef": self.text_ref,
            "videoRef": self.video_ref,
            "videoStart": self.video_start,
            "videoAdmissionEnd": self.video_admission_end,
            "textReadyBy": self.text_ready_by,
            "drainSeconds": self.drain_seconds,
            "releaseSeconds": self.release_seconds,
            "readySeconds": self.ready_seconds,
            "probeSeconds": self.probe_seconds,
            "videoSmokeSeconds": self.video_smoke_seconds,
            "safetySeconds": self.safety_seconds,
            "retryCooldownSeconds": self.retry_cooldown_seconds,
            "overrunPolicy": self.overrun_policy,
        }


@dataclass
class HandoffPolicy:
    """Complete HandoffPolicy with metadata."""

    name: str
    namespace: str
    spec: HandoffPolicySpec
    revision: int = 1
    created_at: str = ""
    updated_at: str = ""

    def __post_init__(self):
        if not self.created_at:
            self.created_at = utc_now().isoformat() + "Z"
        self.updated_at = utc_now().isoformat() + "Z"

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "HandoffPolicy":
        """Create from dictionary."""
        metadata = data.get("metadata", {})
        spec = HandoffPolicySpec.from_dict(data["spec"])
        return cls(
            name=metadata.get("name", ""),
            namespace=metadata.get("namespace", "gpu-lab"),
            spec=spec,
            revision=data.get("revision", 1),
            created_at=metadata.get("creationTimestamp", ""),
            updated_at=metadata.get("resourceVersion", ""),
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary."""
        return {
            "apiVersion": "traininfer.io/v2alpha1",
            "kind": "HandoffPolicy",
            "metadata": {
                "name": self.name,
                "namespace": self.namespace,
                "creationTimestamp": self.created_at,
                "resourceVersion": self.revision,
            },
            "spec": self.spec.to_dict(),
        }

    def is_valid(self) -> bool:
        """Check if policy is valid using the validator."""
        validator = HandoffPolicyValidator()
        is_valid, _ = validator.validate(self.to_dict())
        return is_valid

    def get_validation_errors(self) -> List[str]:
        """Get validation errors."""
        validator = HandoffPolicyValidator()
        _, errors = validator.validate(self.to_dict())
        return errors


class HandoffPolicyStore:
    """Store for HandoffPolicy configurations with versioning."""

    def __init__(self, db_path: str = "handoff_policy.db"):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS handoff_policies (
                    name TEXT NOT NULL,
                    namespace TEXT NOT NULL,
                    revision INTEGER NOT NULL,
                    policy_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (name, namespace, revision)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS active_policies (
                    pool_ref TEXT PRIMARY KEY,
                    policy_name TEXT NOT NULL,
                    policy_namespace TEXT NOT NULL,
                    policy_revision INTEGER NOT NULL,
                    activated_at TEXT NOT NULL
                )
            """)
            conn.commit()

    def save_policy(self, policy: HandoffPolicy) -> bool:
        """Save a policy revision."""
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute(
                    """
                    INSERT INTO handoff_policies
                    (name, namespace, revision, policy_json, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        policy.name,
                        policy.namespace,
                        policy.revision,
                        json.dumps(policy.to_dict()),
                        policy.created_at,
                        policy.updated_at,
                    ),
                )
                conn.commit()
                return True
        except sqlite3.IntegrityError:
            # Revision already exists
            return False

    def get_policy(
        self, name: str, namespace: str, revision: Optional[int] = None
    ) -> Optional[HandoffPolicy]:
        """Get a policy by name, namespace, and optionally revision."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            if revision:
                cursor = conn.execute(
                    """
                    SELECT policy_json FROM handoff_policies
                    WHERE name = ? AND namespace = ? AND revision = ?
                    """,
                    (name, namespace, revision),
                )
            else:
                # Get latest revision
                cursor = conn.execute(
                    """
                    SELECT policy_json FROM handoff_policies
                    WHERE name = ? AND namespace = ?
                    ORDER BY revision DESC LIMIT 1
                    """,
                    (name, namespace),
                )

            row = cursor.fetchone()
            if row:
                return HandoffPolicy.from_dict(json.loads(row["policy_json"]))
            return None

    def list_policies(
        self, namespace: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """List all policies, optionally filtered by namespace."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = """
                SELECT name, namespace, revision, created_at, updated_at
                FROM handoff_policies
            """
            params = []

            if namespace:
                query += " WHERE namespace = ?"
                params.append(namespace)

            query += " ORDER BY name, namespace, revision DESC"

            cursor = conn.execute(query, params)
            return [dict(row) for row in cursor.fetchall()]

    def activate_policy(
        self, name: str, namespace: str, revision: int, pool_ref: str
    ) -> bool:
        """Activate a policy for a pool."""
        # First verify the policy exists
        policy = self.get_policy(name, namespace, revision)
        if not policy:
            return False

        # Verify pool_ref matches
        if policy.spec.pool_ref != pool_ref:
            return False

        try:
            with sqlite3.connect(self.db_path) as conn:
                # Deactivate any existing policy for this pool
                conn.execute(
                    "DELETE FROM active_policies WHERE pool_ref = ?", (pool_ref,)
                )

                # Activate new policy
                conn.execute(
                    """
                    INSERT INTO active_policies
                    (pool_ref, policy_name, policy_namespace, policy_revision, activated_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        pool_ref,
                        name,
                        namespace,
                        revision,
                        utc_now().isoformat() + "Z",
                    ),
                )
                conn.commit()
                return True
        except sqlite3.Error:
            return False

    def get_active_policy(self, pool_ref: str) -> Optional[HandoffPolicy]:
        """Get the active policy for a pool."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                """
                SELECT policy_name, policy_namespace, policy_revision
                FROM active_policies WHERE pool_ref = ?
                """,
                (pool_ref,),
            )

            row = cursor.fetchone()
            if row:
                return self.get_policy(
                    row["policy_name"],
                    row["policy_namespace"],
                    row["policy_revision"],
                )
            return None


# Global singleton
_policy_store: Optional[HandoffPolicyStore] = None


def get_handoff_policy_store(db_path: Optional[str] = None) -> HandoffPolicyStore:
    """Get or create the global HandoffPolicyStore instance."""
    global _policy_store
    if _policy_store is None:
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "handoff_policy.db")
        _policy_store = HandoffPolicyStore(db_path)
    return _policy_store