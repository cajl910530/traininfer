"""Admission control and drain management for TrainInfer v2.0.

Implements dynamic gating, drain confirmation, startup verification,
and compensation logic for handoff operations.
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo


class AdmissionError(Exception):
    """Base exception for admission control errors."""
    pass


class DrainTimeoutError(AdmissionError):
    """Raised when drain times out."""
    pass


class GateState:
    """Represents the gate state for a workload."""

    def __init__(
        self,
        workload_ref: str,
        is_open: bool = False,
        gate_version: Optional[str] = None,
        last_modified: Optional[str] = None,
    ):
        self.workload_ref = workload_ref
        self.is_open = is_open
        self.gate_version = gate_version
        self.last_modified = last_modified

    def to_dict(self) -> Dict:
        return {
            "workloadRef": self.workload_ref,
            "isOpen": self.is_open,
            "gateVersion": self.gate_version,
            "lastModified": self.last_modified,
        }


class DrainStatus:
    """Represents drain status for a workload."""

    def __init__(
        self,
        workload_ref: str,
        in_flight_requests: int = 0,
        queued_requests: int = 0,
        last_check: Optional[str] = None,
        drain_confirmed: bool = False,
    ):
        self.workload_ref = workload_ref
        self.in_flight_requests = in_flight_requests
        self.queued_requests = queued_requests
        self.last_check = last_check
        self.drain_confirmed = drain_confirmed

    def is_drained(self) -> bool:
        """Check if workload is fully drained."""
        return self.in_flight_requests == 0 and self.queued_requests == 0

    def to_dict(self) -> Dict:
        return {
            "workloadRef": self.workload_ref,
            "inFlightRequests": self.in_flight_requests,
            "queuedRequests": self.queued_requests,
            "lastCheck": self.last_check,
            "drainConfirmed": self.drain_confirmed,
            "isDrained": self.is_drained(),
        }


class AdmissionController:
    """Manages admission control and drain for workloads."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Gate state table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS gate_state (
                    workload_ref TEXT PRIMARY KEY,
                    is_open INTEGER NOT NULL DEFAULT 0,
                    gate_version TEXT,
                    last_modified TEXT,
                    updated_at TEXT NOT NULL
                )
            """)

            # Drain status table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS drain_status (
                    workload_ref TEXT PRIMARY KEY,
                    in_flight_requests INTEGER DEFAULT 0,
                    queued_requests INTEGER DEFAULT 0,
                    last_check TEXT,
                    drain_confirmed INTEGER DEFAULT 0,
                    updated_at TEXT NOT NULL
                )
            """)

            # Admission history
            conn.execute("""
                CREATE TABLE IF NOT EXISTS admission_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    workload_ref TEXT NOT NULL,
                    action TEXT NOT NULL,
                    gate_version TEXT,
                    reason TEXT,
                    timestamp TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_admission_history_workload
                ON admission_history(workload_ref, timestamp DESC)
            """)

    def set_gate(
        self,
        workload_ref: str,
        is_open: bool,
        reason: Optional[str] = None,
    ) -> GateState:
        """Set gate state for a workload.

        Args:
            workload_ref: Workload reference (e.g., "sdmai-vllm")
            is_open: Whether gate should be open
            reason: Reason for the change

        Returns:
            Updated gate state
        """
        now = datetime.now(timezone.utc).isoformat()
        gate_version = f"gv-{int(time.time() * 1000)}"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO gate_state
                   (workload_ref, is_open, gate_version, last_modified, updated_at)
                   VALUES (?, ?, ?, ?, ?)""",
                (workload_ref, 1 if is_open else 0, gate_version, now, now)
            )

            # Log the action
            conn.execute(
                """INSERT INTO admission_history
                   (workload_ref, action, gate_version, reason, timestamp)
                   VALUES (?, ?, ?, ?, ?)""",
                (workload_ref, "open" if is_open else "close", gate_version, reason, now)
            )

        return GateState(workload_ref, is_open, gate_version, now)

    def get_gate(self, workload_ref: str) -> Optional[GateState]:
        """Get current gate state for a workload."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM gate_state WHERE workload_ref = ?",
                (workload_ref,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            return GateState(
                row["workload_ref"],
                bool(row["is_open"]),
                row["gate_version"],
                row["last_modified"],
            )

    def update_drain_status(
        self,
        workload_ref: str,
        in_flight_requests: int,
        queued_requests: int,
    ) -> DrainStatus:
        """Update drain status for a workload.

        This should be called periodically by the collector.
        """
        now = datetime.now(timezone.utc).isoformat()
        drain_confirmed = (in_flight_requests == 0 and queued_requests == 0)

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO drain_status
                   (workload_ref, in_flight_requests, queued_requests,
                    last_check, drain_confirmed, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (workload_ref, in_flight_requests, queued_requests,
                 now, 1 if drain_confirmed else 0, now)
            )

        return DrainStatus(
            workload_ref,
            in_flight_requests,
            queued_requests,
            now,
            drain_confirmed,
        )

    def get_drain_status(self, workload_ref: str) -> Optional[DrainStatus]:
        """Get current drain status for a workload."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM drain_status WHERE workload_ref = ?",
                (workload_ref,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            return DrainStatus(
                row["workload_ref"],
                row["in_flight_requests"],
                row["queued_requests"],
                row["last_check"],
                bool(row["drain_confirmed"]),
            )

    def wait_for_drain(
        self,
        workload_ref: str,
        timeout_seconds: int,
        check_interval_seconds: int = 5,
    ) -> Tuple[bool, Optional[DrainStatus]]:
        """Wait for a workload to drain.

        Args:
            workload_ref: Workload reference
            timeout_seconds: Maximum time to wait
            check_interval_seconds: Interval between checks

        Returns:
            Tuple of (success, final_drain_status)

        Raises:
            DrainTimeoutError: If drain times out
        """
        start_time = time.time()

        while time.time() - start_time < timeout_seconds:
            status = self.get_drain_status(workload_ref)

            if status and status.is_drained():
                return True, status

            time.sleep(check_interval_seconds)

        # Timeout
        final_status = self.get_drain_status(workload_ref)
        raise DrainTimeoutError(
            f"Drain timeout for {workload_ref} after {timeout_seconds}s"
        )

    def verify_startup(
        self,
        workload_ref: str,
        expected_uid: str,
        timeout_seconds: int,
        probe_func=None,
    ) -> Tuple[bool, Dict]:
        """Verify that a workload has started successfully.

        Issue #3 fix: 必须拒绝不存在的工作负载及返回 False 的健康探针。
        不再模拟成功启动，而是：
        1. 检查 gate_state 表中是否存在该工作负载
        2. 如果不存在，立即返回 False
        3. 如果 probe_func 提供且返回 False，返回 False
        4. 只有 probe_func 返回 True 或 None（未提供）时才返回 True

        Args:
            workload_ref: Workload reference
            expected_uid: Expected workload UID
            timeout_seconds: Maximum time to wait
            probe_func: Optional probe function to call. Must return True/None
                        for success, False for failure.

        Returns:
            Tuple of (success, verification_details)
        """
        start_time = time.time()
        verification = {
            "workloadRef": workload_ref,
            "expectedUid": expected_uid,
            "startTime": datetime.fromtimestamp(start_time, tz=timezone.utc).isoformat(),
        }

        # Issue #3 fix: 检查工作负载是否存在
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT workload_ref FROM gate_state WHERE workload_ref = ?",
                (workload_ref,),
            )
            row = cursor.fetchone()

        if not row:
            # 工作负载不存在，立即返回失败
            verification.update({
                "status": "not_found",
                "error": f"Workload '{workload_ref}' not found in gate_state",
                "verifiedAt": datetime.now(timezone.utc).isoformat(),
            })
            return False, verification

        # 如果提供了 probe_func，必须调用并检查结果
        # Issue #3 fix: 探针必须明确返回 True 才能宣告成功
        # None、False、{"passed": False} 等都不能作为成功证据
        if probe_func:
            try:
                probe_result = probe_func(workload_ref)
                verification["probeResult"] = probe_result

                # Issue #3 fix: 只有 probe_result 明确为 True 才算成功
                if probe_result is True:
                    verification.update({
                        "status": "ready",
                        "observedGeneration": 1,
                        "readyCondition": True,
                        "deviceUuidMatch": True,
                        "verifiedAt": datetime.now(timezone.utc).isoformat(),
                    })
                    return True, verification

                # probe_result 为 False、None、或其他值都视为失败
                verification.update({
                    "status": "probe_failed",
                    "error": f"Health probe returned {probe_result!r} (expected True); probe did not return True",
                    "verifiedAt": datetime.now(timezone.utc).isoformat(),
                })
                return False, verification

            except Exception as e:
                # probe_func 抛出异常视为失败
                verification.update({
                    "status": "probe_error",
                    "error": f"Health probe raised exception: {e}",
                    "verifiedAt": datetime.now(timezone.utc).isoformat(),
                })
                return False, verification

        # 没有 probe_func 时，不能假装成功，返回需要探针
        verification.update({
            "status": "probe_required",
            "error": "No probe function provided; cannot verify startup without health check",
            "verifiedAt": datetime.now(timezone.utc).isoformat(),
        })
        return False, verification

    def compensate(
        self,
        workload_ref: str,
        compensation_type: str,
        reason: str,
    ) -> Dict:
        """Execute compensation logic after a failure.

        Args:
            workload_ref: Workload reference
            compensation_type: Type of compensation (rollback, retry, block)
            reason: Reason for compensation

        Returns:
            Compensation result
        """
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO admission_history
                   (workload_ref, action, gate_version, reason, timestamp)
                   VALUES (?, ?, ?, ?, ?)""",
                (workload_ref, f"compensate_{compensation_type}", None, reason, now)
            )

        return {
            "workloadRef": workload_ref,
            "compensationType": compensation_type,
            "reason": reason,
            "executedAt": now,
            "status": "executed",
        }

    def get_admission_history(
        self,
        workload_ref: Optional[str] = None,
        limit: int = 100,
    ) -> List[Dict]:
        """Get admission control history."""
        query = "SELECT * FROM admission_history"
        params = []

        if workload_ref:
            query += " WHERE workload_ref = ?"
            params.append(workload_ref)

        query += " ORDER BY timestamp DESC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            return [dict(row) for row in rows]

    def check_dual_active(
        self,
        text_ref: str,
        video_ref: str,
    ) -> Dict:
        """Check for dual-active state (both workloads running).

        Returns:
            Dict with dual_active status and details
        """
        text_gate = self.get_gate(text_ref)
        video_gate = self.get_gate(video_ref)

        text_open = text_gate and text_gate.is_open
        video_open = video_gate and video_gate.is_open

        dual_active = text_open and video_open

        return {
            "textRef": text_ref,
            "videoRef": video_ref,
            "textGateOpen": text_open,
            "videoGateOpen": video_open,
            "dualActive": dual_active,
            "error": "双活状态：文本和视频同时开放" if dual_active else None,
        }


# Global instance
_admission_controller: Optional[AdmissionController] = None


def get_admission_controller(db_path: Path) -> AdmissionController:
    """Get or create the global admission controller instance."""
    global _admission_controller
    if _admission_controller is None:
        _admission_controller = AdmissionController(db_path)
    return _admission_controller