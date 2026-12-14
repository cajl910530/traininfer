#!/usr/bin/env python3
"""Video Workflow Manager for TrainInfer v2.1.

Implements video workflow management as described in SOLUTION.md section 5.
Manages video generation jobs with deadline-based admission control.
"""

import hashlib
import json
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple


class JobStatus(str, Enum):
    """Video job status."""

    QUEUED = "queued"
    RESERVED = "reserved"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    DEFERRED = "deferred"  # Deferred to next window


class WorkflowClass(str, Enum):
    """Workflow classes for different video generation types."""

    STANDARD = "standard"
    HIGH_QUALITY = "high_quality"
    FAST_PREVIEW = "fast_preview"
    CUSTOM = "custom"


@dataclass
class WorkflowSpec:
    """Video workflow specification."""

    workflow_id: str
    workflow_hash: str
    name: str
    description: str
    workflow_class: WorkflowClass

    # Resource requirements
    estimated_duration_seconds: int
    required_vram_mb: int
    required_gpu_model: Optional[str]

    # Quality parameters
    resolution: str  # e.g., "1920x1080"
    frame_count: int
    fps: int
    sampling_steps: int

    # Model information
    model_digest: Optional[str]
    plugin_versions: Dict[str, str]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "workflowId": self.workflow_id,
            "workflowHash": self.workflow_hash,
            "name": self.name,
            "description": self.description,
            "workflowClass": self.workflow_class.value,
            "estimatedDurationSeconds": self.estimated_duration_seconds,
            "requiredVramMb": self.required_vram_mb,
            "requiredGpuModel": self.required_gpu_model,
            "resolution": self.resolution,
            "frameCount": self.frame_count,
            "fps": self.fps,
            "samplingSteps": self.sampling_steps,
            "modelDigest": self.model_digest,
            "pluginVersions": self.plugin_versions,
        }

    def compute_hash(self) -> str:
        """Compute hash of workflow specification."""
        content = json.dumps(self.to_dict(), sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()


@dataclass
class VideoJob:
    """Video generation job."""

    job_id: str
    tenant_id: str
    workflow_spec: WorkflowSpec

    # Timing
    submitted_at: str
    deadline: str  # Latest completion time
    reserved_until: Optional[str] = None  # Resource reservation expiry
    started_at: Optional[str] = None
    finished_at: Optional[str] = None

    # Status
    status: JobStatus = JobStatus.QUEUED
    allow_defer: bool = True  # Whether job can be deferred to next window

    # Priority and scheduling
    priority: int = 0  # Higher number = higher priority
    queue_position: Optional[int] = None

    # Output
    output_ref: Optional[str] = None  # Reference to generated video
    output_hash: Optional[str] = None
    quality_score: Optional[float] = None

    # Metrics
    actual_duration_seconds: Optional[float] = None
    vram_peak_mb: Optional[int] = None
    error_message: Optional[str] = None

    # Probe flag
    is_probe: bool = False  # Whether this is a test/probe job

    def to_dict(self) -> Dict[str, Any]:
        return {
            "jobId": self.job_id,
            "tenantId": self.tenant_id,
            "workflowSpec": self.workflow_spec.to_dict(),
            "submittedAt": self.submitted_at,
            "deadline": self.deadline,
            "reservedUntil": self.reserved_until,
            "startedAt": self.started_at,
            "finishedAt": self.finished_at,
            "status": self.status.value,
            "allowDefer": self.allow_defer,
            "priority": self.priority,
            "queuePosition": self.queue_position,
            "outputRef": self.output_ref,
            "outputHash": self.output_hash,
            "qualityScore": self.quality_score,
            "actualDurationSeconds": self.actual_duration_seconds,
            "vramPeakMb": self.vram_peak_mb,
            "errorMessage": self.error_message,
            "isProbe": self.is_probe,
        }

    def compute_idempotency_key(self) -> str:
        """Compute idempotency key for tenant+job combination."""
        content = f"{self.tenant_id}:{self.workflow_spec.workflow_hash}:{self.submitted_at}"
        return hashlib.sha256(content.encode()).hexdigest()[:16]


@dataclass
class AdmissionDecision:
    """Admission decision for a video job."""

    job_id: str
    admitted: bool
    reason: Optional[str] = None

    # Reservation details
    reserved_seconds: Optional[int] = None
    reserved_until: Optional[str] = None

    # Queue information
    queue_state: Optional[str] = None
    estimated_wait_seconds: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "jobId": self.job_id,
            "admitted": self.admitted,
            "reason": self.reason,
            "reservedSeconds": self.reserved_seconds,
            "reservedUntil": self.reserved_until,
            "queueState": self.queue_state,
            "estimatedWaitSeconds": self.estimated_wait_seconds,
        }


class VideoWorkflowManager:
    """Manages video generation workflows and jobs."""

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "video_workflow.db")
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Workflow specifications
            conn.execute("""
                CREATE TABLE IF NOT EXISTS workflow_specs (
                    workflow_id TEXT PRIMARY KEY,
                    workflow_hash TEXT UNIQUE NOT NULL,
                    spec_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            # Video jobs
            conn.execute("""
                CREATE TABLE IF NOT EXISTS video_jobs (
                    job_id TEXT PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    workflow_id TEXT NOT NULL,
                    idempotency_key TEXT UNIQUE NOT NULL,
                    submitted_at TEXT NOT NULL,
                    deadline TEXT NOT NULL,
                    reserved_until TEXT,
                    started_at TEXT,
                    finished_at TEXT,
                    status TEXT NOT NULL,
                    allow_defer INTEGER NOT NULL DEFAULT 1,
                    priority INTEGER NOT NULL DEFAULT 0,
                    queue_position INTEGER,
                    output_ref TEXT,
                    output_hash TEXT,
                    quality_score REAL,
                    actual_duration_seconds REAL,
                    vram_peak_mb INTEGER,
                    error_message TEXT,
                    is_probe INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (workflow_id) REFERENCES workflow_specs (workflow_id)
                )
            """)

            # Admission decisions log
            conn.execute("""
                CREATE TABLE IF NOT EXISTS admission_decisions (
                    decision_id TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL,
                    decision_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (job_id) REFERENCES video_jobs (job_id)
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_jobs_tenant_status
                ON video_jobs (tenant_id, status)
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_jobs_deadline
                ON video_jobs (deadline, status)
            """)

            conn.commit()

    def register_workflow(self, workflow_spec: WorkflowSpec) -> bool:
        """Register a workflow specification."""
        workflow_hash = workflow_spec.compute_hash()
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO workflow_specs
                    (workflow_id, workflow_hash, spec_json, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (
                        workflow_spec.workflow_id,
                        workflow_hash,
                        json.dumps(workflow_spec.to_dict()),
                        now,
                    ),
                )
                conn.commit()
                return True
            except sqlite3.IntegrityError:
                # Workflow already exists with same hash
                return False

    def get_workflow(self, workflow_id: str) -> Optional[WorkflowSpec]:
        """Get workflow specification by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT spec_json FROM workflow_specs WHERE workflow_id = ?",
                (workflow_id,),
            )

            row = cursor.fetchone()
            if row:
                spec_dict = json.loads(row["spec_json"])
                return WorkflowSpec(
                    workflow_id=spec_dict["workflowId"],
                    workflow_hash=spec_dict["workflowHash"],
                    name=spec_dict["name"],
                    description=spec_dict["description"],
                    workflow_class=WorkflowClass(spec_dict["workflowClass"]),
                    estimated_duration_seconds=spec_dict["estimatedDurationSeconds"],
                    required_vram_mb=spec_dict["requiredVramMb"],
                    required_gpu_model=spec_dict["requiredGpuModel"],
                    resolution=spec_dict["resolution"],
                    frame_count=spec_dict["frameCount"],
                    fps=spec_dict["fps"],
                    sampling_steps=spec_dict["samplingSteps"],
                    model_digest=spec_dict["modelDigest"],
                    plugin_versions=spec_dict["pluginVersions"],
                )
            return None

    def submit_job(
        self,
        tenant_id: str,
        workflow_id: str,
        deadline: str,
        allow_defer: bool = True,
        priority: int = 0,
        is_probe: bool = False,
    ) -> Tuple[Optional[VideoJob], Optional[AdmissionDecision]]:
        """Submit a video generation job."""
        # Get workflow specification
        workflow_spec = self.get_workflow(workflow_id)
        if not workflow_spec:
            return None, AdmissionDecision(
                job_id="",
                admitted=False,
                reason="WORKFLOW_NOT_FOUND",
            )

        # Generate job ID and idempotency key
        job_id = f"job-{uuid.uuid4().hex[:12]}"
        submitted_at = datetime.utcnow().isoformat() + "Z"

        # Create temporary job for idempotency key calculation
        temp_job = VideoJob(
            job_id=job_id,
            tenant_id=tenant_id,
            workflow_spec=workflow_spec,
            submitted_at=submitted_at,
            deadline=deadline,
            allow_defer=allow_defer,
            priority=priority,
            is_probe=is_probe,
        )

        idempotency_key = temp_job.compute_idempotency_key()

        # Check for existing job with same idempotency key
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT job_id FROM video_jobs WHERE idempotency_key = ?",
                (idempotency_key,),
            )

            existing = cursor.fetchone()
            if existing:
                # Return existing job
                existing_job = self.get_job(existing["job_id"])
                return existing_job, AdmissionDecision(
                    job_id=existing["job_id"],
                    admitted=True,
                    reason="DUPLICATE_REQUEST",
                )

        # Make admission decision
        admission_decision = self._make_admission_decision(
            tenant_id, workflow_spec, deadline, allow_defer
        )

        if not admission_decision.admitted:
            return None, admission_decision

        # Create and save job
        job = VideoJob(
            job_id=job_id,
            tenant_id=tenant_id,
            workflow_spec=workflow_spec,
            submitted_at=submitted_at,
            deadline=deadline,
            reserved_until=admission_decision.reserved_until,
            status=JobStatus.RESERVED if admission_decision.reserved_seconds else JobStatus.QUEUED,
            allow_defer=allow_defer,
            priority=priority,
            is_probe=is_probe,
        )

        self._save_job(job)

        # Log admission decision
        self._log_admission_decision(job_id, admission_decision)

        return job, admission_decision

    def _make_admission_decision(
        self,
        tenant_id: str,
        workflow_spec: WorkflowSpec,
        deadline: str,
        allow_defer: bool,
    ) -> AdmissionDecision:
        """Make admission decision for a job."""
        # This is a simplified implementation
        # In practice, would consider:
        # - Current queue length
        # - Resource availability
        # - Deadline feasibility
        # - Priority

        # For now, always admit but with reservation if possible
        estimated_duration = workflow_spec.estimated_duration_seconds

        # Calculate if we can complete before deadline
        # Normalize deadline to naive UTC (strip any tz info) to match datetime.utcnow()
        now = datetime.utcnow()
        deadline_dt = datetime.fromisoformat(deadline.replace("Z", "+00:00"))
        if deadline_dt.tzinfo is not None:
            deadline_dt = deadline_dt.astimezone(timezone.utc).replace(tzinfo=None)
        time_available = (deadline_dt - now).total_seconds()

        if time_available >= estimated_duration:
            # Can complete in time
            reserved_until = (now + timedelta(seconds=estimated_duration)).isoformat() + "Z"
            return AdmissionDecision(
                job_id="",  # Will be filled by caller
                admitted=True,
                reserved_seconds=estimated_duration,
                reserved_until=reserved_until,
                queue_state="reserved",
            )
        elif allow_defer:
            # Defer to next window
            return AdmissionDecision(
                job_id="",
                admitted=True,
                queue_state="deferred",
                estimated_wait_seconds=int(time_available),
            )
        else:
            # Cannot admit
            return AdmissionDecision(
                job_id="",
                admitted=False,
                reason="DEADLINE_INFEASIBLE",
                estimated_wait_seconds=int(time_available),
            )

    def _save_job(self, job: VideoJob):
        """Save job to database."""
        idempotency_key = job.compute_idempotency_key()
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO video_jobs
                (job_id, tenant_id, workflow_id, idempotency_key, submitted_at,
                 deadline, reserved_until, started_at, finished_at, status,
                 allow_defer, priority, queue_position, output_ref, output_hash,
                 quality_score, actual_duration_seconds, vram_peak_mb,
                 error_message, is_probe, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job.job_id,
                    job.tenant_id,
                    job.workflow_spec.workflow_id,
                    idempotency_key,
                    job.submitted_at,
                    job.deadline,
                    job.reserved_until,
                    job.started_at,
                    job.finished_at,
                    job.status.value,
                    1 if job.allow_defer else 0,
                    job.priority,
                    job.queue_position,
                    job.output_ref,
                    job.output_hash,
                    job.quality_score,
                    job.actual_duration_seconds,
                    job.vram_peak_mb,
                    job.error_message,
                    1 if job.is_probe else 0,
                    now,
                ),
            )
            conn.commit()

    def get_job(self, job_id: str) -> Optional[VideoJob]:
        """Get job by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                """
                SELECT vj.*, ws.spec_json
                FROM video_jobs vj
                JOIN workflow_specs ws ON vj.workflow_id = ws.workflow_id
                WHERE vj.job_id = ?
                """,
                (job_id,),
            )

            row = cursor.fetchone()
            if row:
                spec_dict = json.loads(row["spec_json"])
                workflow_spec = WorkflowSpec(
                    workflow_id=spec_dict["workflowId"],
                    workflow_hash=spec_dict["workflowHash"],
                    name=spec_dict["name"],
                    description=spec_dict["description"],
                    workflow_class=WorkflowClass(spec_dict["workflowClass"]),
                    estimated_duration_seconds=spec_dict["estimatedDurationSeconds"],
                    required_vram_mb=spec_dict["requiredVramMb"],
                    required_gpu_model=spec_dict["requiredGpuModel"],
                    resolution=spec_dict["resolution"],
                    frame_count=spec_dict["frameCount"],
                    fps=spec_dict["fps"],
                    sampling_steps=spec_dict["samplingSteps"],
                    model_digest=spec_dict["modelDigest"],
                    plugin_versions=spec_dict["pluginVersions"],
                )

                return VideoJob(
                    job_id=row["job_id"],
                    tenant_id=row["tenant_id"],
                    workflow_spec=workflow_spec,
                    submitted_at=row["submitted_at"],
                    deadline=row["deadline"],
                    reserved_until=row["reserved_until"],
                    started_at=row["started_at"],
                    finished_at=row["finished_at"],
                    status=JobStatus(row["status"]),
                    allow_defer=bool(row["allow_defer"]),
                    priority=row["priority"],
                    queue_position=row["queue_position"],
                    output_ref=row["output_ref"],
                    output_hash=row["output_hash"],
                    quality_score=row["quality_score"],
                    actual_duration_seconds=row["actual_duration_seconds"],
                    vram_peak_mb=row["vram_peak_mb"],
                    error_message=row["error_message"],
                    is_probe=bool(row["is_probe"]),
                )
            return None

    def get_jobs(
        self,
        tenant_id: Optional[str] = None,
        status: Optional[JobStatus] = None,
        limit: int = 100,
    ) -> List[VideoJob]:
        """Get jobs with optional filters."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = """
                SELECT vj.*, ws.spec_json
                FROM video_jobs vj
                JOIN workflow_specs ws ON vj.workflow_id = ws.workflow_id
                WHERE 1=1
            """
            params = []

            if tenant_id:
                query += " AND vj.tenant_id = ?"
                params.append(tenant_id)

            if status:
                query += " AND vj.status = ?"
                params.append(status.value)

            query += " ORDER BY vj.submitted_at DESC LIMIT ?"
            params.append(limit)

            cursor = conn.execute(query, params)
            jobs = []

            for row in cursor.fetchall():
                spec_dict = json.loads(row["spec_json"])
                workflow_spec = WorkflowSpec(
                    workflow_id=spec_dict["workflowId"],
                    workflow_hash=spec_dict["workflowHash"],
                    name=spec_dict["name"],
                    description=spec_dict["description"],
                    workflow_class=WorkflowClass(spec_dict["workflowClass"]),
                    estimated_duration_seconds=spec_dict["estimatedDurationSeconds"],
                    required_vram_mb=spec_dict["requiredVramMb"],
                    required_gpu_model=spec_dict["requiredGpuModel"],
                    resolution=spec_dict["resolution"],
                    frame_count=spec_dict["frameCount"],
                    fps=spec_dict["fps"],
                    sampling_steps=spec_dict["samplingSteps"],
                    model_digest=spec_dict["modelDigest"],
                    plugin_versions=spec_dict["pluginVersions"],
                )

                jobs.append(
                    VideoJob(
                        job_id=row["job_id"],
                        tenant_id=row["tenant_id"],
                        workflow_spec=workflow_spec,
                        submitted_at=row["submitted_at"],
                        deadline=row["deadline"],
                        reserved_until=row["reserved_until"],
                        started_at=row["started_at"],
                        finished_at=row["finished_at"],
                        status=JobStatus(row["status"]),
                        allow_defer=bool(row["allow_defer"]),
                        priority=row["priority"],
                        queue_position=row["queue_position"],
                        output_ref=row["output_ref"],
                        output_hash=row["output_hash"],
                        quality_score=row["quality_score"],
                        actual_duration_seconds=row["actual_duration_seconds"],
                        vram_peak_mb=row["vram_peak_mb"],
                        error_message=row["error_message"],
                        is_probe=bool(row["is_probe"]),
                    )
                )

            return jobs

    def update_job_status(
        self,
        job_id: str,
        status: JobStatus,
        output_ref: Optional[str] = None,
        output_hash: Optional[str] = None,
        quality_score: Optional[float] = None,
        actual_duration_seconds: Optional[float] = None,
        vram_peak_mb: Optional[int] = None,
        error_message: Optional[str] = None,
    ) -> bool:
        """Update job status and results."""
        with sqlite3.connect(self.db_path) as conn:
            if status == JobStatus.RUNNING:
                conn.execute(
                    """
                    UPDATE video_jobs
                    SET status = ?, started_at = ?
                    WHERE job_id = ?
                    """,
                    (status.value, datetime.utcnow().isoformat() + "Z", job_id),
                )
            elif status in [JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED]:
                conn.execute(
                    """
                    UPDATE video_jobs
                    SET status = ?, finished_at = ?, output_ref = ?, output_hash = ?,
                        quality_score = ?, actual_duration_seconds = ?, vram_peak_mb = ?,
                        error_message = ?
                    WHERE job_id = ?
                    """,
                    (
                        status.value,
                        datetime.utcnow().isoformat() + "Z",
                        output_ref,
                        output_hash,
                        quality_score,
                        actual_duration_seconds,
                        vram_peak_mb,
                        error_message,
                        job_id,
                    ),
                )
            else:
                conn.execute(
                    "UPDATE video_jobs SET status = ? WHERE job_id = ?",
                    (status.value, job_id),
                )

            conn.commit()
            return True

    def _log_admission_decision(self, job_id: str, decision: AdmissionDecision):
        """Log admission decision."""
        decision_id = f"decision-{uuid.uuid4().hex[:12]}"
        now = datetime.utcnow().isoformat() + "Z"

        # Update job_id in decision
        decision.job_id = job_id

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO admission_decisions
                (decision_id, job_id, decision_json, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (decision_id, job_id, json.dumps(decision.to_dict()), now),
            )
            conn.commit()

    def get_queue_stats(self) -> Dict[str, Any]:
        """Get queue statistics."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Count by status
            cursor = conn.execute(
                """
                SELECT status, COUNT(*) as count
                FROM video_jobs
                GROUP BY status
                """
            )

            status_counts = {row["status"]: row["count"] for row in cursor.fetchall()}

            # Calculate average wait time for queued jobs
            cursor = conn.execute(
                """
                SELECT AVG(
                    (julianday('now') - julianday(submitted_at)) * 24 * 60 * 60
                ) as avg_wait_seconds
                FROM video_jobs
                WHERE status = 'queued'
                """
            )

            row = cursor.fetchone()
            avg_wait_seconds = row["avg_wait_seconds"] or 0

            return {
                "statusCounts": status_counts,
                "totalJobs": sum(status_counts.values()),
                "averageWaitSeconds": avg_wait_seconds,
            }


# Global singleton
_manager: Optional[VideoWorkflowManager] = None


def get_video_workflow_manager(db_path: Optional[str] = None) -> VideoWorkflowManager:
    """Get or create the global VideoWorkflowManager instance."""
    global _manager
    if _manager is None:
        _manager = VideoWorkflowManager(db_path)
    return _manager