"""Memory profiling and training-inference comparison for TrainInfer v2.0.

Implements VRAM profiling, memory usage tracking, and training-inference
comparison experiments for optimization and validation.
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional


class MemoryProfiler:
    """Manages memory profiling and training-inference comparison."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Memory profiles
            conn.execute("""
                CREATE TABLE IF NOT EXISTS memory_profiles (
                    profile_id TEXT PRIMARY KEY,
                    experiment_id TEXT NOT NULL,
                    workload_type TEXT NOT NULL,
                    model_name TEXT NOT NULL,
                    device_model TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    vram_allocated_mb REAL,
                    vram_reserved_mb REAL,
                    vram_peak_mb REAL,
                    cpu_memory_mb REAL,
                    gpu_utilization REAL,
                    batch_size INTEGER,
                    sequence_length INTEGER,
                    metadata TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Comparison experiments
            conn.execute("""
                CREATE TABLE IF NOT EXISTS comparison_experiments (
                    experiment_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    description TEXT,
                    training_profile_id TEXT,
                    inference_profile_id TEXT,
                    status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    config TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Optimization recommendations
            conn.execute("""
                CREATE TABLE IF NOT EXISTS optimization_recommendations (
                    recommendation_id TEXT PRIMARY KEY,
                    experiment_id TEXT NOT NULL,
                    category TEXT NOT NULL,
                    priority TEXT NOT NULL,
                    title TEXT NOT NULL,
                    description TEXT NOT NULL,
                    expected_improvement TEXT,
                    implementation_notes TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Memory time series
            conn.execute("""
                CREATE TABLE IF NOT EXISTS memory_samples (
                    sample_id TEXT PRIMARY KEY,
                    profile_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    vram_mb REAL NOT NULL,
                    cpu_mb REAL,
                    gpu_util REAL,
                    allocated_bytes INTEGER,
                    reserved_bytes INTEGER
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_memory_profiles_experiment
                ON memory_profiles(experiment_id, workload_type)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_memory_samples_profile
                ON memory_samples(profile_id, timestamp)
            """)

    def create_experiment(
        self,
        experiment_id: str,
        name: str,
        description: Optional[str] = None,
        config: Optional[Dict] = None,
    ) -> Dict:
        """Create a comparison experiment."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO comparison_experiments
                   (experiment_id, name, description, status, started_at, config, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (experiment_id, name, description, "running", now,
                 json.dumps(config) if config else None, now)
            )

        return {
            "experimentId": experiment_id,
            "name": name,
            "status": "running",
            "startedAt": now,
        }

    def record_memory_profile(
        self,
        profile_id: str,
        experiment_id: str,
        workload_type: str,
        model_name: str,
        device_model: str,
        vram_allocated_mb: Optional[float] = None,
        vram_reserved_mb: Optional[float] = None,
        vram_peak_mb: Optional[float] = None,
        cpu_memory_mb: Optional[float] = None,
        gpu_utilization: Optional[float] = None,
        batch_size: Optional[int] = None,
        sequence_length: Optional[int] = None,
        metadata: Optional[Dict] = None,
    ) -> Dict:
        """Record a memory profile."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO memory_profiles
                   (profile_id, experiment_id, workload_type, model_name,
                    device_model, timestamp, vram_allocated_mb, vram_reserved_mb,
                    vram_peak_mb, cpu_memory_mb, gpu_utilization, batch_size,
                    sequence_length, metadata, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (profile_id, experiment_id, workload_type, model_name,
                 device_model, now, vram_allocated_mb, vram_reserved_mb,
                 vram_peak_mb, cpu_memory_mb, gpu_utilization, batch_size,
                 sequence_length, json.dumps(metadata) if metadata else None, now)
            )

            # Link to experiment
            if workload_type == "training":
                conn.execute(
                    """UPDATE comparison_experiments
                       SET training_profile_id = ?
                       WHERE experiment_id = ?""",
                    (profile_id, experiment_id)
                )
            elif workload_type == "inference":
                conn.execute(
                    """UPDATE comparison_experiments
                       SET inference_profile_id = ?
                       WHERE experiment_id = ?""",
                    (profile_id, experiment_id)
                )

        return {
            "profileId": profile_id,
            "experimentId": experiment_id,
            "workloadType": workload_type,
        }

    def record_memory_sample(
        self,
        sample_id: str,
        profile_id: str,
        vram_mb: float,
        cpu_mb: Optional[float] = None,
        gpu_util: Optional[float] = None,
        allocated_bytes: Optional[int] = None,
        reserved_bytes: Optional[int] = None,
    ) -> Dict:
        """Record a memory time series sample."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO memory_samples
                   (sample_id, profile_id, timestamp, vram_mb, cpu_mb,
                    gpu_util, allocated_bytes, reserved_bytes)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (sample_id, profile_id, now, vram_mb, cpu_mb,
                 gpu_util, allocated_bytes, reserved_bytes)
            )

        return {
            "sampleId": sample_id,
            "profileId": profile_id,
        }

    def compare_workloads(
        self,
        experiment_id: str,
    ) -> Dict:
        """Compare training vs inference memory usage."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Get experiment
            cursor = conn.execute(
                "SELECT * FROM comparison_experiments WHERE experiment_id = ?",
                (experiment_id,)
            )
            exp_row = cursor.fetchone()

            if not exp_row:
                return {
                    "error": "Experiment not found",
                }

            experiment = dict(exp_row)

            # Get profiles
            cursor = conn.execute(
                """SELECT * FROM memory_profiles
                   WHERE experiment_id = ?
                   ORDER BY workload_type""",
                (experiment_id,)
            )
            profile_rows = cursor.fetchall()

            profiles = {}
            for row in profile_rows:
                profile = dict(row)
                if profile.get("metadata"):
                    profile["metadata"] = json.loads(profile["metadata"])
                profiles[profile["workload_type"]] = profile

            training = profiles.get("training")
            inference = profiles.get("inference")

            if not training or not inference:
                return {
                    "experimentId": experiment_id,
                    "error": "Missing training or inference profile",
                }

            # Calculate comparison
            comparison = {
                "experimentId": experiment_id,
                "training": {
                    "vramPeakMb": training["vram_peak_mb"],
                    "vramAllocatedMb": training["vram_allocated_mb"],
                    "gpuUtilization": training["gpu_utilization"],
                    "batchSize": training["batch_size"],
                },
                "inference": {
                    "vramPeakMb": inference["vram_peak_mb"],
                    "vramAllocatedMb": inference["vram_allocated_mb"],
                    "gpuUtilization": inference["gpu_utilization"],
                    "batchSize": inference["batch_size"],
                },
            }

            # Calculate differences
            if training["vram_peak_mb"] and inference["vram_peak_mb"]:
                vram_diff = training["vram_peak_mb"] - inference["vram_peak_mb"]
                vram_ratio = training["vram_peak_mb"] / inference["vram_peak_mb"]
                comparison["differences"] = {
                    "vramPeakDiffMb": vram_diff,
                    "vramPeakRatio": vram_ratio,
                    "trainingUsesMoreVram": vram_diff > 0,
                }

            # Generate recommendations
            recommendations = self._generate_recommendations(comparison)
            comparison["recommendations"] = recommendations

        return comparison

    def _generate_recommendations(self, comparison: Dict) -> List[Dict]:
        """Generate optimization recommendations based on comparison."""
        recommendations = []

        training = comparison.get("training", {})
        inference = comparison.get("inference", {})
        differences = comparison.get("differences", {})

        # VRAM optimization
        if differences.get("vramPeakRatio", 1.0) > 2.0:
            recommendations.append({
                "category": "memory",
                "priority": "high",
                "title": "Reduce training VRAM usage",
                "description": "Training uses more than 2x VRAM compared to inference. "
                              "Consider gradient checkpointing or mixed precision training.",
                "expectedImprovement": "30-50% VRAM reduction",
            })

        # Batch size optimization
        if training.get("batchSize") and inference.get("batchSize"):
            if training["batchSize"] < inference["batchSize"]:
                recommendations.append({
                    "category": "performance",
                    "priority": "medium",
                    "title": "Increase training batch size",
                    "description": "Training batch size is smaller than inference. "
                                  "If VRAM allows, increase batch size for better GPU utilization.",
                    "expectedImprovement": "10-20% throughput improvement",
                })

        # GPU utilization
        if training.get("gpuUtilization") and training["gpuUtilization"] < 0.7:
            recommendations.append({
                "category": "performance",
                "priority": "medium",
                "title": "Improve GPU utilization during training",
                "description": "GPU utilization is below 70%. Consider optimizing data loading "
                              "or increasing model complexity.",
                "expectedImprovement": "15-25% faster training",
            })

        return recommendations

    def get_memory_time_series(
        self,
        profile_id: str,
        limit: int = 1000,
    ) -> List[Dict]:
        """Get memory usage time series for a profile."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM memory_samples
                   WHERE profile_id = ?
                   ORDER BY timestamp""",
                (profile_id,)
            )
            rows = cursor.fetchall()

            samples = []
            for row in rows:
                samples.append(dict(row))

            return samples[:limit]

    def list_experiments(self, limit: int = 50) -> List[Dict]:
        """List comparison experiments."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM comparison_experiments
                   ORDER BY created_at DESC LIMIT ?""",
                (limit,)
            )
            rows = cursor.fetchall()

            experiments = []
            for row in rows:
                experiment = dict(row)
                if experiment.get("config"):
                    experiment["config"] = json.loads(experiment["config"])
                experiments.append(experiment)

            return experiments

    def get_experiment(self, experiment_id: str) -> Optional[Dict]:
        """Get a comparison experiment."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM comparison_experiments WHERE experiment_id = ?",
                (experiment_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            experiment = dict(row)
            if experiment.get("config"):
                experiment["config"] = json.loads(experiment["config"])

            return experiment

    def complete_experiment(self, experiment_id: str) -> Dict:
        """Complete a comparison experiment."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """UPDATE comparison_experiments
                   SET status = 'completed', completed_at = ?
                   WHERE experiment_id = ?""",
                (now, experiment_id)
            )

        return {
            "experimentId": experiment_id,
            "status": "completed",
            "completedAt": now,
        }


# Global instance
_memory_profiler: Optional[MemoryProfiler] = None


def get_memory_profiler(db_path: Path) -> MemoryProfiler:
    """Get or create the global memory profiler instance."""
    global _memory_profiler
    if _memory_profiler is None:
        _memory_profiler = MemoryProfiler(db_path)
    return _memory_profiler