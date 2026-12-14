"""GRPO trajectory tracking and version consistency for TrainInfer v2.0.

Implements GRPO training trajectory recording, model version tracking,
consistency validation, and inference-training alignment.
"""

import hashlib
import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional


class GRPOTrajectory:
    """Manages GRPO training trajectory and version consistency."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # GRPO training runs
            conn.execute("""
                CREATE TABLE IF NOT EXISTS grpo_runs (
                    run_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    model_name TEXT NOT NULL,
                    base_model_version TEXT,
                    training_version TEXT,
                    status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    total_steps INTEGER,
                    current_step INTEGER DEFAULT 0,
                    config TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Trajectory steps
            conn.execute("""
                CREATE TABLE IF NOT EXISTS trajectory_steps (
                    step_id TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    step INTEGER NOT NULL,
                    timestamp TEXT NOT NULL,
                    loss REAL,
                    reward REAL,
                    entropy REAL,
                    kl_divergence REAL,
                    gradient_norm REAL,
                    learning_rate REAL,
                    batch_size INTEGER,
                    generation_stats TEXT,
                    metadata TEXT
                )
            """)

            # Model versions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS model_versions (
                    version_id TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    step INTEGER,
                    model_path TEXT NOT NULL,
                    model_hash TEXT NOT NULL,
                    base_model_version TEXT,
                    training_version TEXT,
                    lora_config TEXT,
                    merged BOOLEAN DEFAULT 0,
                    created_at TEXT NOT NULL
                )
            """)

            # Version consistency checks
            conn.execute("""
                CREATE TABLE IF NOT EXISTS consistency_checks (
                    check_id TEXT PRIMARY KEY,
                    version_id TEXT NOT NULL,
                    check_type TEXT NOT NULL,
                    consistent BOOLEAN NOT NULL,
                    details TEXT,
                    checked_at TEXT NOT NULL
                )
            """)

            # Inference-training alignment
            conn.execute("""
                CREATE TABLE IF NOT EXISTS alignment_records (
                    alignment_id TEXT PRIMARY KEY,
                    inference_version TEXT NOT NULL,
                    training_version TEXT NOT NULL,
                    aligned BOOLEAN NOT NULL,
                    drift_score REAL,
                    alignment_details TEXT,
                    checked_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_trajectory_steps_run
                ON trajectory_steps(run_id, step)
            """)

            # P5-3: per-step version triple (sampling / training / inference).
            # 旧库没有这几列，按需补齐，避免升级后静默丢证据。
            existing = {
                row[1]
                for row in conn.execute("PRAGMA table_info(trajectory_steps)").fetchall()
            }
            for column, decl in (
                ("sampling_version", "TEXT"),
                ("training_version", "TEXT"),
                ("inference_version", "TEXT"),
                ("version_consistent", "INTEGER"),
                ("weight_sync_seconds", "REAL"),
            ):
                if column not in existing:
                    conn.execute(f"ALTER TABLE trajectory_steps ADD COLUMN {column} {decl}")
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_model_versions_run
                ON model_versions(run_id, step)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_alignment_records
                ON alignment_records(inference_version, training_version)
            """)

    def create_run(
        self,
        run_id: str,
        session_id: str,
        model_name: str,
        base_model_version: Optional[str] = None,
        training_version: Optional[str] = None,
        total_steps: Optional[int] = None,
        config: Optional[Dict] = None,
    ) -> Dict:
        """Create a GRPO training run."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO grpo_runs
                   (run_id, session_id, model_name, base_model_version,
                    training_version, status, started_at, total_steps, config, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (run_id, session_id, model_name, base_model_version,
                 training_version, "running", now, total_steps,
                 json.dumps(config) if config else None, now)
            )

        return {
            "runId": run_id,
            "sessionId": session_id,
            "modelName": model_name,
            "status": "running",
            "startedAt": now,
        }

    def record_step(
        self,
        run_id: str,
        step: int,
        loss: Optional[float] = None,
        reward: Optional[float] = None,
        entropy: Optional[float] = None,
        kl_divergence: Optional[float] = None,
        gradient_norm: Optional[float] = None,
        learning_rate: Optional[float] = None,
        batch_size: Optional[int] = None,
        generation_stats: Optional[Dict] = None,
        metadata: Optional[Dict] = None,
        sampling_version: Optional[str] = None,
        training_version: Optional[str] = None,
        inference_version: Optional[str] = None,
        weight_sync_seconds: Optional[float] = None,
    ) -> Dict:
        """Record a training step in the trajectory.

        P5-3: a step may carry the version triple actually used on each side.
        Consistency is only claimed when all three are present; if any is
        missing the verdict is ``None`` (unknown), never ``True``.
        """
        step_id = f"step-{run_id}-{step}"
        now = datetime.now(timezone.utc).isoformat()

        versions = (sampling_version, training_version, inference_version)
        if all(v is None for v in versions):
            version_consistent: Optional[bool] = None
        elif any(v is None for v in versions):
            version_consistent = None
        else:
            version_consistent = len(set(versions)) == 1

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO trajectory_steps
                   (step_id, run_id, step, timestamp, loss, reward, entropy,
                    kl_divergence, gradient_norm, learning_rate, batch_size,
                    generation_stats, metadata, sampling_version, training_version,
                    inference_version, version_consistent, weight_sync_seconds)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (step_id, run_id, step, now, loss, reward, entropy,
                 kl_divergence, gradient_norm, learning_rate, batch_size,
                 json.dumps(generation_stats) if generation_stats else None,
                 json.dumps(metadata) if metadata else None,
                 sampling_version, training_version, inference_version,
                 None if version_consistent is None else int(version_consistent),
                 weight_sync_seconds)
            )

            # Update current step
            conn.execute(
                "UPDATE grpo_runs SET current_step = ? WHERE run_id = ?",
                (step, run_id)
            )

        return {
            "stepId": step_id,
            "runId": run_id,
            "step": step,
            "samplingVersion": sampling_version,
            "trainingVersion": training_version,
            "inferenceVersion": inference_version,
            "versionConsistent": version_consistent,
        }

    def record_model_version(
        self,
        version_id: str,
        run_id: str,
        model_path: str,
        base_model_version: Optional[str] = None,
        training_version: Optional[str] = None,
        step: Optional[int] = None,
        lora_config: Optional[Dict] = None,
        merged: bool = False,
    ) -> Dict:
        """Record a model version."""
        now = datetime.now(timezone.utc).isoformat()

        # Calculate model hash
        model_hash = self._calculate_model_hash(model_path)

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO model_versions
                   (version_id, run_id, step, model_path, model_hash,
                    base_model_version, training_version, lora_config,
                    merged, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (version_id, run_id, step, model_path, model_hash,
                 base_model_version, training_version,
                 json.dumps(lora_config) if lora_config else None,
                 merged, now)
            )

        return {
            "versionId": version_id,
            "runId": run_id,
            "modelHash": model_hash,
            "merged": merged,
        }

    def _calculate_model_hash(self, model_path: str) -> str:
        """Calculate hash of model files.
        
        Issue #7 fix: 必须根据真实文件内容验证权重，禁止继续使用模型路径字符串生成权重摘要。
        """
        model_dir = Path(model_path)
        
        # 如果路径不存在，返回错误标识
        if not model_dir.exists():
            return "ERROR_PATH_NOT_FOUND"
        
        # 收集所有模型文件（权重文件、配置文件等）
        model_files = []
        if model_dir.is_file():
            model_files.append(model_dir)
        else:
            # 递归收集所有文件
            for file_path in model_dir.rglob("*"):
                if file_path.is_file():
                    model_files.append(file_path)
        
        # 如果没有找到任何文件，返回错误标识
        if not model_files:
            return "ERROR_NO_FILES"
        
        # 按文件名排序以确保哈希稳定
        model_files.sort(key=lambda p: str(p))
        
        # 计算所有文件的 SHA256 哈希
        hasher = hashlib.sha256()
        for file_path in model_files:
            try:
                # 读取文件内容并更新哈希
                with open(file_path, "rb") as f:
                    while chunk := f.read(8192):
                        hasher.update(chunk)
                # 也包含文件名和相对路径，防止文件重命名攻击
                hasher.update(str(file_path.name).encode())
                hasher.update(str(file_path.relative_to(model_dir)).encode())
            except Exception as e:
                # 如果无法读取文件，返回错误标识
                return f"ERROR_READ_FILE:{str(e)[:50]}"
        
        # 返回哈希值的前16位
        return hasher.hexdigest()[:16]

    def check_version_consistency(self, version_id: str) -> Dict:
        """Check consistency of a model version.

        Issue #7 fix: 必须验证当前真实内容与登记时不可变摘要对照。
        如果文件内容被修改，哈希不匹配，返回 consistent=False。
        """
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM model_versions WHERE version_id = ?",
                (version_id,)
            )
            row = cursor.fetchone()

            if not row:
                return {
                    "consistent": False,
                    "error": "Version not found",
                }

            version = dict(row)

            # Consistency checks
            issues = []

            # Check if model path exists
            model_path = Path(version["model_path"])
            if not model_path.exists():
                issues.append("Model path does not exist")
            else:
                # Issue #7 fix: 验证当前文件内容与登记的哈希是否匹配
                current_hash = self._calculate_model_hash(version["model_path"])
                registered_hash = version["model_hash"]

                if current_hash.startswith("ERROR"):
                    issues.append(f"Cannot compute current hash: {current_hash}")
                elif current_hash != registered_hash:
                    issues.append(
                        f"Model content changed: registered hash {registered_hash}, "
                        f"current hash {current_hash}"
                    )

            # Check if LoRA config is valid if not merged
            if not version["merged"] and version.get("lora_config"):
                lora_config = json.loads(version["lora_config"])
                if not lora_config.get("r") or not lora_config.get("alpha"):
                    issues.append("Invalid LoRA config")

            consistent = len(issues) == 0
            now = datetime.now(timezone.utc).isoformat()

            # Record check
            check_id = f"check-{version_id}-{int(time.time())}"
            conn.execute(
                """INSERT INTO consistency_checks
                   (check_id, version_id, check_type, consistent, details, checked_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (check_id, version_id, "basic", consistent,
                 json.dumps(issues) if issues else None, now)
            )

        return {
            "versionId": version_id,
            "consistent": consistent,
            "issues": issues,
        }

    def check_inference_training_alignment(
        self,
        inference_version: str,
        training_version: str,
    ) -> Dict:
        """Check alignment between inference and training versions."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            # Get version info
            cursor = conn.execute(
                "SELECT * FROM model_versions WHERE version_id = ?",
                (inference_version,)
            )
            inference_row = cursor.fetchone()

            cursor = conn.execute(
                "SELECT * FROM model_versions WHERE version_id = ?",
                (training_version,)
            )
            training_row = cursor.fetchone()

            if not inference_row or not training_row:
                return {
                    "aligned": False,
                    "error": "One or both versions not found",
                }

            inference = dict(inference_row)
            training = dict(training_row)

            # Check alignment
            issues = []
            drift_score = 0.0

            # Check if same base model
            if inference["base_model_version"] != training["base_model_version"]:
                issues.append("Different base model versions")
                drift_score += 0.3

            # Check if inference version is from training
            if inference["run_id"] != training["run_id"]:
                issues.append("Inference version not from training run")
                drift_score += 0.4

            # Check if training version is latest
            cursor = conn.execute(
                """SELECT MAX(step) as max_step FROM model_versions
                   WHERE run_id = ?""",
                (training["run_id"],)
            )
            max_step_row = cursor.fetchone()
            max_step = max_step_row["max_step"] if max_step_row else 0

            if training["step"] and training["step"] < max_step:
                issues.append(f"Training version is not latest (step {training['step']} < {max_step})")
                drift_score += 0.3

            aligned = len(issues) == 0
            now = datetime.now(timezone.utc).isoformat()

            # Record alignment
            alignment_id = f"align-{inference_version}-{training_version}-{int(time.time())}"
            conn.execute(
                """INSERT INTO alignment_records
                   (alignment_id, inference_version, training_version,
                    aligned, drift_score, alignment_details, checked_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (alignment_id, inference_version, training_version,
                 aligned, drift_score, json.dumps(issues) if issues else None, now)
            )

        return {
            "inferenceVersion": inference_version,
            "trainingVersion": training_version,
            "aligned": aligned,
            "driftScore": drift_score,
            "issues": issues,
        }

    def get_trajectory(self, run_id: str) -> List[Dict]:
        """Get training trajectory for a run."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM trajectory_steps
                   WHERE run_id = ?
                   ORDER BY step""",
                (run_id,)
            )
            rows = cursor.fetchall()

            trajectory = []
            for row in rows:
                step = dict(row)
                if step.get("generation_stats"):
                    step["generation_stats"] = json.loads(step["generation_stats"])
                if step.get("metadata"):
                    step["metadata"] = json.loads(step["metadata"])
                trajectory.append(step)

            return trajectory

    def version_consistency_report(self, run_id: str) -> Dict:
        """P5-3: per-step sampling / training / inference version audit.

        Numbers come straight from recorded steps. Steps recorded without the
        version triple are counted as ``unknown`` rather than consistent.
        """
        trajectory = self.get_trajectory(run_id)
        if not trajectory:
            return {
                "runId": run_id,
                "status": "no_steps",
                "totalSteps": 0,
                "judgedSteps": 0,
                "consistentSteps": 0,
                "inconsistentSteps": 0,
                "unknownSteps": 0,
                "consistencyRate": None,
                "mismatches": [],
                "note": "没有步骤记录，无法判定版本一致性",
            }

        consistent = 0
        inconsistent = 0
        unknown = 0
        mismatches: List[Dict] = []
        sync_samples: List[float] = []

        for step in trajectory:
            flag = step.get("version_consistent")
            if step.get("weight_sync_seconds") is not None:
                sync_samples.append(float(step["weight_sync_seconds"]))
            if flag == 1:
                consistent += 1
            elif flag == 0:
                inconsistent += 1
                if len(mismatches) < 20:
                    mismatches.append(
                        {
                            "step": step.get("step"),
                            "samplingVersion": step.get("sampling_version"),
                            "trainingVersion": step.get("training_version"),
                            "inferenceVersion": step.get("inference_version"),
                        }
                    )
            else:
                unknown += 1

        total = len(trajectory)
        judged = consistent + inconsistent
        report: Dict[str, Any] = {
            "runId": run_id,
            "status": "ok" if unknown == 0 else "partial_evidence",
            "totalSteps": total,
            "judgedSteps": judged,
            "consistentSteps": consistent,
            "inconsistentSteps": inconsistent,
            "unknownSteps": unknown,
            # 分母只用"判过的步"：把 unknown 混进分母会让"全未知"显示成 0% 一致，
            # 那是在用缺失数据冒充结论。
            "consistencyRate": round(consistent / judged, 4) if judged else None,
            "mismatches": mismatches,
        }
        if sync_samples:
            sync_samples.sort()
            index = max(0, min(len(sync_samples) - 1, int(round(0.95 * (len(sync_samples) - 1)))))
            report["weightSyncP95Seconds"] = round(sync_samples[index], 3)
            report["weightSyncMeanSeconds"] = round(sum(sync_samples) / len(sync_samples), 3)
        else:
            report["weightSyncP95Seconds"] = None
            report["weightSyncMeanSeconds"] = None

        if inconsistent:
            report["verdict"] = "VERSION_DRIFT_DETECTED"
        elif unknown:
            report["verdict"] = "EVIDENCE_INCOMPLETE"
        else:
            report["verdict"] = "ALL_STEPS_CONSISTENT"
        return report

    def list_runs(self, limit: int = 50) -> List[Dict]:
        """List GRPO runs."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM grpo_runs
                   ORDER BY created_at DESC LIMIT ?""",
                (limit,)
            )
            rows = cursor.fetchall()

            runs = []
            for row in rows:
                run = dict(row)
                if run.get("config"):
                    run["config"] = json.loads(run["config"])
                runs.append(run)

            return runs

    def get_run(self, run_id: str) -> Optional[Dict]:
        """Get a GRPO run by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM grpo_runs WHERE run_id = ?",
                (run_id,)
            )
            row = cursor.fetchone()

            if not row:
                return None

            run = dict(row)
            if run.get("config"):
                run["config"] = json.loads(run["config"])

            return run


# Global instance
_grpo_trajectory: Optional[GRPOTrajectory] = None


def get_grpo_trajectory(db_path: Path) -> GRPOTrajectory:
    """Get or create the global GRPO trajectory instance."""
    global _grpo_trajectory
    if _grpo_trajectory is None:
        _grpo_trajectory = GRPOTrajectory(db_path)
    return _grpo_trajectory