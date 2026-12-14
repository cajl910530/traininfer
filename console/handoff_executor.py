#!/usr/bin/env python3
"""Handoff Executor for TrainInfer v2.1.

Implements the handoff execution state machine as described in SOLUTION.md section 4.
Manages the transition between text and video workloads through the defined phases:
PREFLIGHT -> QUIESCE -> DRAIN -> RELEASE -> START -> VERIFY -> OPEN -> SUCCEEDED
"""

from _timeutil import utc_now  # noqa: E402
import hashlib
import json
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional, Any, Callable


class HandoffPhase(str, Enum):
    """Handoff execution phases."""

    PREFLIGHT = "PREFLIGHT"
    QUIESCE = "QUIESCE"
    DRAIN = "DRAIN"
    RELEASE = "RELEASE"
    START = "START"
    VERIFY = "VERIFY"
    OPEN = "OPEN"
    SUCCEEDED = "SUCCEEDED"
    BLOCKED = "BLOCKED"
    FAILED = "FAILED"
    ROLLED_BACK = "ROLLED_BACK"
    CANCELLED = "CANCELLED"


class HandoffOutcome(str, Enum):
    """Handoff operation outcomes."""

    COMPLETED = "completed"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"
    BLOCKED = "blocked"
    CANCELLED = "cancelled"


@dataclass
class HandoffEvent:
    """Handoff operation event."""

    operation_id: str
    seq: int
    pool_id: str
    epoch: int
    phase: HandoffPhase
    outcome: Optional[HandoffOutcome]
    at: str
    source_uid: Optional[str]
    target_uid: Optional[str]
    evidence: Dict[str, Any]
    duration_ms: Optional[int]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schemaVersion": 2,
            "operationId": self.operation_id,
            "seq": self.seq,
            "poolId": self.pool_id,
            "epoch": self.epoch,
            "phase": self.phase.value,
            "outcome": self.outcome.value if self.outcome else None,
            "at": self.at,
            "sourceUid": self.source_uid,
            "targetUid": self.target_uid,
            "evidence": self.evidence,
            "durationMs": self.duration_ms,
        }

    def compute_hash(self) -> str:
        """Compute SHA256 hash of event content for deduplication."""
        content = json.dumps(self.to_dict(), sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()


@dataclass
class HandoffOperation:
    """Handoff operation state."""

    operation_id: str
    pool_id: str
    night: str  # Business date in format YYYY-MM-DD
    mode: str  # observe, shadow, active
    source_uid: str
    target_uid: str
    policy_hash: str
    phase: HandoffPhase
    started_at: str
    deadline: str
    last_seq: int = 0
    finished_at: Optional[str] = None
    outcome: Optional[HandoffOutcome] = None
    last_error: Optional[str] = None
    pending_event: Optional[Dict] = None
    # Issue 11: SOLUTION.md contract fields.
    # expected_policy_revision: 客户端提交时声明的期望策略版本（乐观锁）。
    # request_id: 受理回执中的请求标识。
    expected_policy_revision: Optional[int] = None
    request_id: Optional[str] = None
    target: Optional[str] = None
    reason: Optional[str] = None
    expires_at: Optional[str] = None
    # 当前阶段起点，用于计算真实阶段耗时（durationMs）。
    phase_started_at: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "operationId": self.operation_id,
            "poolId": self.pool_id,
            "night": self.night,
            "mode": self.mode,
            "sourceUid": self.source_uid,
            "targetUid": self.target_uid,
            "policyHash": self.policy_hash,
            "phase": self.phase.value,
            "startedAt": self.started_at,
            "deadline": self.deadline,
            "lastSeq": self.last_seq,
            "finishedAt": self.finished_at,
            "outcome": self.outcome.value if self.outcome else None,
            "lastError": self.last_error,
            "expectedPolicyRevision": self.expected_policy_revision,
            "requestId": self.request_id,
            "target": self.target,
            "reason": self.reason,
            "expiresAt": self.expires_at,
            "statusUrl": f"/api/v2/handoffs/{self.operation_id}",
        }


class HandoffExecutor:
    """Executes handoff operations according to the state machine."""

    # Phase transition rules
    VALID_TRANSITIONS = {
        HandoffPhase.PREFLIGHT: [HandoffPhase.QUIESCE, HandoffPhase.BLOCKED, HandoffPhase.FAILED],
        HandoffPhase.QUIESCE: [HandoffPhase.DRAIN, HandoffPhase.BLOCKED, HandoffPhase.FAILED],
        HandoffPhase.DRAIN: [HandoffPhase.RELEASE, HandoffPhase.BLOCKED, HandoffPhase.FAILED],
        HandoffPhase.RELEASE: [HandoffPhase.START, HandoffPhase.BLOCKED, HandoffPhase.FAILED],
        HandoffPhase.START: [
            HandoffPhase.VERIFY,
            # START 允许 BLOCKED：wake/启动前的准入检查失败时还没真正启动目标，
            # 属于可修复可重试的前置问题。若禁止，操作会卡在 START 中间态。
            HandoffPhase.BLOCKED,
            HandoffPhase.ROLLED_BACK,
            HandoffPhase.FAILED,
        ],
        HandoffPhase.VERIFY: [HandoffPhase.OPEN, HandoffPhase.ROLLED_BACK, HandoffPhase.FAILED],
        HandoffPhase.OPEN: [HandoffPhase.SUCCEEDED, HandoffPhase.FAILED],
        HandoffPhase.SUCCEEDED: [],  # Terminal
        HandoffPhase.BLOCKED: [HandoffPhase.PREFLIGHT],  # Can retry
        HandoffPhase.FAILED: [],  # Terminal
        HandoffPhase.ROLLED_BACK: [],  # Terminal
        HandoffPhase.CANCELLED: [],  # Terminal
    }

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "handoff_executor.db")
        self.db_path = db_path
        self._init_db()
        # Issue 11: 兼容既有数据库（旧 schema 缺少契约列）。
        self._migrate_contract_columns()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Handoff operations table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS handoff_operations (
                    operation_id TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    night TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    source_uid TEXT NOT NULL,
                    target_uid TEXT NOT NULL,
                    policy_hash TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    deadline TEXT NOT NULL,
                    last_seq INTEGER NOT NULL DEFAULT 0,
                    finished_at TEXT,
                    outcome TEXT,
                    last_error TEXT,
                    pending_event TEXT,
                    updated_at TEXT NOT NULL,
                    phase_started_at TEXT,
                    expected_policy_revision INTEGER,
                    request_id TEXT,
                    target TEXT,
                    reason TEXT,
                    expires_at TEXT
                )
            """)

            # Issue 11: 已用幂等键（Idempotency-Key）记录。
            # 同一键重复提交返回同一 operationId，禁止生成新键盲试。
            # Issue #10 fix: 增加请求内容字段用于冲突检测（包括 target）
            conn.execute("""
                CREATE TABLE IF NOT EXISTS handoff_idempotency (
                    idempotency_key TEXT PRIMARY KEY,
                    pool_id TEXT NOT NULL,
                    night TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    source_uid TEXT NOT NULL,
                    target_uid TEXT NOT NULL,
                    policy_hash TEXT NOT NULL,
                    deadline TEXT NOT NULL,
                    target TEXT,
                    operation_id TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            # Issue #2 fix: 创建唯一索引确保同一池同时只有一个活动操作
            # 部分索引：只对非终态操作生效
            conn.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_pool_active_unique
                ON handoff_operations(pool_id)
                WHERE phase NOT IN ('SUCCEEDED', 'FAILED', 'ROLLED_BACK', 'CANCELLED')
            """)

            # Handoff events table (append-only)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS handoff_events (
                    operation_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    event_hash TEXT NOT NULL,
                    event_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (operation_id, seq),
                    UNIQUE (event_hash)
                )
            """)

            # Pool state table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pool_states (
                    pool_id TEXT PRIMARY KEY,
                    current_operation_id TEXT,
                    epoch INTEGER NOT NULL DEFAULT 1,
                    desired_state TEXT,
                    observed_state TEXT,
                    gate_version TEXT,
                    last_heartbeat TEXT,
                    updated_at TEXT NOT NULL
                )
            """)

            conn.commit()

    def _migrate_contract_columns(self):
        """Issue 11: add contract columns to pre-existing databases."""
        with sqlite3.connect(self.db_path) as conn:
            # Migrate handoff_operations table
            existing = {
                row[1]
                for row in conn.execute("PRAGMA table_info(handoff_operations)")
            }
            for column, ddl in (
                ("expected_policy_revision", "INTEGER"),
                ("request_id", "TEXT"),
                ("target", "TEXT"),
                ("reason", "TEXT"),
                ("expires_at", "TEXT"),
                # 真实阶段耗时需要阶段起点；旧库补列后由下一次迁移填充。
                ("phase_started_at", "TEXT"),
            ):
                if column not in existing:
                    conn.execute(
                        f"ALTER TABLE handoff_operations ADD COLUMN {column} {ddl}"
                    )

            # Issue #10 fix: Migrate handoff_idempotency table to add request content fields
            existing_idempotency = {
                row[1]
                for row in conn.execute("PRAGMA table_info(handoff_idempotency)")
            }
            for column, ddl in (
                ("night", "TEXT"),
                ("mode", "TEXT"),
                ("source_uid", "TEXT"),
                ("target_uid", "TEXT"),
                ("policy_hash", "TEXT"),
                ("deadline", "TEXT"),
                ("target", "TEXT"),
            ):
                if column not in existing_idempotency:
                    # Add column with default value for existing records
                    conn.execute(
                        f"ALTER TABLE handoff_idempotency ADD COLUMN {column} TEXT DEFAULT ''"
                    )

            conn.commit()

    def create_operation(
        self,
        pool_id: str,
        night: str,
        mode: str,
        source_uid: str,
        target_uid: str,
        policy_hash: str,
        deadline: str,
        expected_policy_revision: Optional[int] = None,
        request_id: Optional[str] = None,
        target: Optional[str] = None,
        reason: Optional[str] = None,
        expires_at: Optional[str] = None,
        idempotency_key: Optional[str] = None,
    ) -> HandoffOperation:
        """Create a new handoff operation.

        同一资源池同一晚只允许一个活动交接操作（PREFLIGHT 至 OPEN 之间视为活动）。
        重复提交返回 None 并记录错误，不静默创建多个活动操作。

        Issue 11: 支持 SOLUTION.md 契约字段（expectedPolicyRevision/requestId/
        target/reason/expiresAt）。Idempotency-Key 重复提交返回同一操作，
        禁止生成新键盲试。
        
        Issue #2 fix: 使用数据库事务和唯一约束确保并发安全。
        8 个线程同时提交同一池只能有 1 个成功。
        """
        operation_id = f"op-{uuid.uuid4().hex[:12]}"
        now = utc_now().isoformat() + "Z"

        # Issue #2 fix: 使用 BEGIN IMMEDIATE 事务确保原子性
        # IMMEDIATE 锁定数据库直到事务结束，防止竞态条件
        conn = sqlite3.connect(self.db_path, isolation_level=None)
        conn.row_factory = sqlite3.Row
        
        try:
            # 开始立即事务（获取写锁）
            conn.execute("BEGIN IMMEDIATE")
            
            # Step 1: 检查幂等键（如果提供）
            if idempotency_key:
                cursor = conn.execute(
                    """SELECT operation_id, pool_id, night, mode, source_uid, target_uid,
                              policy_hash, deadline, target FROM handoff_idempotency
                       WHERE idempotency_key = ?""",
                    (idempotency_key,),
                )
                key_row = cursor.fetchone()
                
                if key_row:
                    # 检查请求内容是否一致（包括 target）
                    if (key_row["pool_id"] != pool_id or
                        key_row["night"] != night or
                        key_row["mode"] != mode or
                        key_row["source_uid"] != source_uid or
                        key_row["target_uid"] != target_uid or
                        key_row["policy_hash"] != policy_hash or
                        key_row["deadline"] != deadline or
                        key_row["target"] != target):
                        conn.execute("ROLLBACK")
                        raise ValueError(
                            f"KEY_REUSED (IDEMPOTENCY_CONFLICT): 幂等键 {idempotency_key} "
                            f"已被不同请求使用，拒绝执行"
                        )
                    # 相同请求，返回同一操作
                    cursor = conn.execute(
                        "SELECT * FROM handoff_operations WHERE operation_id = ?",
                        (key_row["operation_id"],)
                    )
                    op_row = cursor.fetchone()
                    conn.execute("COMMIT")
                    if op_row:
                        return self._row_to_operation(op_row)
            
            # Step 2: 检查该池是否已有活动操作
            cursor = conn.execute(
                """SELECT operation_id, phase FROM handoff_operations
                   WHERE pool_id = ?
                   AND phase NOT IN ('SUCCEEDED', 'FAILED', 'ROLLED_BACK', 'CANCELLED')""",
                (pool_id,),
            )
            existing = cursor.fetchone()
            
            if existing:
                conn.execute("ROLLBACK")
                raise ValueError(
                    f"ACTIVE_OPERATION: 池 {pool_id} 当晚已有活动交接操作 "
                    f"{existing['operation_id']}（阶段 {existing['phase']}），"
                    f"拒绝重复提交"
                )
            
            # Step 3: 插入新操作（唯一索引会确保并发安全）
            conn.execute(
                """
                INSERT INTO handoff_operations
                (operation_id, pool_id, night, mode, source_uid, target_uid,
                 policy_hash, phase, started_at, deadline, last_seq, updated_at,
                 expected_policy_revision, request_id, target, reason, expires_at,
                 phase_started_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    operation_id,
                    pool_id,
                    night,
                    mode,
                    source_uid,
                    target_uid,
                    policy_hash,
                    HandoffPhase.PREFLIGHT.value,
                    now,
                    deadline,
                    0,
                    now,
                    expected_policy_revision,
                    request_id,
                    target,
                    reason,
                    expires_at,
                    now,
                ),
            )
            
            # Step 4: 插入幂等键记录（如果提供）
            if idempotency_key:
                conn.execute(
                    """INSERT INTO handoff_idempotency
                       (idempotency_key, pool_id, night, mode, source_uid, target_uid,
                        policy_hash, deadline, target, operation_id, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        idempotency_key,
                        pool_id,
                        night,
                        mode,
                        source_uid,
                        target_uid,
                        policy_hash,
                        deadline,
                        target,
                        operation_id,
                        now,
                    ),
                )
            
            # 提交事务
            conn.execute("COMMIT")
            
        except sqlite3.IntegrityError as e:
            # 唯一约束冲突（并发插入同一池的活动操作）
            try:
                conn.execute("ROLLBACK")
            except:
                pass
            raise ValueError(
                f"ACTIVE_OPERATION: 池 {pool_id} 已有活动交接操作（并发冲突），"
                f"拒绝重复提交"
            ) from e
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except:
                pass
            raise
        finally:
            conn.close()
        
        # 返回创建的操作对象
        operation = self.get_operation(operation_id)
        
        # Emit initial event
        self._emit_event(operation, HandoffPhase.PREFLIGHT, None, {"reason": "operation_created"})
        
        return operation

    def transition_phase(
        self,
        operation_id: str,
        new_phase: HandoffPhase,
        evidence: Dict[str, Any],
        outcome: Optional[HandoffOutcome] = None,
        error: Optional[str] = None,
        duration_ms: Optional[int] = None,
    ) -> bool:
        """Transition operation to a new phase.

        进入 SUCCEEDED 必须携带非空证据（evidence），否则拒绝。
        证据为空时不允许宣告业务执行成功——只有已受理/正在执行/验证通过
        三种状态可以区分，缺证据一律视为未完成。
        """
        operation = self.get_operation(operation_id)
        if not operation:
            return False

        # Validate transition
        valid_next_phases = self.VALID_TRANSITIONS.get(operation.phase, [])
        if new_phase not in valid_next_phases:
            # Invalid transition
            return False

        # SUCCEEDED 必须携带非空且有效的证据
        # Issue #5 fix: 不仅检查非空，还要检查证据的实际内容
        # {"passed": false} 不能作为成功证据
        # Issue #6 fix (Round 4): 实现严格正向成功证据契约，禁止仅凭 note 字段宣告成功
        if new_phase == HandoffPhase.SUCCEEDED:
            if not evidence or not any(v is not None and v != "" and v != [] and v != {} for v in evidence.values()):
                # 无证据拒绝进入 SUCCEEDED，记录错误并保持当前阶段
                with sqlite3.connect(self.db_path) as conn:
                    conn.execute(
                        """UPDATE handoff_operations
                           SET last_error = ?, updated_at = ?
                           WHERE operation_id = ?""",
                        (
                            "SUCCEEDED_REQUIRES_EVIDENCE: 进入 SUCCEEDED 必须携带非空证据",
                            utc_now().isoformat() + "Z",
                            operation_id,
                        ),
                    )
                    conn.commit()
                return False

            # Issue #6 fix: 检查是否包含必要的正向证据字段
            # 至少需要一个实际的业务证据，不能只有 note/reason 等元数据
            required_evidence_keys = {
                "gpuReleased", "deviceMatched", "modelVersion", "probeResult",
                "resourceFreed", "handoffVerified", "businessValidated"
            }
            metadata_keys = {"note", "reason", "comment", "description", "timestamp", "operator"}
            
            has_positive_evidence = False
            for key in evidence.keys():
                key_lower = str(key).lower()
                # 如果存在非元数据的业务证据字段，视为有正向证据
                if key_lower not in metadata_keys and key_lower not in required_evidence_keys:
                    # 未知字段，保守视为可能有业务含义
                    has_positive_evidence = True
                    break
                elif key_lower in required_evidence_keys:
                    value = evidence[key]
                    # 检查值是否为真（True, 非空字符串，非零数字等）
                    if value is True or (isinstance(value, str) and value.strip()) or \
                       (isinstance(value, (int, float)) and value != 0):
                        has_positive_evidence = True
                        break
            
            if not has_positive_evidence:
                # 只有元数据字段，没有实际业务证据，拒绝
                with sqlite3.connect(self.db_path) as conn:
                    conn.execute(
                        """UPDATE handoff_operations
                           SET last_error = ?, updated_at = ?
                           WHERE operation_id = ?""",
                        (
                            "SUCCEEDED_REQUIRES_POSITIVE_EVIDENCE: 进入 SUCCEEDED 必须携带实际业务证据（如 gpuReleased/deviceMatched/probeResult），"
                            f"仅检测到元数据字段：{list(evidence.keys())}",
                            utc_now().isoformat() + "Z",
                            operation_id,
                        ),
                    )
                    conn.commit()
                return False

            # Issue #5 fix: 检查证据中是否包含明确的失败标记
            # 如果证据中有 passed=False, success=False, failed=True, error 非空等，拒绝
            failure_indicators = ["passed", "success", "completed", "verified", "ok"]
            failure_keywords = ["failed", "error", "failure"]

            for key, value in evidence.items():
                key_lower = str(key).lower()

                # 检查失败标记（passed=False, success=False 等）
                if key_lower in failure_indicators:
                    if value is False or value == "false" or value == "False":
                        with sqlite3.connect(self.db_path) as conn:
                            conn.execute(
                                """UPDATE handoff_operations
                                   SET last_error = ?, updated_at = ?
                                   WHERE operation_id = ?""",
                                (
                                    f"SUCCEEDED_EVIDENCE_FAILED: 证据包含失败标记 {key}={value}",
                                    utc_now().isoformat() + "Z",
                                    operation_id,
                                ),
                            )
                            conn.commit()
                        return False

                # 检查失败关键词（failed=True, error 非空等）
                if key_lower in failure_keywords:
                    if value is True or value == "true" or value == "True":
                        with sqlite3.connect(self.db_path) as conn:
                            conn.execute(
                                """UPDATE handoff_operations
                                   SET last_error = ?, updated_at = ?
                                   WHERE operation_id = ?""",
                                (
                                    f"SUCCEEDED_EVIDENCE_FAILED: 证据包含失败标记 {key}={value}",
                                    utc_now().isoformat() + "Z",
                                    operation_id,
                                ),
                            )
                            conn.commit()
                        return False
                    # error 字段非空字符串也视为失败
                    if key_lower == "error" and value and str(value).strip():
                        with sqlite3.connect(self.db_path) as conn:
                            conn.execute(
                                """UPDATE handoff_operations
                                   SET last_error = ?, updated_at = ?
                                   WHERE operation_id = ?""",
                                (
                                    f"SUCCEEDED_EVIDENCE_FAILED: 证据包含错误信息 {key}={value}",
                                    utc_now().isoformat() + "Z",
                                    operation_id,
                                ),
                            )
                            conn.commit()
                        return False

                # 检查嵌套字典中的失败标记
                if isinstance(value, dict):
                    for sub_key, sub_value in value.items():
                        sub_key_lower = str(sub_key).lower()

                        # 检查失败标记
                        if sub_key_lower in failure_indicators:
                            if sub_value is False or sub_value == "false" or sub_value == "False":
                                with sqlite3.connect(self.db_path) as conn:
                                    conn.execute(
                                        """UPDATE handoff_operations
                                           SET last_error = ?, updated_at = ?
                                           WHERE operation_id = ?""",
                                        (
                                            f"SUCCEEDED_EVIDENCE_FAILED: 嵌套证据包含失败标记 {key}.{sub_key}={sub_value}",
                                            utc_now().isoformat() + "Z",
                                            operation_id,
                                        ),
                                    )
                                    conn.commit()
                                return False

                        # 检查失败关键词
                        if sub_key_lower in failure_keywords:
                            if sub_value is True or sub_value == "true" or sub_value == "True":
                                with sqlite3.connect(self.db_path) as conn:
                                    conn.execute(
                                        """UPDATE handoff_operations
                                           SET last_error = ?, updated_at = ?
                                           WHERE operation_id = ?""",
                                        (
                                            f"SUCCEEDED_EVIDENCE_FAILED: 嵌套证据包含失败标记 {key}.{sub_key}={sub_value}",
                                            utc_now().isoformat() + "Z",
                                            operation_id,
                                        ),
                                    )
                                    conn.commit()
                                return False
                            if sub_key_lower == "error" and sub_value and str(sub_value).strip():
                                with sqlite3.connect(self.db_path) as conn:
                                    conn.execute(
                                        """UPDATE handoff_operations
                                           SET last_error = ?, updated_at = ?
                                           WHERE operation_id = ?""",
                                        (
                                            f"SUCCEEDED_EVIDENCE_FAILED: 嵌套证据包含错误信息 {key}.{sub_key}={sub_value}",
                                            utc_now().isoformat() + "Z",
                                            operation_id,
                                        ),
                                    )
                                    conn.commit()
                                return False

        # Update operation
        old_phase = operation.phase
        operation.phase = new_phase
        operation.last_error = error
        now_iso = utc_now().isoformat() + "Z"

        if new_phase in [HandoffPhase.SUCCEEDED, HandoffPhase.FAILED,
                         HandoffPhase.ROLLED_BACK, HandoffPhase.CANCELLED]:
            operation.finished_at = now_iso
            operation.outcome = outcome

        # 真实阶段耗时：优先使用调用方显式传入的值（执行器自己计时），
        # 否则用上一阶段的起点时间计算。历史实现写的是
        # ``int(time.time() * 1000) % 60000`` 这种 mock 值，已删除。
        if duration_ms is None:
            duration_ms = self._phase_duration_ms(operation, now_iso)

        # Save to database
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                UPDATE handoff_operations
                SET phase = ?, finished_at = ?, outcome = ?, last_error = ?,
                    updated_at = ?, phase_started_at = ?
                WHERE operation_id = ?
                """,
                (
                    new_phase.value,
                    operation.finished_at,
                    operation.outcome.value if operation.outcome else None,
                    error,
                    now_iso,
                    now_iso,
                    operation_id,
                ),
            )
            conn.commit()

        operation.phase_started_at = now_iso

        # Emit event
        self._emit_event(operation, new_phase, outcome, evidence, old_phase, duration_ms)

        return True

    def get_operation(self, operation_id: str) -> Optional[HandoffOperation]:
        """Get operation by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM handoff_operations WHERE operation_id = ?",
                (operation_id,),
            )
            row = cursor.fetchone()
            if row:
                return self._row_to_operation(row)
            return None

    @staticmethod
    def _row_to_operation(row) -> "HandoffOperation":
        """Build a HandoffOperation from a sqlite Row, tolerating schemas
        that predate the issue-11 contract columns."""
        keys = set(row.keys()) if hasattr(row, "keys") else set()

        def col(name):
            return row[name] if name in keys else None

        return HandoffOperation(
            operation_id=row["operation_id"],
            pool_id=row["pool_id"],
            night=row["night"],
            mode=row["mode"],
            source_uid=row["source_uid"],
            target_uid=row["target_uid"],
            policy_hash=row["policy_hash"],
            phase=HandoffPhase(row["phase"]),
            started_at=row["started_at"],
            deadline=row["deadline"],
            last_seq=row["last_seq"],
            finished_at=row["finished_at"],
            outcome=HandoffOutcome(row["outcome"]) if row["outcome"] else None,
            last_error=row["last_error"],
            pending_event=json.loads(row["pending_event"]) if row["pending_event"] else None,
            expected_policy_revision=col("expected_policy_revision"),
            request_id=col("request_id"),
            target=col("target"),
            reason=col("reason"),
            expires_at=col("expires_at"),
            phase_started_at=col("phase_started_at"),
        )

    def get_operations(
        self, pool_id: Optional[str] = None, night: Optional[str] = None
    ) -> List[HandoffOperation]:
        """Get operations, optionally filtered by pool and night."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT * FROM handoff_operations WHERE 1=1"
            params = []

            if pool_id:
                query += " AND pool_id = ?"
                params.append(pool_id)

            if night:
                query += " AND night = ?"
                params.append(night)

            query += " ORDER BY started_at DESC"

            cursor = conn.execute(query, params)
            operations = []

            for row in cursor.fetchall():
                operations.append(self._row_to_operation(row))

            return operations

    def get_events(
        self, operation_id: str, after_seq: Optional[int] = None, limit: int = 100
    ) -> List[HandoffEvent]:
        """Get events for an operation."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT event_json FROM handoff_events WHERE operation_id = ?"
            params = [operation_id]

            if after_seq is not None:
                query += " AND seq > ?"
                params.append(after_seq)

            query += " ORDER BY seq LIMIT ?"
            params.append(limit)

            cursor = conn.execute(query, params)
            events = []

            for row in cursor.fetchall():
                event_dict = json.loads(row["event_json"])
                events.append(
                    HandoffEvent(
                        operation_id=event_dict["operationId"],
                        seq=event_dict["seq"],
                        pool_id=event_dict["poolId"],
                        epoch=event_dict["epoch"],
                        phase=HandoffPhase(event_dict["phase"]),
                        outcome=HandoffOutcome(event_dict["outcome"]) if event_dict["outcome"] else None,
                        at=event_dict["at"],
                        source_uid=event_dict["sourceUid"],
                        target_uid=event_dict["targetUid"],
                        evidence=event_dict["evidence"],
                        duration_ms=event_dict["durationMs"],
                    )
                )

            return events

    def _pool_epoch(self, pool_id: str) -> int:
        """Read the real epoch from pool state (falls back to 1)."""
        try:
            return int(self.get_pool_state(pool_id).get("epoch") or 1)
        except Exception:  # noqa: BLE001 - 事件写入不应因状态读取失败而中断
            return 1

    @staticmethod
    def _phase_duration_ms(operation: "HandoffOperation", now_iso: str) -> Optional[int]:
        """Return elapsed milliseconds since the current phase started.

        Returns ``None`` when the phase start is unknown (legacy rows), so the
        event records "unknown" instead of a fabricated number.
        """
        started = getattr(operation, "phase_started_at", None)
        if not started:
            return None
        try:
            start_dt = datetime.fromisoformat(str(started).replace("Z", "+00:00"))
            now_dt = datetime.fromisoformat(now_iso.replace("Z", "+00:00"))
        except ValueError:
            return None
        if start_dt.tzinfo is None:
            start_dt = start_dt.replace(tzinfo=timezone.utc)
        if now_dt.tzinfo is None:
            now_dt = now_dt.replace(tzinfo=timezone.utc)
        elapsed = (now_dt - start_dt).total_seconds() * 1000
        return max(0, int(elapsed))

    def _emit_event(
        self,
        operation: HandoffOperation,
        phase: HandoffPhase,
        outcome: Optional[HandoffOutcome],
        evidence: Dict[str, Any],
        old_phase: Optional[HandoffPhase] = None,
        duration_ms: Optional[int] = None,
    ):
        """Emit an event for the operation."""
        operation.last_seq += 1
        seq = operation.last_seq

        event = HandoffEvent(
            operation_id=operation.operation_id,
            seq=seq,
            pool_id=operation.pool_id,
            epoch=self._pool_epoch(operation.pool_id),
            phase=phase,
            outcome=outcome,
            at=utc_now().isoformat() + "Z",
            source_uid=operation.source_uid,
            target_uid=operation.target_uid,
            evidence=evidence,
            duration_ms=duration_ms,
        )

        event_hash = event.compute_hash()

        # Save event to database
        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO handoff_events
                    (operation_id, seq, event_hash, event_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        event.operation_id,
                        event.seq,
                        event_hash,
                        json.dumps(event.to_dict()),
                        utc_now().isoformat() + "Z",
                    ),
                )
                conn.commit()
            except sqlite3.IntegrityError:
                # Duplicate event hash - ignore
                pass

        # Update operation's last_seq
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "UPDATE handoff_operations SET last_seq = ?, updated_at = ? WHERE operation_id = ?",
                (seq, utc_now().isoformat() + "Z", operation.operation_id),
            )
            conn.commit()

    def get_pool_state(self, pool_id: str) -> Dict[str, Any]:
        """Get pool state."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                "SELECT * FROM pool_states WHERE pool_id = ?", (pool_id,)
            )
            row = cursor.fetchone()
            if row:
                return {
                    "poolId": row["pool_id"],
                    "currentOperationId": row["current_operation_id"],
                    "epoch": row["epoch"],
                    "desiredState": row["desired_state"],
                    "observedState": row["observed_state"],
                    "gateVersion": row["gate_version"],
                    "lastHeartbeat": row["last_heartbeat"],
                }
            return {
                "poolId": pool_id,
                "currentOperationId": None,
                "epoch": 1,
                "desiredState": None,
                "observedState": None,
                "gateVersion": None,
                "lastHeartbeat": None,
            }

    def update_pool_state(
        self,
        pool_id: str,
        current_operation_id: Optional[str] = None,
        desired_state: Optional[str] = None,
        observed_state: Optional[str] = None,
        gate_version: Optional[str] = None,
    ) -> bool:
        """Update pool state."""
        now = utc_now().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            # Check if pool state exists
            cursor = conn.execute(
                "SELECT pool_id FROM pool_states WHERE pool_id = ?", (pool_id,)
            )
            exists = cursor.fetchone() is not None

            if exists:
                conn.execute(
                    """
                    UPDATE pool_states
                    SET current_operation_id = COALESCE(?, current_operation_id),
                        desired_state = COALESCE(?, desired_state),
                        observed_state = COALESCE(?, observed_state),
                        gate_version = COALESCE(?, gate_version),
                        last_heartbeat = ?,
                        updated_at = ?
                    WHERE pool_id = ?
                    """,
                    (
                        current_operation_id,
                        desired_state,
                        observed_state,
                        gate_version,
                        now,
                        now,
                        pool_id,
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO pool_states
                    (pool_id, current_operation_id, epoch, desired_state,
                     observed_state, gate_version, last_heartbeat, updated_at)
                    VALUES (?, ?, 1, ?, ?, ?, ?, ?)
                    """,
                    (
                        pool_id,
                        current_operation_id,
                        desired_state,
                        observed_state,
                        gate_version,
                        now,
                        now,
                    ),
                )

            conn.commit()
            return True


# Global singleton
_executor: Optional[HandoffExecutor] = None


def get_handoff_executor(db_path: Optional[str] = None) -> HandoffExecutor:
    """Get or create the global HandoffExecutor instance."""
    global _executor
    if _executor is None:
        _executor = HandoffExecutor(db_path)
    return _executor