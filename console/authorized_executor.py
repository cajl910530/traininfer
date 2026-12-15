"""Gate-protected production executor (M0 / M2).

The unified decision center is side-effect free and ``production`` decisions are
only ever produced as ``pending_authorization``.  This module is the single
place that may move such a decision towards real execution, and only after all
of the following hold:

1. the caller explicitly authorizes the action (``confirm=True`` +
   ``authorizedBy``);
2. the decision passes ``decision_center.validate_for_execution`` against the
   currently active policy version in ``policy_registry``;
3. runtime execution is explicitly enabled by environment
   (``TRAININFER_AUTHORIZED_EXECUTION=1``) — otherwise the action is recorded as
   ``authorized_pending_runtime`` and nothing is created or written;
4. the pool has a single writer: a SQLite lease lock per pool prevents two
   executors from acting concurrently;
5. a concrete execution handler exists.  The only wired handler creates a real
   handoff intent through the existing ``HandoffExecutor`` state machine; the
   actual Kubernetes mutation still belongs to ``HandoffDriver``.

Every attempt (including rejections) is audited in ``authorized_executor.db``.
On restart, ``recover`` marks in-flight actions whose leases are gone as
``interrupted`` — it never blindly resumes them.

Legacy write endpoints (``tidal_orchestrator`` deploy/stop/train/evaluate/
full-cycle) are not decisions but still must not reach the cluster directly:
they go through :meth:`AuthorizedExecutor.submit_action`, which applies the
same explicit-authorization, active-policy, runtime-flag, single-writer lease
and audit rules.  Only ``submit_action`` / ``submit`` holders may call the
orchestrator.
"""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from _timeutil import utc_now_iso

TERMINAL_STATUSES = ("rejected", "blocked", "authorized_pending_runtime", "succeeded", "failed", "interrupted")
ACCEPTED_STATUSES = ("authorized_pending_runtime", "queued", "running", "succeeded")
ACTIVE_LOCK_STATUSES = ("queued", "running")
RUNTIME_ENV_VAR = "TRAININFER_AUTHORIZED_EXECUTION"

# Decision execution.status values written back to the audit record.
DECISION_EXECUTION_STATUS = {
    "authorized_pending_runtime": "authorized_pending_runtime",
    "queued": "execution_queued",
    "running": "executing",
    "succeeded": "executed",
    "failed": "execution_failed",
    "interrupted": "execution_interrupted",
}


class ExecutorError(ValueError):
    """Malformed request to the executor (not a gate rejection)."""


def runtime_execution_enabled() -> bool:
    return os.environ.get(RUNTIME_ENV_VAR, "").strip().lower() in {
        "1",
        "true",
        "yes",
        "enabled",
    }


def _parse_ts(value: Any) -> Optional[datetime]:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _iso(dt: Optional[datetime]) -> Optional[str]:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _now(now: Optional[datetime] = None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    return _parse_ts(now) or datetime.now(timezone.utc)


def _workload_kind(name: Any) -> Optional[str]:
    text = str(name or "").strip().lower()
    if not text:
        return None
    if "video" in text or "wan" in text:
        return "video"
    if "text" in text or "qwen" in text or "infer" in text:
        return "text"
    if "train" in text or "grpo" in text:
        return "training"
    return None


def _handoff_uids(target_kind: str) -> Dict[str, str]:
    text_uid = os.environ.get("TRAININFER_TEXT_DEPLOYMENT", "sdmai-vllm")
    video_uid = os.environ.get("TRAININFER_VIDEO_DEPLOYMENT", "sdmai-wan22")
    if target_kind == "video":
        return {"sourceUid": text_uid, "targetUid": video_uid, "target": "video"}
    return {"sourceUid": video_uid, "targetUid": text_uid, "target": "text"}


def _outcome_ok_message(outcome: Any):
    """Interpret a runner outcome as ``(ok, message)``.

    Legacy orchestrator functions return ``(ok, message)`` tuples; newer
    handlers return ``{"ok": bool, "message": str}`` dicts.
    """
    if isinstance(outcome, tuple) and len(outcome) == 2 and isinstance(outcome[0], bool):
        message = outcome[1]
        return outcome[0], (str(message) if message is not None else None)
    if isinstance(outcome, dict):
        ok = outcome.get("ok")
        message = outcome.get("message") or outcome.get("error")
        if ok is None:
            return True, (str(message) if message else None)
        return bool(ok), (str(message) if message else None)
    if isinstance(outcome, bool):
        return outcome, None
    return True, None


class AuthorizedExecutor:
    def __init__(
        self,
        data_dir: Optional[Any] = None,
        *,
        db_path: Optional[Any] = None,
        owner_id: Optional[str] = None,
        lease_seconds: float = 60.0,
        registry: Any = None,
        runner: Optional[Callable[[str], Any]] = None,
        decision_store: Any = None,
    ):
        self.data_dir = Path(
            data_dir or os.environ.get("TRAININFER_DATA_DIR", "data")
        )
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = Path(db_path) if db_path else self.data_dir / "authorized_executor.db"
        self.owner_id = owner_id or (
            f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        )
        self.lease_seconds = float(lease_seconds)
        self.runner = runner
        self._registry = registry
        self._decision_store = decision_store
        self._init_db()

    def _init_db(self) -> None:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS execution_actions (
                    action_id TEXT PRIMARY KEY,
                    decision_id TEXT NOT NULL,
                    pool_id TEXT NOT NULL,
                    policy_id TEXT NOT NULL,
                    policy_version TEXT NOT NULL,
                    action TEXT NOT NULL,
                    status TEXT NOT NULL,
                    owner TEXT,
                    authorized_by TEXT,
                    operation_id TEXT,
                    detail_json TEXT,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    finished_at TEXT
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_exec_actions_decision "
                "ON execution_actions (decision_id)"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_exec_actions_status "
                "ON execution_actions (status, updated_at)"
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS executor_locks (
                    pool_id TEXT PRIMARY KEY,
                    action_id TEXT NOT NULL,
                    owner TEXT NOT NULL,
                    acquired_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL
                )"""
            )

    # -- collaborators ---------------------------------------------------
    @property
    def registry(self):
        if self._registry is None:
            import policy_registry

            self._registry = policy_registry.PolicyRegistry(
                self.data_dir / "policy_registry.db"
            )
        return self._registry

    @property
    def decision_store(self):
        if self._decision_store is None:
            import decision_center

            self._decision_store = decision_center.DecisionStore(
                self.data_dir / "decision_center.db"
            )
        return self._decision_store

    # -- row helpers -----------------------------------------------------
    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> Dict[str, Any]:
        detail = None
        if row["detail_json"]:
            try:
                detail = json.loads(row["detail_json"])
            except (TypeError, ValueError):
                detail = row["detail_json"]
        return {
            "actionId": row["action_id"],
            "decisionId": row["decision_id"],
            "poolId": row["pool_id"],
            "policyId": row["policy_id"],
            "policyVersion": row["policy_version"],
            "action": row["action"],
            "status": row["status"],
            "owner": row["owner"],
            "authorizedBy": row["authorized_by"],
            "operationId": row["operation_id"],
            "detail": detail,
            "error": row["error"],
            "createdAt": row["created_at"],
            "updatedAt": row["updated_at"],
            "finishedAt": row["finished_at"],
        }

    def get(self, action_id: str) -> Optional[Dict[str, Any]]:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT * FROM execution_actions WHERE action_id = ?", (action_id,)
            ).fetchone()
        return self._row_to_dict(row) if row else None

    def get_by_decision(self, decision_id: str) -> Optional[Dict[str, Any]]:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT * FROM execution_actions WHERE decision_id = ? "
                "AND status NOT IN ('rejected','blocked') ORDER BY created_at DESC LIMIT 1",
                (decision_id,),
            ).fetchone()
        return self._row_to_dict(row) if row else None

    def list_actions(
        self, pool_id: Optional[str] = None, limit: int = 50
    ) -> List[Dict[str, Any]]:
        limit = max(1, min(int(limit), 200))
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            if pool_id:
                rows = conn.execute(
                    "SELECT * FROM execution_actions WHERE pool_id = ? "
                    "ORDER BY created_at DESC LIMIT ?",
                    (pool_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM execution_actions ORDER BY created_at DESC LIMIT ?",
                    (limit,),
                ).fetchall()
        return [self._row_to_dict(row) for row in rows]

    def _insert_action(
        self,
        *,
        action_id: str,
        decision: Dict[str, Any],
        status: str,
        authorized_by: Optional[str],
        operation_id: Optional[str] = None,
        detail: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None,
        now_iso: Optional[str] = None,
        finished: bool = False,
    ) -> None:
        now_iso = now_iso or utc_now_iso()
        decision_block = decision.get("decision") or {}
        execution = decision.get("execution") or {}
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                "INSERT INTO execution_actions "
                "(action_id, decision_id, pool_id, policy_id, policy_version, action, "
                " status, owner, authorized_by, operation_id, detail_json, error, "
                " created_at, updated_at, finished_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    action_id,
                    str(decision.get("decision_id")),
                    str(decision.get("pool_id") or "default"),
                    str(decision.get("policy_id") or ""),
                    str(decision.get("policy_version") or ""),
                    str(decision_block.get("action") or ""),
                    status,
                    self.owner_id,
                    authorized_by,
                    operation_id,
                    json.dumps(detail or {}, ensure_ascii=False),
                    error,
                    now_iso,
                    now_iso,
                    now_iso if finished else None,
                ),
            )

    def _update_action(
        self,
        action_id: str,
        *,
        status: Optional[str] = None,
        operation_id: Optional[str] = None,
        detail: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None,
        finished: bool = False,
        now: Optional[datetime] = None,
    ) -> None:
        now_iso = _iso(_now(now))
        fields = ["updated_at = ?"]
        args: List[Any] = [now_iso]
        if status is not None:
            fields.append("status = ?")
            args.append(status)
        if operation_id is not None:
            fields.append("operation_id = ?")
            args.append(operation_id)
        if detail is not None:
            fields.append("detail_json = ?")
            args.append(json.dumps(detail, ensure_ascii=False))
        if error is not None:
            fields.append("error = ?")
            args.append(error)
        if finished:
            fields.append("finished_at = ?")
            args.append(now_iso)
        args.append(action_id)
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                f"UPDATE execution_actions SET {', '.join(fields)} WHERE action_id = ?",
                args,
            )

    def _sync_decision(
        self,
        decision_id: str,
        executor_status: str,
        action_id: str,
        operation_id: Optional[str] = None,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        # Rejected/blocked attempts and "authorized but runtime disabled" are
        # audit events on the executor, not execution results: the decision
        # itself stays untouched (still ``pending_authorization``) so a later
        # properly authorized attempt can pass the gate again.
        if executor_status in ("rejected", "blocked", "authorized_pending_runtime"):
            return
        mapped = DECISION_EXECUTION_STATUS.get(executor_status, executor_status)
        actual = {"actionId": action_id, "executorStatus": executor_status}
        if operation_id:
            actual["operationId"] = operation_id
        if extra:
            actual.update(extra)
        try:
            self.decision_store.update_execution(
                decision_id,
                status=mapped,
                operation_id=operation_id,
                actual_result=actual,
            )
        except Exception:  # noqa: BLE001 - audit write must not mask executor state
            pass

    # -- locks -----------------------------------------------------------
    def _acquire_lock(
        self, pool_id: str, action_id: str, now: datetime
    ) -> Dict[str, Any]:
        now_iso = _iso(now)
        expires = _iso(now + timedelta(seconds=self.lease_seconds))
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM executor_locks WHERE pool_id = ?", (pool_id,)
            ).fetchone()
            if row is not None:
                holder_expires = _parse_ts(row["expires_at"])
                if row["action_id"] == action_id:
                    same_action = True
                else:
                    same_action = False
                if not same_action and holder_expires and holder_expires > now:
                    conn.rollback()
                    return {
                        "acquired": False,
                        "holder": row["owner"],
                        "holderActionId": row["action_id"],
                        "expiresAt": row["expires_at"],
                    }
                conn.execute(
                    "UPDATE executor_locks SET action_id = ?, owner = ?, "
                    "acquired_at = ?, expires_at = ? WHERE pool_id = ?",
                    (action_id, self.owner_id, now_iso, expires, pool_id),
                )
            else:
                conn.execute(
                    "INSERT INTO executor_locks "
                    "(pool_id, action_id, owner, acquired_at, expires_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (pool_id, action_id, self.owner_id, now_iso, expires),
                )
            conn.commit()
        return {"acquired": True}

    def _release_lock(self, pool_id: str, action_id: Optional[str] = None) -> bool:
        with sqlite3.connect(str(self.db_path)) as conn:
            if action_id:
                cur = conn.execute(
                    "DELETE FROM executor_locks WHERE pool_id = ? AND action_id = ?",
                    (pool_id, action_id),
                )
            else:
                cur = conn.execute(
                    "DELETE FROM executor_locks WHERE pool_id = ? AND owner = ?",
                    (pool_id, self.owner_id),
                )
            conn.commit()
            return cur.rowcount > 0

    # -- recovery --------------------------------------------------------
    def recover(
        self,
        pool_id: Optional[str] = None,
        *,
        now: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Release dead leases and interrupt in-flight actions.

        An action in ``queued``/``running`` is only considered dead when its
        pool lock is missing/expired or belongs to this same owner.  Another
        live executor's lease is left untouched.  Interrupted actions are never
        re-run automatically.
        """
        now_dt = _now(now)
        now_iso = _iso(now_dt)
        interrupted: List[Dict[str, Any]] = []
        released: List[Dict[str, Any]] = []
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("BEGIN IMMEDIATE")
            if pool_id:
                locks = conn.execute(
                    "SELECT * FROM executor_locks WHERE pool_id = ?", (pool_id,)
                ).fetchall()
            else:
                locks = conn.execute("SELECT * FROM executor_locks").fetchall()
            locks_by_pool = {row["pool_id"]: row for row in locks}
            sql = "SELECT * FROM execution_actions WHERE status IN ('queued','running')"
            args: List[Any] = []
            if pool_id:
                sql += " AND pool_id = ?"
                args.append(pool_id)
            actions = conn.execute(sql, args).fetchall()
            for action in actions:
                lock = locks_by_pool.get(action["pool_id"])
                lock_dead = False
                if lock is None:
                    lock_dead = True
                else:
                    lock_expires = _parse_ts(lock["expires_at"])
                    lock_dead = lock_expires is None or lock_expires <= now_dt
                if not lock_dead:
                    continue
                detail = {}
                if action["detail_json"]:
                    try:
                        detail = json.loads(action["detail_json"])
                    except (TypeError, ValueError):
                        detail = {}
                detail["interruptedBy"] = "executor_recovery"
                detail["previousStatus"] = action["status"]
                if action["operation_id"]:
                    detail["handoffOperationStillTrackedBy"] = "handoff_executor"
                conn.execute(
                    "UPDATE execution_actions SET status = 'interrupted', "
                    "detail_json = ?, error = COALESCE(error, ?), updated_at = ?, "
                    "finished_at = ? WHERE action_id = ?",
                    (
                        json.dumps(detail, ensure_ascii=False),
                        "EXECUTOR_RESTARTED: 在执行中重启/租约失效，动作不自动续跑",
                        now_iso,
                        now_iso,
                        action["action_id"],
                    ),
                )
                interrupted.append(
                    {
                        "actionId": action["action_id"],
                        "decisionId": action["decision_id"],
                        "poolId": action["pool_id"],
                        "operationId": action["operation_id"],
                        "previousStatus": action["status"],
                    }
                )
            for row in locks:
                expires = _parse_ts(row["expires_at"])
                dead = expires is None or expires <= now_dt
                if not dead:
                    continue
                conn.execute(
                    "DELETE FROM executor_locks WHERE pool_id = ? AND owner = ?",
                    (row["pool_id"], row["owner"]),
                )
                released.append(
                    {
                        "poolId": row["pool_id"],
                        "owner": row["owner"],
                        "actionId": row["action_id"],
                    }
                )
            conn.commit()
        for item in interrupted:
            self._sync_decision(
                item["decisionId"],
                "interrupted",
                item["actionId"],
                item.get("operationId"),
                {"recoveredAt": now_iso, "previousStatus": item["previousStatus"]},
            )
        return {
            "interrupted": interrupted,
            "releasedLocks": released,
            "recoveredAt": now_iso,
            "note": "重启恢复只标记中断并释放租约，不自动重放任何执行动作",
        }

    # -- submission ------------------------------------------------------
    def submit(
        self,
        decision: Dict[str, Any],
        *,
        authorized_by: Optional[str] = None,
        confirm: bool = False,
        now: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Run gate + authorization checks and (if possible) queue execution."""
        if not isinstance(decision, dict):
            raise ExecutorError("decision 必须是对象")
        decision_id = decision.get("decision_id")
        if not decision_id:
            raise ExecutorError("decision 缺少 decision_id")
        operator = str(authorized_by or "").strip() or None
        now_dt = _now(now)
        now_iso = _iso(now_dt)
        action_id = f"act-{uuid.uuid4().hex[:12]}"

        existing = self.get_by_decision(str(decision_id))
        if existing is not None:
            return {**existing, "duplicate": True}

        pool_id = str(decision.get("pool_id") or "default")
        action_name = str((decision.get("decision") or {}).get("action") or "")
        detail: Dict[str, Any] = {
            "gate": "not_checked",
            "runtimeExecutionEnabled": runtime_execution_enabled(),
        }

        def reject(status: str, error: str, errors: Optional[List[str]] = None) -> Dict[str, Any]:
            detail["errors"] = errors or [error]
            self._insert_action(
                action_id=action_id,
                decision=decision,
                status=status,
                authorized_by=operator,
                detail=detail,
                error=error,
                now_iso=now_iso,
                finished=True,
            )
            self._sync_decision(
                str(decision_id), status, action_id, extra={"error": error}
            )
            record = self.get(action_id)
            return {**(record or {}), "duplicate": False}

        # 1. explicit authorization
        auth_errors: List[str] = []
        if confirm is not True:
            auth_errors.append("需要显式授权 confirm=true")
        if operator is None:
            auth_errors.append("需要 authorizedBy 标识授权人")
        if auth_errors:
            return reject("rejected", "AUTHORIZATION_REQUIRED: " + "；".join(auth_errors), auth_errors)

        # 2. active policy + execution gate
        active = self.registry.active(str(decision.get("policy_id") or ""))
        if active is None:
            return reject(
                "rejected",
                "NO_ACTIVE_POLICY: 策略没有已激活版本，禁止执行",
                [f"policy {decision.get('policy_id')!r} 没有 active 版本"],
            )
        import decision_center

        ok, gate_errors = decision_center.validate_for_execution(
            decision, active["policyId"], active["version"]
        )
        if not ok:
            detail["gate"] = "failed"
            detail["activePolicy"] = {
                "policyId": active["policyId"],
                "version": active["version"],
            }
            return reject(
                "rejected",
                "EXECUTION_GATE_REJECTED: " + "；".join(gate_errors),
                gate_errors,
            )
        detail["gate"] = "passed"
        detail["activePolicy"] = {
            "policyId": active["policyId"],
            "version": active["version"],
        }

        # 3. runtime permission
        if not runtime_execution_enabled():
            detail["note"] = (
                f"{RUNTIME_ENV_VAR} 未开启：授权与门禁已通过，但未创建交接意图、未写 Kubernetes"
            )
            self._insert_action(
                action_id=action_id,
                decision=decision,
                status="authorized_pending_runtime",
                authorized_by=operator,
                detail=detail,
                now_iso=now_iso,
                finished=True,
            )
            self._sync_decision(
                str(decision_id), "authorized_pending_runtime", action_id
            )
            record = self.get(action_id)
            return {**(record or {}), "duplicate": False}

        # 4. single-writer lock per pool
        lock = self._acquire_lock(pool_id, action_id, now_dt)
        if not lock.get("acquired"):
            detail["lock"] = lock
            return reject(
                "blocked",
                "CONCURRENT_EXECUTOR: 同池已有执行中的动作",
                [f"holder={lock.get('holder')}", f"actionId={lock.get('holderActionId')}"],
            )

        # 5. concrete handler: handoff intent (no direct Kubernetes write here)
        if action_name not in ("switch", "execute_job"):
            self._release_lock(pool_id, action_id)
            return reject(
                "blocked",
                f"NO_EXECUTION_HANDLER: 动作 {action_name!r} 不适用交接执行器",
            )
        target = (decision.get("decision") or {}).get("target_workload")
        target_kind = _workload_kind(target)
        if target_kind not in ("text", "video"):
            self._release_lock(pool_id, action_id)
            return reject(
                "blocked",
                "NO_HANDOFF_TARGET_MAPPING: 目标业务无法映射到推理/视频 Deployment",
                [f"target_workload={target!r}"],
            )
        uids = _handoff_uids(target_kind)
        detail["target"] = target_kind
        detail["handoff"] = uids

        try:
            import handoff_executor

            executor = handoff_executor.HandoffExecutor(
                str(self.data_dir / "handoff_executor.db")
            )
            local_now = now_dt.astimezone(timezone(timedelta(hours=8)))
            night = local_now.strftime("%Y-%m-%d")
            deadline = f"{night}T23:59:59+08:00"
            operation = executor.create_operation(
                pool_id=pool_id,
                night=night,
                mode="active",
                source_uid=uids["sourceUid"],
                target_uid=uids["targetUid"],
                policy_hash=f"decision:{decision_id}",
                deadline=deadline,
                target=uids["target"],
                reason=f"authorized:{operator}",
                request_id=str(decision_id),
                idempotency_key=f"decision:{decision_id}",
            )
        except Exception as exc:  # noqa: BLE001
            self._release_lock(pool_id, action_id)
            return reject("failed", f"HANDOFF_INTENT_FAILED: {exc}")

        if operation is None:
            self._release_lock(pool_id, action_id)
            return reject(
                "blocked",
                "HANDOFF_INTENT_REJECTED: 交接执行器拒绝创建操作（可能同池已有活动操作）",
            )

        operation_id = operation.operation_id
        self._insert_action(
            action_id=action_id,
            decision=decision,
            status="queued",
            authorized_by=operator,
            operation_id=operation_id,
            detail=detail,
            now_iso=now_iso,
        )
        self._sync_decision(
            str(decision_id), "queued", action_id, operation_id=operation_id
        )

        if self.runner is None:
            return {**(self.get(action_id) or {}), "duplicate": False}

        # 6. runner (caller-injected; only reached when runtime is enabled)
        self._update_action(
            action_id, status="running", detail=detail, now=now_dt
        )
        self._sync_decision(str(decision_id), "running", action_id, operation_id)
        try:
            outcome = self.runner(operation_id)
        except Exception as exc:  # noqa: BLE001
            self._release_lock(pool_id, action_id)
            self._update_action(
                action_id,
                status="failed",
                detail={**detail, "runner": "exception"},
                error=f"RUNNER_FAILED: {exc}",
                finished=True,
                now=now_dt,
            )
            self._sync_decision(
                str(decision_id), "failed", action_id, operation_id,
                {"error": str(exc)},
            )
            return {**(self.get(action_id) or {}), "duplicate": False}

        if isinstance(outcome, dict) and outcome.get("started") is True:
            # Asynchronous runner accepted the operation; it stays ``running``
            # (and keeps the pool lock) until completion is reported.
            detail["runner"] = outcome
            self._update_action(action_id, status="running", detail=detail, now=now_dt)
            self._sync_decision(
                str(decision_id), "running", action_id, operation_id,
                {"runner": outcome},
            )
            return {**(self.get(action_id) or {}), "duplicate": False}

        runner_failed = isinstance(outcome, dict) and outcome.get("ok") is False
        final_status = "failed" if runner_failed else "succeeded"
        detail["runner"] = outcome if isinstance(outcome, (dict, str, int, float, bool)) else str(outcome)
        self._update_action(
            action_id,
            status=final_status,
            detail=detail,
            error=(outcome.get("error") if runner_failed else None),
            finished=True,
            now=now_dt,
        )
        self._release_lock(pool_id, action_id)
        self._sync_decision(
            str(decision_id), final_status, action_id, operation_id,
            {"runner": detail.get("runner")},
        )
        return {**(self.get(action_id) or {}), "duplicate": False}

    # -- gated explicit actions (legacy tidal endpoints) -----------------
    def submit_action(
        self,
        action: str,
        *,
        pool_id: str = "default",
        policy_id: Optional[str] = None,
        authorized_by: Optional[str] = None,
        confirm: bool = False,
        detail: Optional[Dict[str, Any]] = None,
        runner: Optional[Callable[[str], Any]] = None,
        now: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Run an explicit infrastructure action behind the same gate.

        ORDER: explicit authorization -> active policy -> runtime flag ->
        per-pool single-writer lease -> audit -> runner.  ``runner`` receives
        the generated ``action_id`` so async work can report completion with
        :meth:`complete` / :meth:`complete_by_operation`.
        """
        import policy_registry

        action_name = str(action or "").strip()
        if not action_name:
            raise ExecutorError("action 必填")
        operator = str(authorized_by or "").strip() or None
        now_dt = _now(now)
        now_iso = _iso(now_dt)
        action_id = f"act-{uuid.uuid4().hex[:12]}"
        pool = str(pool_id or "default")
        requested_policy = str(policy_id or policy_registry.DEFAULT_POLICY_ID)
        detail = dict(detail or {})
        detail["gate"] = "not_checked"
        detail["runtimeExecutionEnabled"] = runtime_execution_enabled()
        detail["source"] = "authorized_action"

        synthetic = {
            "decision_id": f"action:{action_name}:{action_id}",
            "pool_id": pool,
            "policy_id": requested_policy,
            "policy_version": "",
            "decision": {"action": action_name},
        }

        def record(status: str, error: Optional[str] = None, *, finished: bool = False):
            self._insert_action(
                action_id=action_id,
                decision=synthetic,
                status=status,
                authorized_by=operator,
                detail=detail,
                error=error,
                now_iso=now_iso,
                finished=finished,
            )

        # 1. explicit authorization
        auth_errors: List[str] = []
        if confirm is not True:
            auth_errors.append("需要显式授权 confirm=true")
        if operator is None:
            auth_errors.append("需要 authorizedBy 标识授权人")
        if auth_errors:
            detail["errors"] = auth_errors
            record(
                "rejected",
                "AUTHORIZATION_REQUIRED: " + "；".join(auth_errors),
                finished=True,
            )
            return {**(self.get(action_id) or {}), "duplicate": False}

        # 2. active policy (same fact source as decision execution)
        active = self.registry.active(requested_policy)
        if active is None:
            detail["errors"] = [f"policy {requested_policy!r} 没有 active 版本"]
            record(
                "rejected",
                "NO_ACTIVE_POLICY: 策略没有已激活版本，禁止执行",
                finished=True,
            )
            return {**(self.get(action_id) or {}), "duplicate": False}
        synthetic["policy_id"] = active["policyId"]
        synthetic["policy_version"] = active["version"]
        detail["activePolicy"] = {
            "policyId": active["policyId"],
            "version": active["version"],
        }

        # 3. runtime permission
        if not runtime_execution_enabled():
            detail["note"] = (
                f"{RUNTIME_ENV_VAR} 未开启：授权与策略检查已通过，但未执行动作"
            )
            record("authorized_pending_runtime", finished=True)
            return {**(self.get(action_id) or {}), "duplicate": False}

        # 4. single-writer lease per pool
        lock = self._acquire_lock(pool, action_id, now_dt)
        if not lock.get("acquired"):
            detail["lock"] = lock
            detail["errors"] = [
                f"holder={lock.get('holder')}",
                f"actionId={lock.get('holderActionId')}",
            ]
            record("blocked", "CONCURRENT_EXECUTOR: 同池已有执行中的动作", finished=True)
            return {**(self.get(action_id) or {}), "duplicate": False}

        # 5. queue then invoke runner
        record("queued")
        if runner is None:
            return {**(self.get(action_id) or {}), "duplicate": False}

        self._update_action(action_id, status="running", detail=detail, now=now_dt)
        try:
            outcome = runner(action_id)
        except Exception as exc:  # noqa: BLE001
            self._release_lock(pool, action_id)
            self._update_action(
                action_id,
                status="failed",
                detail={**detail, "runner": "exception"},
                error=f"RUNNER_FAILED: {exc}",
                finished=True,
                now=now_dt,
            )
            return {**(self.get(action_id) or {}), "duplicate": False}

        if isinstance(outcome, dict) and outcome.get("started") is True:
            # Asynchronous runner: the background worker owns completion and
            # keeps the pool lease until it reports back via complete().
            current = self.get(action_id) or {}
            if current.get("status") == "running":
                detail["runner"] = outcome
                self._update_action(action_id, status="running", detail=detail, now=now_dt)
            return {**(self.get(action_id) or {}), "duplicate": False}

        ok, message = _outcome_ok_message(outcome)
        detail["runner"] = (
            outcome if isinstance(outcome, (dict, str, int, float, bool, list)) else str(outcome)
        )
        if ok:
            self._update_action(
                action_id, status="succeeded", detail=detail, finished=True, now=now_dt
            )
        else:
            self._update_action(
                action_id,
                status="failed",
                detail=detail,
                error=message or "ACTION_FAILED",
                finished=True,
                now=now_dt,
            )
        self._release_lock(pool, action_id)
        return {**(self.get(action_id) or {}), "duplicate": False}

    # -- lifecycle for externally consumed actions -----------------------
    def complete(
        self,
        action_id: str,
        status: str,
        *,
        detail: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None,
        now: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Mark a queued/running action terminal after external execution."""
        if status not in ("succeeded", "failed", "interrupted"):
            raise ExecutorError("complete 只接受 succeeded/failed/interrupted")
        record = self.get(action_id)
        if record is None:
            raise ExecutorError(f"动作不存在: {action_id}")
        if record["status"] in TERMINAL_STATUSES:
            return {**record, "changed": False}
        merged = dict(record.get("detail") or {})
        if detail:
            merged.update(detail)
        now_dt = _now(now)
        self._update_action(
            action_id,
            status=status,
            detail=merged,
            error=error,
            finished=True,
            now=now_dt,
        )
        self._release_lock(record["poolId"], action_id)
        self._sync_decision(
            record["decisionId"],
            status,
            action_id,
            record.get("operationId"),
            {"error": error} if error else None,
        )
        return {**(self.get(action_id) or {}), "changed": True}

    def complete_by_operation(
        self,
        operation_id: str,
        status: str,
        *,
        detail: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None,
        now: Optional[datetime] = None,
    ) -> Optional[Dict[str, Any]]:
        """Complete the active action bound to ``operation_id``.

        Called by the driver completion path so an authorized action is closed
        automatically.  Returns ``None`` when no queued/running action owns the
        operation (e.g. a legacy handoff created outside this executor).
        """
        if not operation_id:
            raise ExecutorError("operation_id 必填")
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT action_id FROM execution_actions "
                "WHERE operation_id = ? AND status IN ('queued','running') "
                "ORDER BY created_at DESC LIMIT 1",
                (str(operation_id),),
            ).fetchone()
        if row is None:
            return None
        payload = dict(detail or {})
        payload.setdefault("completedBy", "handoff_driver")
        return self.complete(row["action_id"], status, detail=payload, error=error, now=now)

    def status(self, now: Optional[datetime] = None) -> Dict[str, Any]:
        now_dt = _now(now)
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            counts = {
                row["status"]: row["count"]
                for row in conn.execute(
                    "SELECT status, COUNT(*) AS count FROM execution_actions GROUP BY status"
                ).fetchall()
            }
            locks = [dict(row) for row in conn.execute("SELECT * FROM executor_locks")]
        active_locks = []
        for lock in locks:
            expires = _parse_ts(lock["expires_at"])
            active_locks.append(
                {
                    "poolId": lock["pool_id"],
                    "actionId": lock["action_id"],
                    "owner": lock["owner"],
                    "expiresAt": lock["expires_at"],
                    "expired": expires is None or expires <= now_dt,
                }
            )
        return {
            "ownerId": self.owner_id,
            "runtimeExecutionEnabled": runtime_execution_enabled(),
            "runtimeEnvVar": RUNTIME_ENV_VAR,
            "leaseSeconds": self.lease_seconds,
            "counts": counts,
            "locks": active_locks,
        }


_executor: Optional[AuthorizedExecutor] = None


def get_authorized_executor(
    data_dir: Optional[Any] = None,
    *,
    runner: Optional[Callable[[str], Any]] = None,
) -> AuthorizedExecutor:
    """Process-wide executor (rebuilt when data_dir changes)."""
    global _executor
    resolved = str(
        Path(data_dir or os.environ.get("TRAININFER_DATA_DIR", "data")).resolve()
    )
    if _executor is None or str(_executor.data_dir.resolve()) != resolved:
        _executor = AuthorizedExecutor(data_dir=resolved, runner=runner)
    elif runner is not None:
        _executor.runner = runner
    return _executor
