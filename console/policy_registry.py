"""Versioned policy registry with explicit activation (M0/M2).

The unified decision center evaluates whatever ``policy_id`` / ``policy_version``
the caller supplies, but a *production* decision may only be executed when its
policy matches the currently **active** version (see
``decision_center.validate_for_execution``).  This module is the source of that
active version:

* ``register`` always creates/updates a ``draft`` — it never activates anything.
* ``activate`` requires ``confirm=True`` and an explicit operator identity; it
  retires the previous active version of the same ``policy_id`` atomically.
* No implicit/automatic activation path exists anywhere in the registry.
"""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any, Dict, List, Optional

from _timeutil import utc_now_iso

DEFAULT_POLICY_ID = "smart-tide"
DEFAULT_POLICY_VERSION = "v1"

# Keys understood by decision_center.evaluate's ``policy`` argument.  Unknown
# keys are kept (so strategies/experiments can carry their own knobs).
POLICY_CONFIG_KEYS = (
    "safety_margin_seconds",
    "fallback_policy",
    "billing_rate_per_gpu_hour",
    "strategy",
)


class PolicyRegistryError(ValueError):
    """Invalid registry operation (never silently ignored)."""


def _validate_policy_id(value: Any, name: str) -> str:
    text = str(value or "").strip()
    if not text or len(text) > 128 or any(ch.isspace() for ch in text):
        raise PolicyRegistryError(f"{name} 必须是非空且不含空白的字符串")
    return text


def _validate_config(config: Any) -> Dict[str, Any]:
    if not isinstance(config, dict):
        raise PolicyRegistryError("policy config 必须是 JSON 对象")
    out = dict(config)
    margin = out.get("safety_margin_seconds")
    if margin is not None:
        if isinstance(margin, bool) or not isinstance(margin, (int, float)) or margin < 0:
            raise PolicyRegistryError("safety_margin_seconds 必须是非负数")
    rate = out.get("billing_rate_per_gpu_hour")
    if rate is not None:
        if isinstance(rate, bool) or not isinstance(rate, (int, float)) or rate < 0:
            raise PolicyRegistryError("billing_rate_per_gpu_hour 必须是非负数")
    fallback = out.get("fallback_policy")
    if fallback is not None and not isinstance(fallback, str):
        raise PolicyRegistryError("fallback_policy 必须是字符串")
    return out


class PolicyRegistry:
    def __init__(self, db_path: Optional[Any] = None):
        if db_path is None:
            data_dir = Path(os.environ.get("TRAININFER_DATA_DIR", "data"))
            data_dir.mkdir(parents=True, exist_ok=True)
            db_path = data_dir / "policy_registry.db"
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self) -> None:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS policy_versions (
                    policy_id TEXT NOT NULL,
                    version TEXT NOT NULL,
                    status TEXT NOT NULL,
                    config_json TEXT NOT NULL,
                    note TEXT,
                    created_at TEXT NOT NULL,
                    created_by TEXT,
                    activated_at TEXT,
                    activated_by TEXT,
                    PRIMARY KEY (policy_id, version)
                )"""
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_policy_versions_status "
                "ON policy_versions (policy_id, status)"
            )

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "policyId": row["policy_id"],
            "version": row["version"],
            "status": row["status"],
            "config": json.loads(row["config_json"]),
            "note": row["note"],
            "createdAt": row["created_at"],
            "createdBy": row["created_by"],
            "activatedAt": row["activated_at"],
            "activatedBy": row["activated_by"],
        }

    def register(
        self,
        policy_id: str,
        version: str,
        config: Dict[str, Any],
        created_by: Optional[str] = None,
        note: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Create/replace a draft version. Never activates anything."""
        policy_id = _validate_policy_id(policy_id, "policy_id")
        version = _validate_policy_id(version, "version")
        config = _validate_config(config)
        now = utc_now_iso()
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            existing = conn.execute(
                "SELECT * FROM policy_versions WHERE policy_id = ? AND version = ?",
                (policy_id, version),
            ).fetchone()
            if existing is not None:
                if existing["status"] == "active":
                    raise PolicyRegistryError(
                        f"策略 {policy_id}@{version} 处于 active，不能被覆盖；请注册新版本"
                    )
                conn.execute(
                    "UPDATE policy_versions SET status = 'draft', config_json = ?, note = ?, "
                    "created_at = ?, created_by = ?, activated_at = NULL, activated_by = NULL "
                    "WHERE policy_id = ? AND version = ?",
                    (
                        json.dumps(config, ensure_ascii=False),
                        note,
                        now,
                        created_by,
                        policy_id,
                        version,
                    ),
                )
            else:
                conn.execute(
                    "INSERT INTO policy_versions "
                    "(policy_id, version, status, config_json, note, created_at, created_by) "
                    "VALUES (?, ?, 'draft', ?, ?, ?, ?)",
                    (
                        policy_id,
                        version,
                        json.dumps(config, ensure_ascii=False),
                        note,
                        now,
                        created_by,
                    ),
                )
            conn.commit()
            row = conn.execute(
                "SELECT * FROM policy_versions WHERE policy_id = ? AND version = ?",
                (policy_id, version),
            ).fetchone()
        return self._row_to_record(row)

    def get(self, policy_id: str, version: str) -> Optional[Dict[str, Any]]:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT * FROM policy_versions WHERE policy_id = ? AND version = ?",
                (policy_id, version),
            ).fetchone()
        return self._row_to_record(row) if row else None

    def list_versions(self, policy_id: Optional[str] = None) -> List[Dict[str, Any]]:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            if policy_id:
                rows = conn.execute(
                    "SELECT * FROM policy_versions WHERE policy_id = ? "
                    "ORDER BY (status = 'active') DESC, created_at DESC",
                    (policy_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM policy_versions "
                    "ORDER BY (status = 'active') DESC, policy_id, created_at DESC"
                ).fetchall()
        return [self._row_to_record(row) for row in rows]

    def active(self, policy_id: str = DEFAULT_POLICY_ID) -> Optional[Dict[str, Any]]:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT * FROM policy_versions WHERE policy_id = ? AND status = 'active' "
                "ORDER BY activated_at DESC LIMIT 1",
                (policy_id,),
            ).fetchone()
        return self._row_to_record(row) if row else None

    def activate(
        self,
        policy_id: str,
        version: str,
        *,
        confirm: bool = False,
        activated_by: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Explicitly activate a registered version.

        ``confirm`` must be literally ``True``; activation retires whatever
        version was active for the same ``policy_id``.
        """
        if confirm is not True:
            raise PolicyRegistryError("激活策略必须显式传入 confirm=true")
        operator = str(activated_by or "").strip()
        if not operator:
            raise PolicyRegistryError("激活策略必须提供 activatedBy（操作者标识）")
        policy_id = _validate_policy_id(policy_id, "policy_id")
        version = _validate_policy_id(version, "version")
        now = utc_now_iso()

        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.row_factory = sqlite3.Row
            target = conn.execute(
                "SELECT * FROM policy_versions WHERE policy_id = ? AND version = ?",
                (policy_id, version),
            ).fetchone()
            if target is None:
                conn.rollback()
                raise PolicyRegistryError(f"策略版本不存在: {policy_id}@{version}")
            previous = conn.execute(
                "SELECT * FROM policy_versions WHERE policy_id = ? AND status = 'active'",
                (policy_id,),
            ).fetchall()
            if target["status"] == "active" and len(previous) == 1:
                conn.rollback()
                return {
                    "changed": False,
                    "active": self._row_to_record(target),
                    "retired": [],
                }
            for row in previous:
                if row["version"] != version:
                    conn.execute(
                        "UPDATE policy_versions SET status = 'retired' "
                        "WHERE policy_id = ? AND version = ?",
                        (policy_id, row["version"]),
                    )
            conn.execute(
                "UPDATE policy_versions SET status = 'active', activated_at = ?, "
                "activated_by = ? WHERE policy_id = ? AND version = ?",
                (now, operator, policy_id, version),
            )
            conn.commit()
            active_row = conn.execute(
                "SELECT * FROM policy_versions WHERE policy_id = ? AND version = ?",
                (policy_id, version),
            ).fetchone()
        return {
            "changed": True,
            "active": self._row_to_record(active_row),
            "retired": [
                {
                    "policyId": row["policy_id"],
                    "version": row["version"],
                    "status": "retired",
                }
                for row in previous
                if row["version"] != version
            ],
        }
