#!/usr/bin/env python3
"""Version Manager for TrainInfer v2.1.

Implements model version management and canary deployment as described in SOLUTION.md section 5.
Manages model versions, service revisions, and traffic routing.
"""

import hashlib
import json
import os
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple


class VersionStatus(str, Enum):
    """Model version status."""

    REGISTERED = "registered"  # Just registered, not validated
    VALIDATED = "validated"  # Validation passed
    CANDIDATE = "candidate"  # Candidate for service
    SERVICEABLE = "serviceable"  # Ready to serve traffic
    RETIRED = "retired"  # No longer serving
    FAILED = "failed"  # Validation failed


class ServiceRevisionStatus(str, Enum):
    """Service revision status."""

    DRAFT = "draft"
    TESTING = "testing"
    CANARY = "canary"
    ACTIVE = "active"
    RETIRED = "retired"


def compute_file_sha256(path: str) -> Optional[str]:
    """Compute SHA-256 of a file's actual content.

    Issue 7 fix: digests used to be caller-supplied strings that were never
    checked against the bytes on disk, so a modified file could still match.
    Returns None when the path is empty or the file cannot be read, so
    callers can distinguish "unverified" from "verified".
    """
    if not path:
        return None
    p = Path(path)
    if not p.is_file():
        return None
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()
    except OSError:
        return None


@dataclass
class ModelVersion:
    """Model version information."""

    version_id: str
    model_name: str
    base_weight_digest: str
    fine_tune_delta_digest: Optional[str]
    tokenizer_digest: str
    template_digest: str
    precision: str  # fp16, bf16, fp8, etc.
    format: str  # safetensors, gguf, etc.

    # Conversion artifacts
    conversion_manifest_ref: Optional[str]
    conversion_digest: Optional[str]

    # Metadata
    parent_version: Optional[str]
    created_at: str

    # Source file paths (optional). When present, the manager verifies the
    # declared digests against actual file content at registration time.
    base_weight_path: Optional[str] = None
    fine_tune_delta_path: Optional[str] = None
    tokenizer_path: Optional[str] = None
    template_path: Optional[str] = None

    validated_at: Optional[str] = None
    status: VersionStatus = VersionStatus.REGISTERED

    # Validation results
    validation_errors: List[str] = None

    def __post_init__(self):
        if self.validation_errors is None:
            self.validation_errors = []

    def to_dict(self) -> Dict[str, Any]:
        return {
            "versionId": self.version_id,
            "modelName": self.model_name,
            "baseWeightDigest": self.base_weight_digest,
            "fineTuneDeltaDigest": self.fine_tune_delta_digest,
            "tokenizerDigest": self.tokenizer_digest,
            "templateDigest": self.template_digest,
            "precision": self.precision,
            "format": self.format,
            "conversionManifestRef": self.conversion_manifest_ref,
            "conversionDigest": self.conversion_digest,
            "baseWeightPath": self.base_weight_path,
            "fineTuneDeltaPath": self.fine_tune_delta_path,
            "tokenizerPath": self.tokenizer_path,
            "templatePath": self.template_path,
            "parentVersion": self.parent_version,
            "createdAt": self.created_at,
            "validatedAt": self.validated_at,
            "status": self.status.value,
            "validationErrors": self.validation_errors,
        }

    def compute_digest(self) -> str:
        """Compute combined digest of all components."""
        components = [
            self.base_weight_digest,
            self.fine_tune_delta_digest or "",
            self.tokenizer_digest,
            self.template_digest,
            self.precision,
            self.format,
        ]
        content = ":".join(components)
        return hashlib.sha256(content.encode()).hexdigest()


@dataclass
class ServiceRevision:
    """Service revision configuration."""

    revision_id: str
    service_id: str
    model_version_id: str
    runtime_digest: str
    pool_id: str

    # Configuration
    probe_ref: str
    resource_limits: Dict[str, Any]
    environment: Dict[str, str]

    # Status
    status: ServiceRevisionStatus = ServiceRevisionStatus.DRAFT

    # Traffic weights
    traffic_weight: int = 0  # 0-100

    # Metadata
    created_at: str = ""
    activated_at: Optional[str] = None
    retired_at: Optional[str] = None

    def __post_init__(self):
        if not self.created_at:
            self.created_at = datetime.utcnow().isoformat() + "Z"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "revisionId": self.revision_id,
            "serviceId": self.service_id,
            "modelVersionId": self.model_version_id,
            "runtimeDigest": self.runtime_digest,
            "poolId": self.pool_id,
            "probeRef": self.probe_ref,
            "resourceLimits": self.resource_limits,
            "environment": self.environment,
            "status": self.status.value,
            "trafficWeight": self.traffic_weight,
            "createdAt": self.createdAt,
            "activatedAt": self.activated_at,
            "retiredAt": self.retired_at,
        }


@dataclass
class TrafficRule:
    """Traffic routing rule."""

    rule_id: str
    service_id: str
    revision_id: str

    # Routing criteria
    tenant_pattern: Optional[str] = None  # Regex pattern for tenant matching
    session_pattern: Optional[str] = None  # Regex pattern for session matching

    # Weight
    weight: int = 100  # Percentage of traffic

    # Status
    is_active: bool = True

    created_at: str = ""

    def __post_init__(self):
        if not self.created_at:
            self.created_at = datetime.utcnow().isoformat() + "Z"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "ruleId": self.rule_id,
            "serviceId": self.service_id,
            "revisionId": self.revision_id,
            "tenantPattern": self.tenant_pattern,
            "sessionPattern": self.session_pattern,
            "weight": self.weight,
            "isActive": self.is_active,
            "createdAt": self.createdAt,
        }


class VersionManager:
    """Manages model versions, service revisions, and traffic routing."""

    def __init__(self, db_path: Optional[str] = None):
        if db_path is None:
            data_dir = os.environ.get("TRAININFER_DATA_DIR", "data")
            os.makedirs(data_dir, exist_ok=True)
            db_path = os.path.join(data_dir, "version_manager.db")
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        """Initialize database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Model versions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS model_versions (
                    version_id TEXT PRIMARY KEY,
                    model_name TEXT NOT NULL,
                    combined_digest TEXT UNIQUE NOT NULL,
                    version_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
            """)

            # Service revisions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS service_revisions (
                    revision_id TEXT PRIMARY KEY,
                    service_id TEXT NOT NULL,
                    model_version_id TEXT NOT NULL,
                    revision_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (model_version_id) REFERENCES model_versions (version_id)
                )
            """)

            # Traffic rules
            conn.execute("""
                CREATE TABLE IF NOT EXISTS traffic_rules (
                    rule_id TEXT PRIMARY KEY,
                    service_id TEXT NOT NULL,
                    revision_id TEXT NOT NULL,
                    rule_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (revision_id) REFERENCES service_revisions (revision_id)
                )
            """)

            # Service registry
            conn.execute("""
                CREATE TABLE IF NOT EXISTS services (
                    service_id TEXT PRIMARY KEY,
                    service_name TEXT NOT NULL,
                    description TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_versions_model_name
                ON model_versions (model_name, created_at)
            """)

            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_revisions_service
                ON service_revisions (service_id, created_at)
            """)

            conn.commit()

    def register_service(self, service_id: str, service_name: str, description: Optional[str] = None) -> bool:
        """Register a service."""
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO services
                (service_id, service_name, description, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (service_id, service_name, description, now, now),
            )
            conn.commit()
            return True

    @staticmethod
    def _verify_digests_against_files(version: "ModelVersion") -> List[str]:
        """Issue 7 fix: verify declared digests against real file content.

        Returns a list of error codes (empty when verification passes).
        Rules:
        - Path supplied + file readable + digest matches  -> verified, ok.
        - Path supplied + file unreadable                  -> PATH_UNREADABLE.
        - Path supplied + content hash differs             -> DIGEST_MISMATCH.
        - No path supplied                                 -> left unverified;
          callers that require proof must pass paths. (Registration without
          proof is still allowed for backward compatibility, but the version
          stays REGISTERED, never VALIDATED, until content is checked.)
        """
        errors: List[str] = []
        pairs = [
            ("base_weight_path", "base_weight_digest", "BASE_WEIGHT_DIGEST_MISMATCH"),
            ("fine_tune_delta_path", "fine_tune_delta_digest", "FINE_TUNE_DELTA_DIGEST_MISMATCH"),
            ("tokenizer_path", "tokenizer_digest", "TOKENIZER_DIGEST_MISMATCH"),
            ("template_path", "template_digest", "TEMPLATE_DIGEST_MISMATCH"),
        ]
        for path_attr, digest_attr, mismatch_code in pairs:
            path = getattr(version, path_attr, None)
            declared = getattr(version, digest_attr, None)
            if not path:
                continue
            actual = compute_file_sha256(path)
            if actual is None:
                errors.append(f"PATH_UNREADABLE:{path_attr}")
                continue
            if declared and actual != declared:
                errors.append(mismatch_code)
        return errors

    def register_model_version(self, version: ModelVersion) -> Tuple[bool, Optional[str]]:
        """Register a model version.

        Issue 7 fix: when a source path is supplied, the declared digest is
        verified against the actual file bytes. A mismatch or an unreadable
        file rejects registration instead of trusting the caller-supplied
        string (the old behavior let a modified file still "match").
        """
        digest_errors = self._verify_digests_against_files(version)
        if digest_errors:
            return False, digest_errors[0]

        combined_digest = version.compute_digest()
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO model_versions
                    (version_id, model_name, combined_digest, version_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        version.version_id,
                        version.model_name,
                        combined_digest,
                        json.dumps(version.to_dict()),
                        now,
                    ),
                )
                conn.commit()
                return True, None
            except sqlite3.IntegrityError:
                # Version with same digest already exists
                return False, "VERSION_ALREADY_EXISTS"

    def validate_model_version(self, version_id: str) -> Tuple[bool, List[str]]:
        """Validate a model version."""
        version = self.get_model_version(version_id)
        if not version:
            return False, ["VERSION_NOT_FOUND"]

        validation_errors = []

        # Basic validation checks
        if not version.base_weight_digest:
            validation_errors.append("MISSING_BASE_WEIGHT_DIGEST")

        if not version.tokenizer_digest:
            validation_errors.append("MISSING_TOKENIZER_DIGEST")

        if not version.precision:
            validation_errors.append("MISSING_PRECISION")

        # Issue 7 fix: content verification. A version can only reach
        # VALIDATED when every declared digest has been proven against the
        # actual file bytes. Without source paths the content is unknown, so
        # validation fails with an explicit code instead of silently passing.
        for path_attr, code in (
            ("base_weight_path", "BASE_WEIGHT_CONTENT_UNVERIFIED"),
            ("tokenizer_path", "TOKENIZER_CONTENT_UNVERIFIED"),
            ("template_path", "TEMPLATE_CONTENT_UNVERIFIED"),
        ):
            if not getattr(version, path_attr, None):
                validation_errors.append(code)
        digest_errors = self._verify_digests_against_files(version)
        validation_errors.extend(digest_errors)

        # Update version status
        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            if validation_errors:
                version.status = VersionStatus.FAILED
                version.validation_errors = validation_errors
                version.validated_at = now
            else:
                version.status = VersionStatus.VALIDATED
                version.validated_at = now

            conn.execute(
                """
                UPDATE model_versions
                SET version_json = ?
                WHERE version_id = ?
                """,
                (json.dumps(version.to_dict()), version_id),
            )
            conn.commit()

        return len(validation_errors) == 0, validation_errors

    def promote_model_version(self, version_id: str, new_status: VersionStatus) -> bool:
        """Promote model version to new status."""
        version = self.get_model_version(version_id)
        if not version:
            return False

        # Validate status transitions
        valid_transitions = {
            VersionStatus.REGISTERED: [VersionStatus.VALIDATED, VersionStatus.FAILED],
            VersionStatus.VALIDATED: [VersionStatus.CANDIDATE, VersionStatus.FAILED],
            VersionStatus.CANDIDATE: [VersionStatus.SERVICEABLE, VersionStatus.RETIRED],
            VersionStatus.SERVICEABLE: [VersionStatus.RETIRED],
            VersionStatus.RETIRED: [],
            VersionStatus.FAILED: [],
        }

        if new_status not in valid_transitions.get(version.status, []):
            return False

        version.status = new_status

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                UPDATE model_versions
                SET version_json = ?
                WHERE version_id = ?
                """,
                (json.dumps(version.to_dict()), version_id),
            )
            conn.commit()

        return True

    def get_model_version(self, version_id: str) -> Optional[ModelVersion]:
        """Get model version by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT version_json FROM model_versions WHERE version_id = ?",
                (version_id,),
            )

            row = cursor.fetchone()
            if row:
                version_dict = json.loads(row["version_json"])
                return ModelVersion(
                    version_id=version_dict["versionId"],
                    model_name=version_dict["modelName"],
                    base_weight_digest=version_dict["baseWeightDigest"],
                    fine_tune_delta_digest=version_dict["fineTuneDeltaDigest"],
                    tokenizer_digest=version_dict["tokenizerDigest"],
                    template_digest=version_dict["templateDigest"],
                    precision=version_dict["precision"],
                    format=version_dict["format"],
                    conversion_manifest_ref=version_dict["conversionManifestRef"],
                    conversion_digest=version_dict["conversionDigest"],
                    base_weight_path=version_dict.get("baseWeightPath"),
                    fine_tune_delta_path=version_dict.get("fineTuneDeltaPath"),
                    tokenizer_path=version_dict.get("tokenizerPath"),
                    template_path=version_dict.get("templatePath"),
                    parent_version=version_dict["parentVersion"],
                    created_at=version_dict["createdAt"],
                    validated_at=version_dict["validatedAt"],
                    status=VersionStatus(version_dict["status"]),
                    validation_errors=version_dict["validationErrors"],
                )
            return None

    def get_model_versions(
        self, model_name: Optional[str] = None, status: Optional[VersionStatus] = None, limit: int = 100
    ) -> List[ModelVersion]:
        """Get model versions with optional filters."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = "SELECT version_json FROM model_versions WHERE 1=1"
            params = []

            if model_name:
                query += " AND model_name = ?"
                params.append(model_name)

            # Note: status filtering would require parsing JSON, which is complex
            # For now, we'll filter in Python after retrieval

            query += " ORDER BY created_at DESC LIMIT ?"
            params.append(limit * 2)  # Get more to account for filtering

            cursor = conn.execute(query, params)
            versions = []

            for row in cursor.fetchall():
                version_dict = json.loads(row["version_json"])
                version = ModelVersion(
                    version_id=version_dict["versionId"],
                    model_name=version_dict["modelName"],
                    base_weight_digest=version_dict["baseWeightDigest"],
                    fine_tune_delta_digest=version_dict["fineTuneDeltaDigest"],
                    tokenizer_digest=version_dict["tokenizerDigest"],
                    template_digest=version_dict["templateDigest"],
                    precision=version_dict["precision"],
                    format=version_dict["format"],
                    conversion_manifest_ref=version_dict["conversionManifestRef"],
                    conversion_digest=version_dict["conversionDigest"],
                    base_weight_path=version_dict.get("baseWeightPath"),
                    fine_tune_delta_path=version_dict.get("fineTuneDeltaPath"),
                    tokenizer_path=version_dict.get("tokenizerPath"),
                    template_path=version_dict.get("templatePath"),
                    parent_version=version_dict["parentVersion"],
                    created_at=version_dict["createdAt"],
                    validated_at=version_dict["validatedAt"],
                    status=VersionStatus(version_dict["status"]),
                    validation_errors=version_dict["validationErrors"],
                )

                # Apply status filter
                if status is None or version.status == status:
                    versions.append(version)

                if len(versions) >= limit:
                    break

            return versions

    def create_service_revision(self, revision: ServiceRevision) -> Tuple[bool, Optional[str]]:
        """Create a service revision."""
        # Check if model version exists and is serviceable
        version = self.get_model_version(revision.model_version_id)
        if not version:
            return False, "MODEL_VERSION_NOT_FOUND"

        if version.status != VersionStatus.SERVICEABLE:
            return False, "MODEL_VERSION_NOT_SERVICEABLE"

        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO service_revisions
                    (revision_id, service_id, model_version_id, revision_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        revision.revision_id,
                        revision.service_id,
                        revision.model_version_id,
                        json.dumps(revision.to_dict()),
                        now,
                    ),
                )
                conn.commit()
                return True, None
            except sqlite3.IntegrityError:
                return False, "REVISION_ALREADY_EXISTS"

    def get_service_revision(self, revision_id: str) -> Optional[ServiceRevision]:
        """Get service revision by ID."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                "SELECT revision_json FROM service_revisions WHERE revision_id = ?",
                (revision_id,),
            )

            row = cursor.fetchone()
            if row:
                revision_dict = json.loads(row["revision_json"])
                return ServiceRevision(
                    revision_id=revision_dict["revisionId"],
                    service_id=revision_dict["serviceId"],
                    model_version_id=revision_dict["modelVersionId"],
                    runtime_digest=revision_dict["runtimeDigest"],
                    pool_id=revision_dict["poolId"],
                    probe_ref=revision_dict["probeRef"],
                    resource_limits=revision_dict["resourceLimits"],
                    environment=revision_dict["environment"],
                    status=ServiceRevisionStatus(revision_dict["status"]),
                    traffic_weight=revision_dict["trafficWeight"],
                    created_at=revision_dict["createdAt"],
                    activated_at=revision_dict["activatedAt"],
                    retired_at=revision_dict["retiredAt"],
                )
            return None

    def get_service_revisions(
        self, service_id: str, status: Optional[ServiceRevisionStatus] = None, limit: int = 100
    ) -> List[ServiceRevision]:
        """Get service revisions for a service."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            query = """
                SELECT revision_json FROM service_revisions
                WHERE service_id = ?
                ORDER BY created_at DESC LIMIT ?
            """

            cursor = conn.execute(query, (service_id, limit * 2))
            revisions = []

            for row in cursor.fetchall():
                revision_dict = json.loads(row["revision_json"])
                revision = ServiceRevision(
                    revision_id=revision_dict["revisionId"],
                    service_id=revision_dict["serviceId"],
                    model_version_id=revision_dict["modelVersionId"],
                    runtime_digest=revision_dict["runtimeDigest"],
                    pool_id=revision_dict["poolId"],
                    probe_ref=revision_dict["probeRef"],
                    resource_limits=revision_dict["resourceLimits"],
                    environment=revision_dict["environment"],
                    status=ServiceRevisionStatus(revision_dict["status"]),
                    traffic_weight=revision_dict["trafficWeight"],
                    created_at=revision_dict["createdAt"],
                    activated_at=revision_dict["activatedAt"],
                    retired_at=revision_dict["retiredAt"],
                )

                # Apply status filter
                if status is None or revision.status == status:
                    revisions.append(revision)

                if len(revisions) >= limit:
                    break

            return revisions

    def update_traffic_weights(
        self, service_id: str, weights: Dict[str, int], reason: str
    ) -> Tuple[bool, Optional[str]]:
        """Update traffic weights for service revisions."""
        # Validate weights sum to 100
        total_weight = sum(weights.values())
        if total_weight != 100:
            return False, f"WEIGHTS_MUST_SUM_TO_100_GOT_{total_weight}"

        # Get all revisions for the service
        revisions = self.get_service_revisions(service_id)
        revision_map = {r.revision_id: r for r in revisions}

        # Update each revision
        with sqlite3.connect(self.db_path) as conn:
            for revision_id, weight in weights.items():
                if revision_id not in revision_map:
                    return False, f"REVISION_NOT_FOUND_{revision_id}"

                revision = revision_map[revision_id]
                revision.traffic_weight = weight

                conn.execute(
                    """
                    UPDATE service_revisions
                    SET revision_json = ?
                    WHERE revision_id = ?
                    """,
                    (json.dumps(revision.to_dict()), revision_id),
                )

            conn.commit()

        return True, None

    def create_traffic_rule(self, rule: TrafficRule) -> Tuple[bool, Optional[str]]:
        """Create a traffic routing rule."""
        # Check if revision exists
        revision = self.get_service_revision(rule.revision_id)
        if not revision:
            return False, "REVISION_NOT_FOUND"

        now = datetime.utcnow().isoformat() + "Z"

        with sqlite3.connect(self.db_path) as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO traffic_rules
                    (rule_id, service_id, revision_id, rule_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        rule.rule_id,
                        rule.service_id,
                        rule.revision_id,
                        json.dumps(rule.to_dict()),
                        now,
                    ),
                )
                conn.commit()
                return True, None
            except sqlite3.IntegrityError:
                return False, "RULE_ALREADY_EXISTS"

    def get_traffic_rules(self, service_id: str) -> List[TrafficRule]:
        """Get traffic rules for a service."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row

            cursor = conn.execute(
                """
                SELECT rule_json FROM traffic_rules
                WHERE service_id = ? AND is_active = 1
                ORDER BY created_at
                """,
                (service_id,),
            )

            rules = []
            for row in cursor.fetchall():
                rule_dict = json.loads(row["rule_json"])
                rules.append(
                    TrafficRule(
                        rule_id=rule_dict["ruleId"],
                        service_id=rule_dict["serviceId"],
                        revision_id=rule_dict["revisionId"],
                        tenant_pattern=rule_dict["tenantPattern"],
                        session_pattern=rule_dict["sessionPattern"],
                        weight=rule_dict["weight"],
                        is_active=rule_dict["isActive"],
                        created_at=rule_dict["createdAt"],
                    )
                )

            return rules

    def get_routing_decision(
        self, service_id: str, tenant_id: Optional[str] = None, session_id: Optional[str] = None
    ) -> Optional[str]:
        """Get routing decision for a request."""
        # Get all active traffic rules for the service
        rules = self.get_traffic_rules(service_id)

        if not rules:
            # No rules, use default revision (highest traffic weight)
            revisions = self.get_service_revisions(service_id, ServiceRevisionStatus.ACTIVE)
            if revisions:
                # Return revision with highest weight
                return max(revisions, key=lambda r: r.traffic_weight).revision_id
            return None

        # Apply rules in order
        for rule in rules:
            # Check tenant pattern
            if rule.tenant_pattern and tenant_id:
                import re
                if not re.match(rule.tenant_pattern, tenant_id):
                    continue

            # Check session pattern
            if rule.session_pattern and session_id:
                import re
                if not re.match(rule.session_pattern, session_id):
                    continue

            # Rule matched
            return rule.revision_id

        # No rules matched, use default
        revisions = self.get_service_revisions(service_id, ServiceRevisionStatus.ACTIVE)
        if revisions:
            return max(revisions, key=lambda r: r.traffic_weight).revision_id

        return None


# Global singleton
_manager: Optional[VersionManager] = None


def get_version_manager(db_path: Optional[str] = None) -> VersionManager:
    """Get or create the global VersionManager instance."""
    global _manager
    if _manager is None:
        _manager = VersionManager(db_path)
    return _manager