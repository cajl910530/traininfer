"""Device profiling and capacity recommendation for TrainInfer v2.0.

Implements heterogeneous device profiling, capacity scoring, and recommendation engine.
Supports mixed device pools (NVIDIA/Hygon) with performance normalization.
"""

import json
import math
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional


class DeviceProfiler:
    """Manages device profiling and capacity recommendation."""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Device profiles table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS device_profiles (
                    profile_id TEXT PRIMARY KEY,
                    device_model TEXT NOT NULL,
                    vendor TEXT NOT NULL,
                    vram_gb REAL NOT NULL,
                    compute_capability TEXT,
                    peak_rps REAL,
                    qualified_rps REAL,
                    latency_p50_ms REAL,
                    latency_p99_ms REAL,
                    power_watts REAL,
                    normalized_score REAL,
                    benchmark_data TEXT,
                    source TEXT NOT NULL DEFAULT 'measured',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # 迁移：旧库缺少 source 列时补齐（历史行按 measured 处理，
            # 但 seed 脚本写入的行必须显式标注，见 register_device_profile）。
            existing = {row[1] for row in conn.execute("PRAGMA table_info(device_profiles)")}
            if "source" not in existing:
                conn.execute(
                    "ALTER TABLE device_profiles ADD COLUMN source TEXT NOT NULL DEFAULT 'measured'"
                )

            # Capacity recommendations
            conn.execute("""
                CREATE TABLE IF NOT EXISTS capacity_recommendations (
                    recommendation_id TEXT PRIMARY KEY,
                    target_rps REAL NOT NULL,
                    model TEXT NOT NULL,
                    device_pool TEXT NOT NULL,
                    recommended_devices TEXT NOT NULL,
                    estimated_replicas INTEGER NOT NULL,
                    confidence REAL NOT NULL,
                    reasoning TEXT NOT NULL,
                    alternatives TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Performance baselines
            conn.execute("""
                CREATE TABLE IF NOT EXISTS performance_baselines (
                    baseline_id TEXT PRIMARY KEY,
                    model TEXT NOT NULL,
                    device_model TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    qualified_rps REAL NOT NULL,
                    sample_count INTEGER NOT NULL,
                    confidence_interval REAL,
                    measured_at TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_device_profiles_model
                ON device_profiles(device_model, vendor)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_baselines_model_device
                ON performance_baselines(model, device_model)
            """)

    def register_device_profile(
        self,
        profile_id: str,
        device_model: str,
        vendor: str,
        vram_gb: float,
        compute_capability: Optional[str] = None,
        peak_rps: Optional[float] = None,
        qualified_rps: Optional[float] = None,
        latency_p50_ms: Optional[float] = None,
        latency_p99_ms: Optional[float] = None,
        power_watts: Optional[float] = None,
        benchmark_data: Optional[Dict] = None,
        source: str = "measured",
    ) -> Dict:
        """Register a device profile with performance characteristics.

        ``source`` must be one of ``measured`` / ``estimated`` / ``demo``.
        Only ``measured`` profiles may enter capacity recommendation.
        """
        if source not in ("measured", "estimated", "demo"):
            raise ValueError(f"invalid source {source!r}")
        now = datetime.now(timezone.utc).isoformat()

        # Calculate normalized score (relative to baseline)
        normalized_score = self._calculate_normalized_score(
            vendor=vendor,
            peak_rps=peak_rps,
            qualified_rps=qualified_rps,
            vram_gb=vram_gb,
        )

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO device_profiles
                   (profile_id, device_model, vendor, vram_gb, compute_capability,
                    peak_rps, qualified_rps, latency_p50_ms, latency_p99_ms,
                    power_watts, normalized_score, benchmark_data, source,
                    created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (profile_id, device_model, vendor, vram_gb, compute_capability,
                 peak_rps, qualified_rps, latency_p50_ms, latency_p99_ms,
                 power_watts, normalized_score,
                 json.dumps(benchmark_data) if benchmark_data else None,
                 source, now, now)
            )

        return {
            "profileId": profile_id,
            "deviceModel": device_model,
            "vendor": vendor,
            "vramGb": vram_gb,
            "normalizedScore": normalized_score,
            "source": source,
        }

    def _calculate_normalized_score(
        self,
        vendor: str,
        peak_rps: Optional[float],
        qualified_rps: Optional[float],
        vram_gb: float,
    ) -> Optional[float]:
        """Score a device from measured attributes only.

        Earlier versions multiplied the score by a vendor coefficient
        (``nvidia`` 1.0, ``hygon`` 0.7, others 0.8). That is a fabricated
        performance claim for hardware nobody had measured — exactly what
        P3-6 forbids. The score now uses throughput and VRAM only, and returns
        ``None`` when no throughput has been measured, because "no evidence"
        must not look like "slow".
        """
        throughput = qualified_rps if qualified_rps is not None else peak_rps
        if throughput is None:
            return None
        # 50 req/s of qualified throughput and 80GB are the reference points;
        # both factors saturate at 1.0 so the score stays in 0..10.
        throughput_factor = min(max(float(throughput), 0.0) / 50.0, 1.0)
        vram_factor = min(max(float(vram_gb), 0.0) / 80.0, 1.0)
        return round(10.0 * (0.7 * throughput_factor + 0.3 * vram_factor), 3)

    def list_device_profiles(self, vendor: Optional[str] = None) -> List[Dict]:
        """List device profiles with optional vendor filter."""
        query = "SELECT * FROM device_profiles"
        params = []

        if vendor:
            query += " WHERE vendor = ?"
            params.append(vendor)

        query += " ORDER BY normalized_score DESC"

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            profiles = []
            for row in rows:
                profile = dict(row)
                if profile.get("benchmark_data"):
                    profile["benchmark_data"] = json.loads(profile["benchmark_data"])
                profiles.append(profile)

            return profiles

    def record_baseline(
        self,
        baseline_id: str,
        model: str,
        device_model: str,
        config_hash: str,
        qualified_rps: float,
        sample_count: int = 1,
        confidence_interval: Optional[float] = None,
    ) -> Dict:
        """Record a performance baseline for model+device combination."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO performance_baselines
                   (baseline_id, model, device_model, config_hash,
                    qualified_rps, sample_count, confidence_interval, measured_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (baseline_id, model, device_model, config_hash,
                 qualified_rps, sample_count, confidence_interval, now)
            )

        return {
            "baselineId": baseline_id,
            "model": model,
            "deviceModel": device_model,
            "qualifiedRps": qualified_rps,
        }

    def get_baseline(
        self,
        model: str,
        device_model: str,
    ) -> Optional[Dict]:
        """Get performance baseline for model+device combination."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM performance_baselines
                   WHERE model = ? AND device_model = ?
                   ORDER BY measured_at DESC LIMIT 1""",
                (model, device_model)
            )
            row = cursor.fetchone()

            if not row:
                return None

            return dict(row)

    def recommend_capacity(
        self,
        target_rps: float,
        model: str,
        device_pool: List[str],
        reserve_ratio: float = 0.7,
    ) -> Dict:
        """Recommend device allocation for target RPS.

        Args:
            target_rps: Target requests per second
            model: Model name
            device_pool: List of device models in the pool
            reserve_ratio: Reserve ratio (0.7 = 70% utilization)

        Returns:
            Dict with recommendation and alternatives
        """
        # Get all device profiles
        profiles = self.list_device_profiles()

        # Filter by device pool
        available_profiles = [p for p in profiles if p["device_model"] in device_pool]

        if not available_profiles:
            return {
                "recommendation": None,
                "reason": f"No profiles found for devices: {device_pool}",
            }

        # 数据可信度门禁：只有实测画像可以进入自动选型。demo / estimated
        # 画像（典型来源：seed 脚本、厂商系数估算）一律排除，并在返回值中
        # 说明被排除的设备，避免"缺少证据"被静默当成"不推荐"。
        excluded = [
            {"deviceModel": p["device_model"], "source": p.get("source", "measured")}
            for p in available_profiles
            if p.get("source", "measured") != "measured"
        ]
        available_profiles = [
            p for p in available_profiles if p.get("source", "measured") == "measured"
        ]
        if not available_profiles:
            return {
                "recommendation": None,
                "reason": "缺少实测证据：候选设备画像均非 measured，禁止自动选型",
                "excluded": excluded,
            }

        # Get baselines for each device
        candidates = []
        for profile in available_profiles:
            device_model = profile["device_model"]
            baseline = self.get_baseline(model, device_model)

            if not baseline:
                continue

            qualified_rps = baseline["qualified_rps"]
            sample_count = baseline["sample_count"]

            # Calculate required replicas.
            # Issue 8 fix: the old formula int(target/stable) + 1 always added
            # a spare replica even when the division came out exact, so an
            # exactly-satisfied target (e.g. 140 RPS with 70 RPS per replica)
            # recommended 3 replicas instead of 2. Use ceil, which is the
            # contract from SOLUTION.md (副本初估 = ceil(目标 RPS /
            # (单副本稳定达标 RPS × 预留后比例))).
            stable_rps = qualified_rps * reserve_ratio
            if stable_rps > 0:
                replicas = max(1, int(math.ceil(target_rps / stable_rps)))
            else:
                replicas = None

            # Confidence based on sample count
            confidence = min(sample_count / 10.0, 1.0)

            candidates.append({
                "deviceModel": device_model,
                "vendor": profile["vendor"],
                "normalizedScore": profile["normalized_score"],
                "qualifiedRps": qualified_rps,
                "stableRps": stable_rps,
                "estimatedReplicas": replicas,
                "sampleCount": sample_count,
                "confidence": confidence,
            })

        if not candidates:
            return {
                "recommendation": None,
                "reason": f"No baselines found for model {model} on devices {device_pool}",
                "excluded": excluded,
            }

        # Sort by efficiency (replicas * score)
        # None score means "no measured throughput", which sorts last rather
        # than crashing or pretending to be 0.
        candidates.sort(key=lambda x: (
            x["estimatedReplicas"] or 999,
            -(x["normalizedScore"] if x["normalizedScore"] is not None else -1.0),
        ))

        # Generate recommendation
        best = candidates[0]
        reasoning = self._generate_reasoning(best, target_rps, reserve_ratio)

        recommendation = {
            "targetRps": target_rps,
            "model": model,
            "devicePool": device_pool,
            "recommendedDevices": [best["deviceModel"]],
            "estimatedReplicas": best["estimatedReplicas"],
            "confidence": best["confidence"],
            "reasoning": reasoning,
            "alternatives": candidates[1:4],  # Top 3 alternatives
            "excluded": excluded,
            "source": "measured",
        }

        # Store recommendation
        now = datetime.now(timezone.utc).isoformat()
        recommendation_id = f"rec-{int(time.time())}"

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO capacity_recommendations
                   (recommendation_id, target_rps, model, device_pool,
                    recommended_devices, estimated_replicas, confidence,
                    reasoning, alternatives, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (recommendation_id, target_rps, model, json.dumps(device_pool),
                 json.dumps(recommendation["recommendedDevices"]),
                 best["estimatedReplicas"], best["confidence"],
                 reasoning, json.dumps(candidates[1:4]), now)
            )

        recommendation["recommendationId"] = recommendation_id

        return recommendation

    def _generate_reasoning(
        self,
        candidate: Dict,
        target_rps: float,
        reserve_ratio: float,
    ) -> str:
        """Generate human-readable reasoning for recommendation."""
        device = candidate["deviceModel"]
        vendor = candidate["vendor"]
        score = candidate["normalizedScore"]
        qualified_rps = candidate["qualifiedRps"]
        replicas = candidate["estimatedReplicas"]
        confidence = candidate["confidence"]

        score_text = f"归一化评分 {score:.1f}/10" if score is not None else "归一化评分不可用（缺少实测吞吐）"
        reasoning = f"推荐 {device} ({vendor})，{score_text}。"
        reasoning += f" 达标吞吐 {qualified_rps:.1f} req/s，"
        reasoning += f"预留比例 {reserve_ratio*100:.0f}% 下需要 {replicas} 个副本。"
        reasoning += f" 置信度 {confidence*100:.0f}%（基于 {candidate['sampleCount']} 个样本）。"

        return reasoning

    def compare_devices(
        self,
        model: str,
        device_models: List[str],
    ) -> Dict:
        """Compare performance across multiple devices for a model."""
        comparisons = []

        for device_model in device_models:
            profile = None
            profiles = self.list_device_profiles(vendor=None)
            for p in profiles:
                if p["device_model"] == device_model:
                    profile = p
                    break

            baseline = self.get_baseline(model, device_model)

            if not profile or not baseline:
                continue

            comparisons.append({
                "deviceModel": device_model,
                "vendor": profile["vendor"],
                "vramGb": profile["vram_gb"],
                "normalizedScore": profile["normalized_score"],
                "qualifiedRps": baseline["qualified_rps"],
                "sampleCount": baseline["sample_count"],
            })

        # Sort by score
        comparisons.sort(key=lambda x: -x["normalizedScore"])

        return {
            "model": model,
            "deviceModels": device_models,
            "comparisons": comparisons,
            "count": len(comparisons),
        }


# Global instance
_device_profiler: Optional[DeviceProfiler] = None


def get_device_profiler(db_path: Path) -> DeviceProfiler:
    """Get or create the global device profiler instance.

    The cached instance is rebuilt when a different ``db_path`` is requested;
    silently keeping the first path made secondary databases read as empty.
    """
    global _device_profiler
    target = Path(db_path)
    if _device_profiler is None or Path(_device_profiler.db_path) != target:
        _device_profiler = DeviceProfiler(target)
    return _device_profiler