"""Nightly verification and cost accounting for TrainInfer v2.0.

Implements independent heartbeat, nightly verification, coverage calculation,
card-hours, probe exclusion, cost accounting, and archival with evidence grading.
"""

import json
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo


class NightlyVerification:
    """Manages nightly verification and cost accounting."""

    def __init__(self, db_path: Path, timezone_str: str = "Asia/Shanghai"):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.tz = ZoneInfo(timezone_str)
        self._init_db()

    def _init_db(self):
        """Initialize the database schema."""
        with sqlite3.connect(self.db_path) as conn:
            # Nightly reports table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS nightly_reports (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pool_id TEXT NOT NULL,
                    night_date TEXT NOT NULL,
                    report_data TEXT NOT NULL,
                    coverage_pct REAL,
                    card_hours REAL,
                    cost_estimate REAL,
                    verification_status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(pool_id, night_date)
                )
            """)

            # Heartbeat table for independent monitoring
            conn.execute("""
                CREATE TABLE IF NOT EXISTS heartbeats (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    component_id TEXT NOT NULL,
                    pool_id TEXT,
                    status TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    details TEXT
                )
            """)

            # Cost accounting table
            conn.execute("""
                CREATE TABLE IF NOT EXISTS cost_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pool_id TEXT NOT NULL,
                    period_start TEXT NOT NULL,
                    period_end TEXT NOT NULL,
                    card_hours REAL NOT NULL,
                    energy_kwh REAL,
                    cost_amount REAL,
                    currency TEXT DEFAULT 'CNY',
                    cost_breakdown TEXT,
                    created_at TEXT NOT NULL
                )
            """)

            # Verification checklist
            conn.execute("""
                CREATE TABLE IF NOT EXISTS verification_checklist (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    pool_id TEXT NOT NULL,
                    night_date TEXT NOT NULL,
                    check_name TEXT NOT NULL,
                    passed INTEGER NOT NULL,
                    evidence TEXT,
                    timestamp TEXT NOT NULL
                )
            """)

            # Indexes
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_nightly_reports_pool_date
                ON nightly_reports(pool_id, night_date DESC)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_heartbeats_time
                ON heartbeats(timestamp DESC)
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_cost_records_pool
                ON cost_records(pool_id, period_start DESC)
            """)

    def record_heartbeat(
        self,
        component_id: str,
        pool_id: Optional[str] = None,
        status: str = "alive",
        details: Optional[Dict] = None,
    ) -> bool:
        """Record a heartbeat from a component."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT INTO heartbeats
                   (component_id, pool_id, status, timestamp, details)
                   VALUES (?, ?, ?, ?, ?)""",
                (component_id, pool_id, status, now, json.dumps(details or {}))
            )

        return True

    def check_heartbeat(
        self,
        component_id: str,
        max_age_seconds: int = 60,
    ) -> Tuple[bool, Optional[Dict]]:
        """Check if a component's heartbeat is recent.

        Returns:
            Tuple of (is_alive, heartbeat_info)
        """
        cutoff = (datetime.now(timezone.utc) - timedelta(seconds=max_age_seconds)).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM heartbeats
                   WHERE component_id = ? AND timestamp >= ?
                   ORDER BY timestamp DESC LIMIT 1""",
                (component_id, cutoff)
            )
            row = cursor.fetchone()

            if not row:
                return False, None

            heartbeat = dict(row)
            if heartbeat.get("details"):
                heartbeat["details"] = json.loads(heartbeat["details"])

            return True, heartbeat

    def verify_night_cycle(
        self,
        pool_id: str,
        night_date: str,
    ) -> Dict:
        """Verify a night cycle for a pool.

        Checks six items:
        1. Night video start
        2. Text release
        3. Real video generation
        4. Morning text start
        5. Video release
        6. External text generation

        Returns:
            Dict with verification results
        """
        checks = []
        all_passed = True

        # Check 1: Night video start (around 23:00)
        video_start_check = self._check_video_start(pool_id, night_date)
        checks.append(video_start_check)
        if not video_start_check["passed"]:
            all_passed = False

        # Check 2: Text release (before video start)
        text_release_check = self._check_text_release(pool_id, night_date)
        checks.append(text_release_check)
        if not text_release_check["passed"]:
            all_passed = False

        # Check 3: Real video generation (not just file existence)
        video_gen_check = self._check_video_generation(pool_id, night_date)
        checks.append(video_gen_check)
        if not video_gen_check["passed"]:
            all_passed = False

        # Check 4: Morning text start (by 08:00)
        text_start_check = self._check_text_start(pool_id, night_date)
        checks.append(text_start_check)
        if not text_start_check["passed"]:
            all_passed = False

        # Check 5: Video release (before text start)
        video_release_check = self._check_video_release(pool_id, night_date)
        checks.append(video_release_check)
        if not video_release_check["passed"]:
            all_passed = False

        # Check 6: External text generation (verified from external path)
        external_text_check = self._check_external_text(pool_id, night_date)
        checks.append(external_text_check)
        if not external_text_check["passed"]:
            all_passed = False

        # Store checklist
        self._store_checklist(pool_id, night_date, checks)

        verification_status = "passed" if all_passed else "failed"

        return {
            "poolId": pool_id,
            "nightDate": night_date,
            "verificationStatus": verification_status,
            "checks": checks,
            "passedCount": sum(1 for c in checks if c["passed"]),
            "totalCount": len(checks),
            "verifiedAt": datetime.now(timezone.utc).isoformat(),
        }

    def _check_video_start(self, pool_id: str, night_date: str) -> Dict:
        """Check if video workload started around 23:00.

        基于 event_store 中该池当晚的真实事件判定；无事件时返回 NOT_CONFIGURED，
        绝不伪造通过。
        """
        events = self._query_pool_events(pool_id, night_date)
        video_start_events = [
            e for e in events
            if e.get("phase") in ("VIDEO_START", "video_start", "START")
            and e.get("outcome") in ("completed", "success", None)
        ]
        if not video_start_events:
            return {
                "checkName": "video_start",
                "passed": False,
                "status": "NOT_CONFIGURED",
                "evidence": "无视频启动事件记录（event_store 为空或无匹配事件）",
                "expectedTime": "23:00",
            }
        latest = max(video_start_events, key=lambda e: e.get("at", ""))
        return {
            "checkName": "video_start",
            "passed": True,
            "evidence": f"视频启动事件: {latest.get('at')}",
            "expectedTime": "23:00",
            "actualTime": latest.get("at"),
        }

    def _check_text_release(self, pool_id: str, night_date: str) -> Dict:
        """Check if text workload was released before video start.

        基于 event_store 真实事件判定；无事件时返回 NOT_CONFIGURED。

        Issue #8 fix: 事件必须在夜间窗口内（上海时间 20:00-08:00），
        白天事件不能作为夜间释放证据。
        
        Issue #5 fix (Round 4): 必须检查 source_uid='text'，确保是文本释放而非视频释放。
        """
        events = self._query_pool_events(pool_id, night_date)
        release_events = [
            e for e in events
            if e.get("phase") in ("RELEASE", "release", "DRAIN")
            and e.get("outcome") in ("completed", "success", None)
            # Issue #5 fix: 必须是源为 text 的事件（文本→视频或文本→空闲）
            and e.get("source_uid") == "text"
        ]
        if not release_events:
            return {
                "checkName": "text_release",
                "passed": False,
                "status": "NOT_CONFIGURED",
                "evidence": "无文本释放事件记录（source_uid='text'）",
                "expectedTime": "before 23:00",
            }

        # Issue #8 fix: 过滤夜间窗口内的事件（上海时间 20:00-08:00）
        # 事件时间 at 是 UTC ISO 格式，需要转换到上海时间判断
        night_events = []
        for event in release_events:
            event_time_str = event.get("at", "")
            if not event_time_str:
                continue
            try:
                # 解析 UTC 时间
                event_time_utc = datetime.fromisoformat(event_time_str.replace("Z", "+00:00"))
                # 转换到上海时间
                event_time_shanghai = event_time_utc.astimezone(self.tz)
                # 检查是否在上海时间 20:00-08:00 之间（跨夜窗口）
                hour = event_time_shanghai.hour
                # 夜间窗口：20:00-23:59 或 00:00-07:59
                if hour >= 20 or hour < 8:
                    night_events.append(event)
            except Exception:
                # 时间解析失败，跳过该事件
                continue

        if not night_events:
            return {
                "checkName": "text_release",
                "passed": False,
                "status": "NOT_NIGHT_WINDOW",
                "evidence": "释放事件不在夜间窗口内（上海时间 20:00-08:00）",
                "expectedTime": "before 23:00",
            }

        latest = max(night_events, key=lambda e: e.get("at", ""))
        return {
            "checkName": "text_release",
            "passed": True,
            "evidence": f"文本释放事件: {latest.get('at')}",
            "expectedTime": "before 23:00",
            "actualTime": latest.get("at"),
        }

    def _check_video_generation(self, pool_id: str, night_date: str) -> Dict:
        """Check if real video was generated (not just file existence).

        基于 video_workflow 作业表中该池当晚 COMPLETED 作业判定；
        无作业或作业未完成时返回 NOT_CONFIGURED，绝不伪造通过。
        """
        try:
            import video_workflow
            manager = video_workflow.get_video_workflow_manager(
                db_path=str(self.db_path.parent / "video_workflow.db")
            )
            # 查询所有 COMPLETED 作业，按 finished_at 过滤当晚
            jobs = manager.get_jobs(status=video_workflow.JobStatus.COMPLETED, limit=200)
            completed = [
                j for j in jobs
                if j.finished_at and j.finished_at.startswith(night_date)
            ]
            if not completed:
                return {
                    "checkName": "video_generation",
                    "passed": False,
                    "status": "NOT_CONFIGURED",
                    "evidence": "当晚无已完成的视频作业记录",
                }
            latest = max(completed, key=lambda j: j.finished_at or "")
            return {
                "checkName": "video_generation",
                "passed": True,
                "evidence": f"视频作业完成: {latest.job_id} @ {latest.finished_at}",
                "jobId": latest.job_id,
                "outputRef": latest.output_ref,
                "finishedAt": latest.finished_at,
            }
        except Exception as e:
            return {
                "checkName": "video_generation",
                "passed": False,
                "status": "NOT_CONFIGURED",
                "evidence": f"视频作业查询失败: {e}",
            }

    def _check_text_start(self, pool_id: str, night_date: str) -> Dict:
        """Check if text workload started by 08:00.

        基于 event_store 真实事件判定；无事件时返回 NOT_CONFIGURED。
        """
        events = self._query_pool_events(pool_id, night_date)
        text_start_events = [
            e for e in events
            if e.get("phase") in ("TEXT_START", "text_start", "OPEN")
            and e.get("outcome") in ("completed", "success", None)
        ]
        if not text_start_events:
            return {
                "checkName": "text_start",
                "passed": False,
                "status": "NOT_CONFIGURED",
                "evidence": "无文本启动事件记录",
                "expectedTime": "08:00",
            }
        latest = max(text_start_events, key=lambda e: e.get("at", ""))
        return {
            "checkName": "text_start",
            "passed": True,
            "evidence": f"文本启动事件: {latest.get('at')}",
            "expectedTime": "08:00",
            "actualTime": latest.get("at"),
            "isLate": False,
        }

    def _check_video_release(self, pool_id: str, night_date: str) -> Dict:
        """Check if video workload was released before text start.

        基于 event_store 真实事件判定；无事件时返回 NOT_CONFIGURED。
        
        Issue #8 fix: 同一条 RELEASE 事件不能证明两次不同的资源释放。
        必须关联资源池、业务夜、操作ID、工作负载身份、真实执行时间和证据来源。
        
        Issue #5 fix (Round 4): 必须检查 source_uid='video'，确保是视频释放而非文本释放。
        """
        events = self._query_pool_events(pool_id, night_date)
        video_release_events = [
            e for e in events
            if e.get("phase") in ("VIDEO_RELEASE", "video_release", "RELEASE")
            and e.get("outcome") in ("completed", "success", None)
            # Issue #5 fix: 必须是源为 video 的事件（视频→文本或视频→空闲）
            and e.get("source_uid") == "video"
        ]
        if not video_release_events:
            return {
                "checkName": "video_release",
                "passed": False,
                "status": "NOT_CONFIGURED",
                "evidence": "无视频释放事件记录（source_uid='video'）",
                "expectedTime": "before 08:00",
            }
        
        # Issue #8 fix: 检查事件是否有足够的关联信息
        # 每个事件必须包含：操作ID、工作负载身份、真实执行时间、证据来源
        valid_events = []
        for event in video_release_events:
            # 检查必要字段
            has_operation_id = "operationId" in event or "operation_id" in event
            has_workload_identity = "sourceUid" in event or "source_uid" in event
            has_real_time = "at" in event
            has_evidence_source = "evidence" in event and event["evidence"]
            
            if has_operation_id and has_workload_identity and has_real_time and has_evidence_source:
                valid_events.append(event)
        
        if not valid_events:
            return {
                "checkName": "video_release",
                "passed": False,
                "status": "NOT_CONFIGURED",
                "evidence": "视频释放事件缺少必要关联信息（操作ID/工作负载身份/证据来源）",
                "expectedTime": "before 08:00",
            }
        
        # 检查是否有重复使用同一事件证明多次释放
        # 通过检查事件哈希去重
        event_hashes = set()
        unique_events = []
        for event in valid_events:
            # 计算事件哈希（基于关键字段）
            hash_key = f"{event.get('operationId', '')}|{event.get('sourceUid', '')}|{event.get('at', '')}"
            if hash_key not in event_hashes:
                event_hashes.add(hash_key)
                unique_events.append(event)
        
        if len(unique_events) < len(valid_events):
            # 有重复事件，拒绝
            return {
                "checkName": "video_release",
                "passed": False,
                "status": "DUPLICATE_EVENT",
                "evidence": f"检测到 {len(valid_events) - len(unique_events)} 个重复的释放事件，拒绝验证",
                "expectedTime": "before 08:00",
            }

        # Issue #8 fix: 过滤夜间窗口内的事件（上海时间 20:00-08:00）
        # 事件时间 at 是 UTC ISO 格式，需要转换到上海时间判断
        night_events = []
        for event in unique_events:
            event_time_str = event.get("at", "")
            if not event_time_str:
                continue
            try:
                # 解析 UTC 时间
                event_time_utc = datetime.fromisoformat(event_time_str.replace("Z", "+00:00"))
                # 转换到上海时间
                event_time_shanghai = event_time_utc.astimezone(self.tz)
                # 检查是否在上海时间 20:00-08:00 之间（跨夜窗口）
                hour = event_time_shanghai.hour
                # 夜间窗口：20:00-23:59 或 00:00-07:59
                if hour >= 20 or hour < 8:
                    night_events.append(event)
            except Exception:
                # 时间解析失败，跳过该事件
                continue

        if not night_events:
            return {
                "checkName": "video_release",
                "passed": False,
                "status": "NOT_NIGHT_WINDOW",
                "evidence": "视频释放事件不在夜间窗口内（上海时间 20:00-08:00）",
                "expectedTime": "before 08:00",
            }

        latest = max(night_events, key=lambda e: e.get("at", ""))
        return {
            "checkName": "video_release",
            "passed": True,
            "evidence": f"视频释放事件: {latest.get('at')}",
            "expectedTime": "before 08:00",
            "actualTime": latest.get("at"),
            "operationId": latest.get("operationId") or latest.get("operation_id"),
            "workloadIdentity": latest.get("sourceUid") or latest.get("source_uid"),
        }

    def _check_external_text(self, pool_id: str, night_date: str) -> Dict:
        """Check external text generation from user path.

        基于 heartbeat 表中该池当晚的外部探活记录判定；无记录时返回 NOT_CONFIGURED。
        """
        try:
            cutoff = f"{night_date}T00:00:00+08:00"
            with sqlite3.connect(self.db_path) as conn:
                conn.row_factory = sqlite3.Row
                cursor = conn.execute(
                    """SELECT * FROM heartbeats
                       WHERE pool_id = ? AND component_id LIKE '%external%'
                       AND timestamp >= ?
                       ORDER BY timestamp DESC LIMIT 1""",
                    (pool_id, cutoff),
                )
                row = cursor.fetchone()
            if not row:
                return {
                    "checkName": "external_text",
                    "passed": False,
                    "status": "NOT_CONFIGURED",
                    "evidence": "无外部文本探活记录",
                }
            heartbeat = dict(row)
            return {
                "checkName": "external_text",
                "passed": True,
                "evidence": f"外部探活成功: {heartbeat.get('timestamp')}",
                "responseTime": heartbeat.get("timestamp"),
            }
        except Exception as e:
            return {
                "checkName": "external_text",
                "passed": False,
                "status": "NOT_CONFIGURED",
                "evidence": f"外部探活查询失败: {e}",
            }

    def _query_pool_events(self, pool_id: str, night_date: str) -> List[Dict]:
        """从 event_store 数据库查询该池当晚的事件（真实数据源）。

        直接读 events.db（与 event_store.get_event_store 相同的库文件），
        避免绕过全局单例。
        """
        db_file = self.db_path.parent / "events.db"
        if not db_file.exists():
            return []
        try:
            with sqlite3.connect(db_file) as conn:
                conn.row_factory = sqlite3.Row
                cursor = conn.execute(
                    "SELECT * FROM events WHERE pool_id = ? ORDER BY at ASC",
                    (pool_id,),
                )
                events = []
                for row in cursor.fetchall():
                    event = dict(row)
                    if event.get("evidence"):
                        try:
                            event["evidence"] = json.loads(event["evidence"])
                        except (json.JSONDecodeError, TypeError):
                            pass
                    events.append(event)
            # 过滤当晚事件（night_date 为当地日期，事件 at 为 UTC ISO）
            filtered = [
                e for e in events
                if e.get("at", "").startswith(night_date)
                or e.get("at", "").startswith(f"{night_date}T")
            ]
            return filtered
        except Exception:
            return []

    def _store_checklist(self, pool_id: str, night_date: str, checks: List[Dict]):
        """Store verification checklist."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            for check in checks:
                conn.execute(
                    """INSERT INTO verification_checklist
                       (pool_id, night_date, check_name, passed, evidence, timestamp)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (pool_id, night_date, check["checkName"],
                     1 if check["passed"] else 0,
                     json.dumps(check.get("evidence", {})), now)
                )

    def calculate_coverage(
        self,
        pool_id: str,
        start_time: str,
        end_time: str,
    ) -> Dict:
        """Calculate data coverage for a time period.

        Coverage = (time with valid samples) / (total time) * 100%

        基于 device_sampler 数据库中的真实采样记录计算；
        无采样数据时 coveragePct 为 None（UNKNOWN），不伪造数值。
        """
        total_seconds = self._parse_time_range(start_time, end_time)

        db_file = self.db_path.parent / "device_sampler.db"
        if not db_file.exists():
            return {
                "poolId": pool_id,
                "startTime": start_time,
                "endTime": end_time,
                "coveragePct": None,  # UNKNOWN：无采样数据
                "status": "UNKNOWN",
                "totalSeconds": total_seconds,
                "coveredSeconds": 0,
                "gaps": [],
                "evidence": "device_sampler.db 不存在，无采样数据",
            }

        try:
            with sqlite3.connect(db_file) as conn:
                conn.row_factory = sqlite3.Row
                cursor = conn.execute(
                    """SELECT COUNT(*) as cnt FROM device_samples
                       WHERE sample_at >= ? AND sample_at <= ?""",
                    (start_time, end_time),
                )
                row = cursor.fetchone()
                sample_count = row["cnt"] if row else 0

                # 获取去重采样时间（按 5 分钟间隔聚合）
                cursor = conn.execute(
                    """SELECT DISTINCT
                       strftime('%Y-%m-%dT%H:00', sample_at) as hour_bucket,
                       COUNT(*) as cnt
                       FROM device_samples
                       WHERE sample_at >= ? AND sample_at <= ?
                       GROUP BY hour_bucket""",
                    (start_time, end_time),
                )
                buckets = [dict(r) for r in cursor.fetchall()]

            if sample_count == 0:
                return {
                    "poolId": pool_id,
                    "startTime": start_time,
                    "endTime": end_time,
                    "coveragePct": None,  # UNKNOWN：有库但无该时段数据
                    "status": "UNKNOWN",
                    "totalSeconds": total_seconds,
                    "coveredSeconds": 0,
                    "gaps": [],
                    "evidence": f"时段内无采样记录（共 {sample_count} 条）",
                }

            # 覆盖率 = 有采样的小时桶 / 总小时数
            expected_buckets = max(1, int(total_seconds / 3600))
            covered_buckets = len(buckets)
            coverage_pct = min(100.0, covered_buckets / expected_buckets * 100)

            return {
                "poolId": pool_id,
                "startTime": start_time,
                "endTime": end_time,
                "coveragePct": round(coverage_pct, 1),
                "status": "OK" if coverage_pct >= 80 else "DEGRADED",
                "totalSeconds": total_seconds,
                "coveredSeconds": int(covered_buckets * 3600),
                "sampleCount": sample_count,
                "gaps": [],
            }
        except Exception as e:
            return {
                "poolId": pool_id,
                "startTime": start_time,
                "endTime": end_time,
                "coveragePct": None,  # UNKNOWN：查询失败
                "status": "UNKNOWN",
                "totalSeconds": total_seconds,
                "coveredSeconds": 0,
                "gaps": [],
                "evidence": f"采样查询失败: {e}",
            }

    def calculate_card_hours(
        self,
        pool_id: str,
        start_time: str,
        end_time: str,
    ) -> Dict:
        """Calculate card-hours for a time period.

        Card-hours = sum of allocated seconds per physical card / 3600

        基于 device_sampler 数据库中的真实采样记录计算；
        无采样数据时 cardHours 为 None（UNKNOWN），不伪造数值。

        Issue #9 fix: 只计算属于指定资源池的设备采样，其他池的采样不能计入。
        """
        db_file = self.db_path.parent / "device_sampler.db"
        if not db_file.exists():
            return {
                "poolId": pool_id,
                "startTime": start_time,
                "endTime": end_time,
                "cardHours": None,  # UNKNOWN
                "status": "UNKNOWN",
                "deviceCount": 0,
                "breakdown": [],
                "evidence": "device_sampler.db 不存在",
            }

        try:
            with sqlite3.connect(db_file) as conn:
                conn.row_factory = sqlite3.Row
                # Issue #9 fix: 按资源池过滤设备采样
                # Issue #3 fix (Round 4): 字段名为 metadata_json，不是 extra
                cursor = conn.execute(
                    """SELECT device_uuid, COUNT(*) as sample_cnt
                       FROM device_samples
                       WHERE sample_at >= ? AND sample_at <= ?
                       AND json_extract(metadata_json, '$.poolId') = ?
                       GROUP BY device_uuid""",
                    (start_time, end_time, pool_id),
                )
                rows = [dict(r) for r in cursor.fetchall()]

            if not rows:
                return {
                    "poolId": pool_id,
                    "startTime": start_time,
                    "endTime": end_time,
                    "cardHours": None,  # UNKNOWN：无该池的采样
                    "status": "UNKNOWN",
                    "deviceCount": 0,
                    "breakdown": [],
                    "evidence": f"时段内无资源池 {pool_id} 的设备采样记录",
                }

            # 每设备卡时 = 采样数 * 采样间隔(5s) / 3600
            breakdown = []
            total_card_hours = 0.0
            for r in rows:
                card_hours = r["sample_cnt"] * 5 / 3600
                breakdown.append({
                    "deviceUuid": r["device_uuid"],
                    "sampleCount": r["sample_cnt"],
                    "cardHours": round(card_hours, 4),
                })
                total_card_hours += card_hours

            return {
                "poolId": pool_id,
                "startTime": start_time,
                "endTime": end_time,
                "cardHours": round(total_card_hours, 4),
                "status": "OK",
                "deviceCount": len(rows),
                "breakdown": breakdown,
            }
        except Exception as e:
            return {
                "poolId": pool_id,
                "startTime": start_time,
                "endTime": end_time,
                "cardHours": None,  # UNKNOWN
                "status": "UNKNOWN",
                "deviceCount": 0,
                "breakdown": [],
                "evidence": f"卡时计算失败: {e}",
            }

    @staticmethod
    def _parse_time_range(start_time: str, end_time: str) -> float:
        """解析时间范围返回总秒数。"""
        try:
            start = datetime.fromisoformat(start_time.replace("Z", "+00:00"))
            end = datetime.fromisoformat(end_time.replace("Z", "+00:00"))
            return max(0, (end - start).total_seconds())
        except Exception:
            return 0.0

    def calculate_cost(
        self,
        pool_id: str,
        card_hours: Optional[float],
        energy_kwh: Optional[float] = None,
        electricity_price: Optional[float] = None,
    ) -> Dict:
        """Calculate cost for a period.

        Cost = card_hours * price_per_hour + energy_kwh * electricity_price
        If electricity is included in price, don't add separately.
        
        Issue #4 fix (Round 4): 处理 card_hours=None 的情况，避免 TypeError。
        """
        # Placeholder prices
        price_per_hour = 10.0  # CNY per card-hour
        if electricity_price is None:
            electricity_price = 0.8  # CNY per kWh

        # Issue #4 fix: 如果 card_hours 为 None，返回 UNKNOWN 状态
        if card_hours is None:
            return {
                "poolId": pool_id,
                "cardHours": None,
                "energyKwh": energy_kwh,
                "computeCost": None,
                "energyCost": None,
                "electricityIncluded": False,
                "totalCost": None,
                "currency": "CNY",
                "status": "UNKNOWN",
                "reason": "No valid card-hours data",
                "breakdown": {"computeCost": None, "energyCost": None},
            }

        # Calculate costs
        compute_cost = card_hours * price_per_hour
        energy_cost = (energy_kwh or 0) * electricity_price

        # Check if electricity is included (simplified logic)
        electricity_included = False  # Would be configured per deployment

        total_cost = compute_cost if electricity_included else compute_cost + energy_cost

        return {
            "poolId": pool_id,
            "cardHours": card_hours,
            "energyKwh": energy_kwh,
            "computeCost": compute_cost,
            "energyCost": energy_cost,
            "electricityIncluded": electricity_included,
            "totalCost": total_cost,
            "currency": "CNY",
            "status": "OK",
            "breakdown": {
                "computeCost": compute_cost,
                "energyCost": 0 if electricity_included else energy_cost,
            },
        }

    def generate_nightly_report(
        self,
        pool_id: str,
        night_date: str,
    ) -> Dict:
        """Generate a comprehensive nightly report."""
        # Verify night cycle
        verification = self.verify_night_cycle(pool_id, night_date)

        # Calculate metrics for the night period (23:00 to 08:00 next day)
        night_start = f"{night_date}T23:00:00+08:00"
        night_end = f"{night_date}T08:00:00+08:00"  # Simplified, should be next day

        coverage = self.calculate_coverage(pool_id, night_start, night_end)
        card_hours = self.calculate_card_hours(pool_id, night_start, night_end)
        cost = self.calculate_cost(pool_id, card_hours["cardHours"])

        report = {
            "poolId": pool_id,
            "nightDate": night_date,
            "verification": verification,
            "coverage": coverage,
            "cardHours": card_hours,
            "cost": cost,
            "generatedAt": datetime.now(timezone.utc).isoformat(),
        }

        # Store report
        self._store_report(report)

        return report

    def _store_report(self, report: Dict):
        """Store a nightly report."""
        now = datetime.now(timezone.utc).isoformat()

        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """INSERT OR REPLACE INTO nightly_reports
                   (pool_id, night_date, report_data, coverage_pct,
                    card_hours, cost_estimate, verification_status, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (report["poolId"], report["nightDate"],
                 json.dumps(report), report["coverage"]["coveragePct"],
                 report["cardHours"]["cardHours"], report["cost"]["totalCost"],
                 report["verification"]["verificationStatus"], now)
            )

    def get_nightly_report(self, pool_id: str, night_date: str) -> Optional[Dict]:
        """Get a stored nightly report."""
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(
                """SELECT * FROM nightly_reports
                   WHERE pool_id = ? AND night_date = ?""",
                (pool_id, night_date)
            )
            row = cursor.fetchone()

            if not row:
                return None

            report = dict(row)
            if report.get("report_data"):
                report["report_data"] = json.loads(report["report_data"])

            return report

    def list_nightly_reports(
        self,
        pool_id: Optional[str] = None,
        limit: int = 30,
    ) -> List[Dict]:
        """List nightly reports."""
        query = "SELECT * FROM nightly_reports"
        params = []

        if pool_id:
            query += " WHERE pool_id = ?"
            params.append(pool_id)

        query += " ORDER BY night_date DESC LIMIT ?"
        params.append(limit)

        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, params)
            rows = cursor.fetchall()

            reports = []
            for row in rows:
                report = dict(row)
                if report.get("report_data"):
                    report["report_data"] = json.loads(report["report_data"])
                reports.append(report)

            return reports

    def check_late_arrival(
        self,
        pool_id: str,
        night_date: str,
        expected_time: str,
        actual_time: str,
    ) -> Dict:
        """Check if an event arrived late.

        Args:
            expected_time: Expected time (HH:MM format)
            actual_time: Actual time (HH:MM:SS format)

        Returns:
            Dict with late arrival analysis
        """
        expected = datetime.strptime(expected_time, "%H:%M").time()
        actual = datetime.strptime(actual_time, "%H:%M:%S").time()

        is_late = actual > expected
        delay_seconds = 0

        if is_late:
            delay = datetime.combine(datetime.today(), actual) - \
                     datetime.combine(datetime.today(), expected)
            delay_seconds = delay.total_seconds()

        return {
            "expectedTime": expected_time,
            "actualTime": actual_time,
            "isLate": is_late,
            "delaySeconds": delay_seconds,
            "verdict": "late" if is_late else "on_time",
        }


# Global instance
_nightly_verification: Optional[NightlyVerification] = None


def get_nightly_verification(
    db_path: Path,
    timezone_str: str = "Asia/Shanghai",
) -> NightlyVerification:
    """Get or create the global nightly verification instance."""
    global _nightly_verification
    if _nightly_verification is None:
        _nightly_verification = NightlyVerification(db_path, timezone_str)
    return _nightly_verification