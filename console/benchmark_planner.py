"""Active benchmark planning and profile write-back (M3).

Closes the loop that used to be missing on the selection lab:

    business requirement
      -> check existing measured evidence (perf_profile.evaluate_run / recommend)
      -> list evidence gaps explicitly (never guess hardware / engine / metrics)
      -> generate concrete benchmark experiments (perf_run.py commands) for gaps
      -> operator runs them against a real inference service (written to
         profiling.db as source='measured')
      -> reconcile() verifies each experiment against measured runs
      -> write back an auditable recommendation snapshot for the plan

Design rules
------------
* **No fabricated evidence.**  Plans never contain predicted performance
  numbers; they only name what must be measured and why.
* **No invented hardware.**  Candidate targets come from the requirement's
  ``targets`` list or from already measured ``deviceModel + engine`` pairs.
  When neither exists the plan is ``needs_targets`` instead of guessing.
* **Measured runs only.**  A run can cover an experiment only when
  ``source == 'measured'`` and ``perf_profile.evaluate_run`` passes; demo or
  estimated rows are never accepted.
* **Write-back is explicit and auditable.**  ``profiling.db`` stays the single
  source of measured facts; the planner stores the refreshed recommendation
  snapshot and covered run ids in ``benchmark_planner.db``.
"""

from __future__ import annotations

import json
import os
import shlex
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import benchmark_suite
import perf_profile


class PlanError(ValueError):
    """Invalid requirement or missing plan."""


DEFAULT_REQUEST_SET = "text-standard-v1"


def _now_iso(now: Any = None) -> str:
    if now is None:
        dt = datetime.now(timezone.utc)
    elif isinstance(now, datetime):
        dt = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    else:
        try:
            dt = datetime.fromisoformat(str(now).replace("Z", "+00:00"))
        except ValueError:
            dt = datetime.now(timezone.utc)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# Requirement normalization
# ---------------------------------------------------------------------------

def _normalize_target(raw: Any, index: int) -> Dict[str, Any]:
    if not isinstance(raw, dict):
        raise PlanError(f"targets[{index}] 必须是 JSON 对象")
    device_model = str(raw.get("deviceModel") or "").strip()
    engine = str(raw.get("engine") or "").strip()
    if not device_model or not engine:
        raise PlanError(f"targets[{index}] 需要 deviceModel 和 engine")
    target: Dict[str, Any] = {"deviceModel": device_model, "engine": engine}
    engine_version = str(raw.get("engineVersion") or "").strip()
    if engine_version:
        target["engineVersion"] = engine_version
    if raw.get("gpuCount") is not None:
        try:
            gpu_count = int(raw["gpuCount"])
        except (TypeError, ValueError):
            raise PlanError(f"targets[{index}].gpuCount 必须是正整数") from None
        if gpu_count <= 0:
            raise PlanError(f"targets[{index}].gpuCount 必须是正整数")
        target["gpuCount"] = gpu_count
    return target


def normalize_requirement(requirement: Dict[str, Any]) -> Dict[str, Any]:
    """Validate and normalize a benchmark requirement."""
    if not isinstance(requirement, dict):
        raise PlanError("需求必须是 JSON 对象")

    model = str(requirement.get("model") or "").strip()
    if not model:
        raise PlanError("model 必填")
    precision = str(requirement.get("precision") or "").strip()
    if not precision:
        raise PlanError("precision 必填：不同精度不可混合比较")

    try:
        concurrency = int(requirement.get("concurrency"))
    except (TypeError, ValueError):
        raise PlanError("concurrency 必须是正整数") from None
    if concurrency <= 0:
        raise PlanError("concurrency 必须是正整数")

    set_id = str(requirement.get("requestSetId") or DEFAULT_REQUEST_SET).strip()
    try:
        request_set = benchmark_suite.get_request_set(set_id)
        set_hash = benchmark_suite.request_set_hash(set_id)
    except benchmark_suite.BenchmarkSuiteError as exc:
        raise PlanError(str(exc)) from None

    raw_slo = requirement.get("slo")
    if raw_slo is not None and not isinstance(raw_slo, dict):
        raise PlanError("slo 必须是 JSON 对象")
    try:
        slo = benchmark_suite.normalize_slo(raw_slo)
    except benchmark_suite.BenchmarkSuiteError as exc:
        raise PlanError(str(exc)) from None

    percentile = str(requirement.get("ttftPercentile") or "p95").strip().lower()
    if percentile not in ("p95", "p99"):
        raise PlanError("ttftPercentile 只支持 p95 / p99")
    if percentile == "p99" and not (isinstance(raw_slo, dict) and raw_slo.get("ttftP99Ms")):
        raise PlanError("ttftPercentile=p99 时必须显式提供 slo.ttftP99Ms（不能用 p95 阈值自动放宽）")

    raw_targets = requirement.get("targets")
    if raw_targets is None:
        raw_targets = []
    if not isinstance(raw_targets, list):
        raise PlanError("targets 必须是数组")
    targets = [_normalize_target(item, idx) for idx, item in enumerate(raw_targets)]

    workload = str(requirement.get("workload") or request_set.get("workload") or "").strip()
    return {
        "model": model,
        "precision": precision,
        "workload": workload,
        "concurrency": concurrency,
        "requestSetId": set_id,
        "requestSetHash": set_hash,
        "slo": slo,
        "sloHash": benchmark_suite.slo_hash(slo),
        "ttftPercentile": percentile,
        "targets": targets,
    }


# ---------------------------------------------------------------------------
# Evidence assessment
# ---------------------------------------------------------------------------

def _run_matches_spec(run: Dict[str, Any], spec: Dict[str, Any]) -> bool:
    if run.get("model") != spec.get("model"):
        return False
    if run.get("precision") != spec.get("precision"):
        return False
    if run.get("engine") != spec.get("engine"):
        return False
    if spec.get("engineVersion") and run.get("engineVersion") != spec.get("engineVersion"):
        return False
    if run.get("deviceModel") != spec.get("deviceModel"):
        return False
    if spec.get("gpuCount") and run.get("gpuCount") != spec.get("gpuCount"):
        return False
    if run.get("requestSetHash") != spec.get("requestSetHash"):
        return False
    return True


def _target_spec(requirement: Dict[str, Any], target: Dict[str, Any]) -> Dict[str, Any]:
    spec = {
        "model": requirement["model"],
        "precision": requirement["precision"],
        "engine": target["engine"],
        "deviceModel": target["deviceModel"],
        "requestSetHash": requirement["requestSetHash"],
    }
    if target.get("engineVersion"):
        spec["engineVersion"] = target["engineVersion"]
    if target.get("gpuCount"):
        spec["gpuCount"] = target["gpuCount"]
    return spec


def _gaps_from_excluded(excluded: List[Dict[str, Any]]) -> List[str]:
    gaps = set()
    for item in excluded or []:
        reason = str(item.get("reason") or "excluded")
        if reason == "insufficient_evidence":
            fields = item.get("missing") or []
            if fields:
                gaps.add("missing_metrics:" + ",".join(sorted(str(f) for f in fields)))
            else:
                gaps.add("insufficient_evidence")
        else:
            gaps.add(reason)
    return sorted(gaps)


def _assess_target(
    target: Dict[str, Any], requirement: Dict[str, Any], runs: List[Dict[str, Any]]
) -> Dict[str, Any]:
    spec = _target_spec(requirement, target)
    matching = [run for run in runs if _run_matches_spec(run, spec)]
    usable = [
        run for run in matching
        if perf_profile.evaluate_run(run)["status"] == "ok"
    ]
    if not usable:
        return {
            "target": target,
            "satisfied": False,
            "basisRunId": None,
            "gaps": ["no_measured_run"] if not matching else ["insufficient_evidence"],
            "matchingRuns": len(matching),
            "excluded": [
                {
                    "runId": run.get("runId"),
                    "reason": "insufficient_evidence",
                    "missing": [m["field"] for m in perf_profile.evaluate_run(run)["missing"]],
                }
                for run in matching
            ],
        }

    try:
        result = perf_profile.recommend(
            usable,
            int(requirement["concurrency"]),
            slo=requirement["slo"],
            request_set_id=requirement["requestSetId"],
            model=requirement["model"],
            ttft_percentile=requirement["ttftPercentile"],
        )
    except ValueError as exc:  # pragma: no cover - normalized inputs only
        return {
            "target": target,
            "satisfied": False,
            "basisRunId": None,
            "gaps": [f"recommend_error:{exc}"],
            "matchingRuns": len(matching),
            "excluded": [],
        }

    if result.get("status") == "ok":
        return {
            "target": target,
            "satisfied": True,
            "basisRunId": result["recommendation"]["basisRunId"],
            "gaps": [],
            "matchingRuns": len(matching),
            "excluded": result.get("excluded") or [],
        }
    return {
        "target": target,
        "satisfied": False,
        "basisRunId": None,
        "gaps": _gaps_from_excluded(result.get("excluded") or []),
        "matchingRuns": len(matching),
        "excluded": result.get("excluded") or [],
    }


def resolve_targets(
    requirement: Dict[str, Any], runs: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Targets from the requirement, else from already measured pairs only."""
    if requirement["targets"]:
        return list(requirement["targets"])
    inferred: List[Dict[str, Any]] = []
    seen = set()
    for run in runs:
        if run.get("model") != requirement["model"]:
            continue
        if run.get("precision") != requirement["precision"]:
            continue
        if run.get("requestSetHash") != requirement["requestSetHash"]:
            continue
        if run.get("source") not in (None, "measured"):
            continue
        device_model = run.get("deviceModel")
        engine = run.get("engine")
        if not device_model or not engine:
            continue
        target: Dict[str, Any] = {"deviceModel": device_model, "engine": engine}
        if run.get("engineVersion"):
            target["engineVersion"] = run["engineVersion"]
        if run.get("gpuCount"):
            target["gpuCount"] = run["gpuCount"]
        key = json.dumps(target, sort_keys=True, ensure_ascii=False)
        if key in seen:
            continue
        seen.add(key)
        inferred.append(target)
    return inferred


def assess_requirement(
    requirement: Dict[str, Any], runs: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """Assess one normalized requirement against measured runs."""
    targets = resolve_targets(requirement, runs)
    if not targets:
        return {
            "status": "needs_targets",
            "targetsSource": "none",
            "targets": [],
            "gaps": ["targets_missing"],
            "message": "没有候选目标：请在 targets 中提供 deviceModel + engine，或先完成任一目标的实测",
        }
    assessments = [_assess_target(target, requirement, runs) for target in targets]
    sufficient = all(item["satisfied"] for item in assessments)
    gaps = sorted({gap for item in assessments for gap in item.get("gaps") or []})
    return {
        "status": "sufficient" if sufficient else "insufficient",
        "targetsSource": "requirement" if requirement["targets"] else "inferred_from_measured_runs",
        "targets": assessments,
        "gaps": gaps,
    }


def _experiment_id(requirement: Dict[str, Any], target: Dict[str, Any]) -> str:
    key = {
        "model": requirement["model"],
        "precision": requirement["precision"],
        "engine": target["engine"],
        "engineVersion": target.get("engineVersion"),
        "deviceModel": target["deviceModel"],
        "gpuCount": target.get("gpuCount") or 1,
        "concurrency": requirement["concurrency"],
        "requestSetHash": requirement["requestSetHash"],
        "sloHash": requirement["sloHash"],
    }
    return "bx-" + benchmark_suite.canonical_hash(key)[:12]


def _experiment_command(requirement: Dict[str, Any], target: Dict[str, Any]) -> str:
    parts = [
        "python", "scripts/collect/perf_run.py",
        "--endpoint", "<INFERENCE_ENDPOINT>",
        "--model", requirement["model"],
        "--set", requirement["requestSetId"],
        "--concurrency", str(requirement["concurrency"]),
        "--engine", target["engine"],
        "--precision", requirement["precision"],
        "--device-model", target["deviceModel"],
    ]
    if target.get("engineVersion"):
        parts += ["--engine-version", target["engineVersion"]]
    if target.get("gpuCount"):
        parts += ["--gpu-count", str(target["gpuCount"])]
    parts += [
        "--slo", json.dumps(requirement["slo"], ensure_ascii=False, sort_keys=True),
        "--data-dir", "<TRAININFER_DATA_DIR>",
        "--confirm",
    ]
    return shlex.join(parts)


def build_experiment(
    requirement: Dict[str, Any], assessment: Dict[str, Any]
) -> Dict[str, Any]:
    target = assessment["target"]
    spec = _target_spec(requirement, target)
    run_spec = {
        **spec,
        "concurrency": requirement["concurrency"],
        "requestSetId": requirement["requestSetId"],
        "slo": requirement["slo"],
        "sloHash": requirement["sloHash"],
        "requiredMetrics": list(perf_profile.REQUIRED_METRICS.keys()),
        "source": "measured",
    }
    return {
        "experimentId": _experiment_id(requirement, target),
        "status": "pending",
        "target": target,
        "purpose": (
            f"补齐 {target['deviceModel']} / {target['engine']}"
            f"{' ' + target['engineVersion'] if target.get('engineVersion') else ''} "
            f"在并发 {requirement['concurrency']} 下的实测有效吞吐与延迟证据"
        ),
        "closesGaps": assessment.get("gaps") or ["no_measured_run"],
        "runSpec": run_spec,
        "command": _experiment_command(requirement, target),
        "expectedMetrics": list(perf_profile.REQUIRED_METRICS.keys()),
        "note": "命令必须对真实推理服务执行（--confirm）并写入 profiling.db；执行后调用 reconcile 校验并回写画像。",
    }


def _next_action(plan_id: str, status: str, experiment_count: int) -> str:
    if status == "needs_targets":
        return "请在需求中提供候选目标 targets（deviceModel + engine），或先完成任一目标的实测以推断候选；当前不生成猜测性实验。"
    if status == "evidence_ready":
        return "现有实测证据已覆盖全部目标；无需新增实验，可直接使用选型推荐。"
    if status == "planned":
        return (
            f"按顺序执行 {experiment_count} 项压测命令（perf_run.py --confirm 写入 profiling.db），"
            f"完成后调用 POST /api/v2/perf/plans/{plan_id}/reconcile 校验并回写画像。"
        )
    if status == "in_progress":
        return "部分实验已取得实测证据；继续执行剩余命令后再次 reconcile。"
    if status == "completed":
        return "全部计划实验已取得实测证据且满足 SLO，画像回写已更新，可用于选型推荐。"
    if status == "completed_evidence_insufficient":
        return "全部计划实验已执行，但实测证据仍未满足选型条件（如 SLO 未达标或指标缺失）；请查看 evidence.gaps，不要据此给出选型结论。"
    return "查看 plan 详情。"


def build_plan(requirement: Dict[str, Any], runs: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Build (but do not persist) a plan from a normalized requirement."""
    assessment = assess_requirement(requirement, runs)
    experiments: List[Dict[str, Any]] = []
    covered_targets: List[Dict[str, Any]] = []
    if assessment["status"] == "needs_targets":
        status = "needs_targets"
    else:
        for item in assessment["targets"]:
            if item["satisfied"]:
                covered_targets.append(
                    {"target": item["target"], "basisRunId": item["basisRunId"]}
                )
            else:
                experiments.append(build_experiment(requirement, item))
        status = "evidence_ready" if not experiments else "planned"
    plan_id = "plan-" + uuid.uuid4().hex[:12]
    now = _now_iso()
    return {
        "planId": plan_id,
        "createdAt": now,
        "updatedAt": now,
        "status": status,
        "requirement": requirement,
        "evidence": assessment,
        "coveredTargets": covered_targets,
        "experiments": experiments,
        "nextAction": _next_action(plan_id, status, len(experiments)),
    }


# ---------------------------------------------------------------------------
# Persistence
# ---------------------------------------------------------------------------

class BenchmarkPlanner:
    """Stores plans, experiment status and profile write-backs."""

    def __init__(
        self,
        data_dir: Any = None,
        *,
        db_path: Any = None,
        profiling_db_path: Any = None,
    ):
        self.data_dir = Path(
            data_dir or os.environ.get("TRAININFER_DATA_DIR", "data")
        )
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = (
            Path(db_path) if db_path else self.data_dir / "benchmark_planner.db"
        )
        self.profiling_db_path = (
            Path(profiling_db_path)
            if profiling_db_path
            else self.data_dir / "profiling.db"
        )
        self._init_db()

    def _init_db(self) -> None:
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS benchmark_plans (
                    plan_id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    requirement_json TEXT NOT NULL,
                    plan_json TEXT NOT NULL
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS plan_experiments (
                    plan_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    run_id TEXT,
                    updated_at TEXT NOT NULL,
                    detail_json TEXT,
                    PRIMARY KEY (plan_id, experiment_id)
                )"""
            )
            conn.execute(
                """CREATE TABLE IF NOT EXISTS profile_writebacks (
                    plan_id TEXT PRIMARY KEY,
                    written_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    run_ids_json TEXT NOT NULL,
                    recommendation_json TEXT NOT NULL
                )"""
            )

    # -- reads -----------------------------------------------------------
    def _load_runs(self, requirement: Dict[str, Any]) -> List[Dict[str, Any]]:
        import profiling_store

        rows = profiling_store.read_perf_runs(
            self.profiling_db_path,
            model=requirement["model"],
            request_set_id=requirement["requestSetId"],
        )
        return [perf_profile.row_to_run(row) for row in rows]

    def _load_plan(self, plan_id: str) -> Optional[Dict[str, Any]]:
        with sqlite3.connect(str(self.db_path)) as conn:
            row = conn.execute(
                "SELECT plan_json FROM benchmark_plans WHERE plan_id = ?", (plan_id,)
            ).fetchone()
        if not row:
            return None
        try:
            return json.loads(row[0])
        except (TypeError, ValueError):
            return None

    def get_plan(self, plan_id: str) -> Optional[Dict[str, Any]]:
        plan = self._load_plan(plan_id)
        if plan is None:
            return None
        with sqlite3.connect(str(self.db_path)) as conn:
            row = conn.execute(
                "SELECT written_at, status, run_ids_json, recommendation_json "
                "FROM profile_writebacks WHERE plan_id = ?",
                (plan_id,),
            ).fetchone()
        if row:
            try:
                run_ids = json.loads(row[2])
                recommendation = json.loads(row[3])
            except (TypeError, ValueError):
                run_ids, recommendation = [], None
            plan["profileWriteback"] = {
                "writtenAt": row[0],
                "status": row[1],
                "runIds": run_ids,
                "recommendation": recommendation,
            }
        return plan

    def list_plans(self, limit: int = 50) -> List[Dict[str, Any]]:
        limit = max(1, min(int(limit), 200))
        with sqlite3.connect(str(self.db_path)) as conn:
            rows = conn.execute(
                "SELECT plan_json FROM benchmark_plans "
                "ORDER BY updated_at DESC, created_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
        plans = []
        for (raw,) in rows:
            try:
                plans.append(json.loads(raw))
            except (TypeError, ValueError):
                continue
        return plans

    # -- create ----------------------------------------------------------
    def create_plan(
        self, requirement: Dict[str, Any], *, now: Any = None
    ) -> Dict[str, Any]:
        normalized = normalize_requirement(requirement)
        runs = self._load_runs(normalized)
        plan = build_plan(normalized, runs)
        now_iso = _now_iso(now)
        plan["createdAt"] = now_iso
        plan["updatedAt"] = now_iso
        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                "INSERT INTO benchmark_plans (plan_id, created_at, updated_at, status, "
                "requirement_json, plan_json) VALUES (?, ?, ?, ?, ?, ?)",
                (
                    plan["planId"],
                    now_iso,
                    now_iso,
                    plan["status"],
                    json.dumps(normalized, ensure_ascii=False),
                    json.dumps(plan, ensure_ascii=False),
                ),
            )
            for experiment in plan["experiments"]:
                conn.execute(
                    "INSERT OR REPLACE INTO plan_experiments "
                    "(plan_id, experiment_id, status, run_id, updated_at, detail_json) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        plan["planId"],
                        experiment["experimentId"],
                        experiment["status"],
                        None,
                        now_iso,
                        json.dumps(
                            {"closesGaps": experiment["closesGaps"]}, ensure_ascii=False
                        ),
                    ),
                )
            conn.commit()
        return plan

    # -- reconcile / write-back -----------------------------------------
    def reconcile(self, plan_id: str, *, now: Any = None) -> Dict[str, Any]:
        plan = self._load_plan(plan_id)
        if plan is None:
            raise PlanError(f"计划不存在: {plan_id}")
        now_iso = _now_iso(now)
        requirement = plan["requirement"]
        runs = self._load_runs(requirement)

        changed: List[Dict[str, Any]] = []
        covered_run_ids: List[str] = []
        for experiment in plan.get("experiments") or []:
            spec = experiment["runSpec"]
            previous = experiment.get("status")
            matched_run = None
            verdict = None
            for run in runs:
                if not _run_matches_spec(run, spec):
                    continue
                verdict = perf_profile.evaluate_run(run)
                if verdict["status"] != "ok":
                    continue
                matched_run = run
                break
            if matched_run is None:
                new_status = "pending"
                detail = {"closesGaps": experiment.get("closesGaps") or []}
            else:
                slo_met = _run_meets_slo(matched_run, requirement)
                new_status = "covered" if slo_met else "covered_slo_not_met"
                covered_run_ids.append(matched_run["runId"])
                experiment["coveredByRunId"] = matched_run["runId"]
                detail = {
                    "runId": matched_run["runId"],
                    "sloMet": slo_met,
                    "evaluation": verdict,
                }
            experiment["status"] = new_status
            if previous != new_status:
                changed.append(
                    {
                        "experimentId": experiment["experimentId"],
                        "from": previous,
                        "to": new_status,
                        "runId": (matched_run or {}).get("runId"),
                    }
                )
            with sqlite3.connect(str(self.db_path)) as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO plan_experiments "
                    "(plan_id, experiment_id, status, run_id, updated_at, detail_json) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        plan_id,
                        experiment["experimentId"],
                        new_status,
                        (matched_run or {}).get("runId"),
                        now_iso,
                        json.dumps(detail, ensure_ascii=False),
                    ),
                )

        experiments = plan.get("experiments") or []
        assessment = assess_requirement(requirement, runs)
        plan["evidence"] = assessment
        if experiments:
            statuses = [item["status"] for item in experiments]
            if all(status in ("covered", "covered_slo_not_met") for status in statuses):
                plan_status = (
                    "completed"
                    if assessment["status"] == "sufficient"
                    else "completed_evidence_insufficient"
                )
            elif any(status in ("covered", "covered_slo_not_met") for status in statuses):
                plan_status = "in_progress"
            else:
                plan_status = "planned"
        else:
            plan_status = plan.get("status") or "evidence_ready"
        plan["status"] = plan_status
        plan["nextAction"] = _next_action(plan_id, plan_status, len(experiments))

        # Profile write-back: a refreshed recommendation computed ONLY from
        # same-model / same-precision / same-request-set measured runs.
        precision_runs = [
            run for run in runs if run.get("precision") == requirement["precision"]
        ]
        recommendation = perf_profile.recommend(
            precision_runs,
            int(requirement["concurrency"]),
            slo=requirement["slo"],
            request_set_id=requirement["requestSetId"],
            model=requirement["model"],
            ttft_percentile=requirement["ttftPercentile"],
        )
        writeback_status = "updated" if covered_run_ids else "no_new_evidence"
        writeback = {
            "planId": plan_id,
            "writtenAt": now_iso,
            "status": writeback_status,
            "runIds": sorted(set(covered_run_ids)),
            "recommendationStatus": recommendation.get("status"),
            "recommendation": recommendation,
            "targets": [
                {
                    "target": item["target"],
                    "satisfied": item["satisfied"],
                    "basisRunId": item["basisRunId"],
                    "gaps": item["gaps"],
                }
                for item in assessment.get("targets") or []
            ],
        }
        plan["profileWriteback"] = {
            "writtenAt": now_iso,
            "status": writeback_status,
            "recommendationStatus": recommendation.get("status"),
            "runIds": writeback["runIds"],
        }
        plan["updatedAt"] = now_iso

        with sqlite3.connect(str(self.db_path)) as conn:
            conn.execute(
                "UPDATE benchmark_plans SET updated_at = ?, status = ?, plan_json = ? "
                "WHERE plan_id = ?",
                (
                    now_iso,
                    plan_status,
                    json.dumps(plan, ensure_ascii=False),
                    plan_id,
                ),
            )
            conn.execute(
                "INSERT OR REPLACE INTO profile_writebacks "
                "(plan_id, written_at, status, run_ids_json, recommendation_json) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    plan_id,
                    now_iso,
                    writeback_status,
                    json.dumps(writeback["runIds"], ensure_ascii=False),
                    json.dumps(recommendation, ensure_ascii=False),
                ),
            )
            conn.commit()
        return {"plan": plan, "changed": changed, "writeback": writeback}


def _run_meets_slo(run: Dict[str, Any], requirement: Dict[str, Any]) -> bool:
    slo = requirement["slo"]
    if requirement["ttftPercentile"] == "p99":
        ttft = run.get("ttftP99Ms")
        ttft_limit = float(slo.get("ttftP99Ms") or slo["ttftP95Ms"])
    else:
        ttft = run.get("ttftP95Ms")
        ttft_limit = float(slo["ttftP95Ms"])
    tpot = run.get("tpotP95Ms")
    if ttft is None or tpot is None:
        return False
    if ttft > ttft_limit or tpot > slo["tpotP95Ms"]:
        return False
    error_limit = slo.get("errorRatePct")
    if error_limit is not None:
        error_rate = run.get("errorRatePct")
        if error_rate is None or error_rate > error_limit:
            return False
    return True
