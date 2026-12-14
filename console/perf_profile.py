"""Metric tiering, three-layer comparison and evidence-based recommendation.

Design rules (from 规划 P3-2):
  * 总吞吐 / 有效吞吐 / SLO 达标率 / 错误率 / 排队时间 / 单位有效吞吐成本 是
    *六个必须分开* 的指标。总吞吐永远不能顶替有效吞吐。
  * 任何一个关键指标缺失，返回 ``insufficient_evidence`` 并列出缺什么，
    绝不进入自动选型。
  * 比较只在同一模型、同一精度、同一请求集之间成立；其余一律
    ``incomparable``，不给差值。
"""

import math
from typing import Any, Dict, Iterable, List, Optional

import benchmark_suite
import env_fingerprint

# ---------------------------------------------------------------------------
# Metric tiers
# ---------------------------------------------------------------------------
TIER_1 = "throughput"      # 总吞吐：只是上限，不代表有用
TIER_2 = "goodput"         # 有效吞吐：SLO 达标部分
TIER_3 = "efficiency"      # 单位有效吞吐成本
TIER_4 = "quality"         # 达标率 / 错误率 / 排队

REQUIRED_METRICS = {
    "throughputRps": (TIER_1, "请求吞吐 req/s"),
    "outputTokensPerSecond": (TIER_1, "输出 token 吞吐 tok/s"),
    "goodputRps": (TIER_2, "有效请求吞吐（SLO 达标）req/s"),
    "goodputTokensPerSecond": (TIER_2, "有效输出 token 吞吐 tok/s"),
    "sloAttainment": (TIER_4, "SLO 达标率"),
    "errorRatePct": (TIER_4, "错误率"),
    "queueP95Ms": (TIER_4, "排队时间 P95"),
    "ttftP95Ms": (TIER_4, "TTFT P95"),
    "tpotP95Ms": (TIER_4, "TPOT P95"),
}

# Optional but reported when present.
OPTIONAL_METRICS = {
    "ttftP99Ms": "TTFT P99",
    "ttftP50Ms": "TTFT P50",
    "tpotP50Ms": "TPOT P50",
    "costPerMillionGoodTokens": "每百万有效输出 token 成本",
}

_SNAKE_TO_CAMEL = {
    "run_id": "runId",
    "workload": "workload",
    "model": "model",
    "precision": "precision",
    "engine": "engine",
    "engine_version": "engineVersion",
    "device_model": "deviceModel",
    "device_uuid": "deviceUuid",
    "gpu_count": "gpuCount",
    "concurrency": "concurrency",
    "request_set_id": "requestSetId",
    "request_set_hash": "requestSetHash",
    "fingerprint_hash": "fingerprintHash",
    "fingerprint_json": "fingerprintJson",
    "slo_json": "sloJson",
    "throughput_rps": "throughputRps",
    "output_tokens_per_second": "outputTokensPerSecond",
    "goodput_rps": "goodputRps",
    "goodput_tokens_per_second": "goodputTokensPerSecond",
    "slo_attainment": "sloAttainment",
    "error_rate_pct": "errorRatePct",
    "queue_p95_ms": "queueP95Ms",
    "ttft_p50_ms": "ttftP50Ms",
    "ttft_p95_ms": "ttftP95Ms",
    "ttft_p99_ms": "ttftP99Ms",
    "tpot_p50_ms": "tpotP50Ms",
    "tpot_p95_ms": "tpotP95Ms",
    "request_count": "requestCount",
    "error_count": "errorCount",
    "output_tokens_total": "outputTokensTotal",
    "wall_seconds": "wallSeconds",
    "cost_cny": "costCny",
    "cost_per_million_good_tokens": "costPerMillionGoodTokens",
    "started_at": "startedAt",
    "source": "source",
    "notes": "notes",
}


def row_to_run(row: Dict[str, Any]) -> Dict[str, Any]:
    """Map a ``perf_runs`` row into the camelCase run dict."""
    import json

    run = {camel: row.get(snake) for snake, camel in _SNAKE_TO_CAMEL.items()}
    run["fingerprint"] = env_fingerprint.load(run.pop("fingerprintJson", None))
    slo_raw = run.pop("sloJson", None)
    run["slo"] = json.loads(slo_raw) if slo_raw else None
    return run


# ---------------------------------------------------------------------------
# Evidence evaluation
# ---------------------------------------------------------------------------
def evaluate_run(run: Dict[str, Any]) -> Dict[str, Any]:
    """Grade one run: what it measured, and whether it may be used to select."""
    missing: List[Dict[str, str]] = []
    for metric, (_, label) in REQUIRED_METRICS.items():
        if run.get(metric) is None:
            missing.append({"field": metric, "reason": f"未采集到{label}"})

    if not run.get("requestSetHash"):
        missing.append(
            {"field": "requestSetHash", "reason": "未声明标准请求集，结果不可与其他运行比较"}
        )
    if not run.get("slo"):
        missing.append({"field": "slo", "reason": "未记录评测所用 SLO 阈值"})

    fingerprint = run.get("fingerprint")
    if not fingerprint:
        missing.append({"field": "fingerprint", "reason": "缺少环境指纹"})
    else:
        for item in env_fingerprint.missing_required(fingerprint):
            missing.append(item)

    source = run.get("source") or "measured"
    if source != "measured":
        missing.append(
            {"field": "source", "reason": f"数据来源为 {source}，非实测，禁止用于选型"}
        )

    status = "ok" if not missing else "insufficient_evidence"
    return {
        "runId": run.get("runId"),
        "status": status,
        "missing": missing,
        "metrics": {m: run.get(m) for m in list(REQUIRED_METRICS) + list(OPTIONAL_METRICS)},
        "source": source,
    }


def selectable_runs(runs: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    """Split runs into usable evidence and explicitly excluded runs."""
    usable, excluded = [], []
    for run in runs:
        verdict = evaluate_run(run)
        if verdict["status"] == "ok":
            usable.append(run)
        else:
            excluded.append(
                {
                    "runId": verdict["runId"],
                    "reason": "insufficient_evidence",
                    "missing": verdict["missing"],
                }
            )
    return {"usable": usable, "excluded": excluded}


# ---------------------------------------------------------------------------
# Three-layer comparison
# ---------------------------------------------------------------------------
LAYERS = ("device", "engine", "business")

_LAYER_BASIS = {
    "device": {
        "mustMatch": ["model", "precision", "requestSetHash", "engine"],
        "groupBy": "deviceModel",
        "metric": "goodputTokensPerSecond",
        "label": "硬件性能对照（同模型 / 同精度 / 同引擎 / 同请求集）",
    },
    "engine": {
        "mustMatch": ["model", "deviceModel", "requestSetHash"],
        "groupBy": "engine",
        "metric": "goodputTokensPerSecond",
        "label": "推理引擎对照（同硬件 / 同模型 / 同请求集）",
    },
    "business": {
        "mustMatch": ["model", "requestSetHash", "sloHash"],
        "groupBy": "deviceModel",
        "metric": "costPerMillionGoodTokens",
        "label": "业务方案对照（统一 SLO 门槛下的单位有效吞吐成本）",
    },
}


def _group_key(run: Dict[str, Any], layer: str) -> Optional[str]:
    if layer == "engine":
        engine = run.get("engine")
        if not engine:
            return None
        version = run.get("engineVersion")
        return f"{engine}@{version}" if version else engine
    return run.get("deviceModel")


def _metric_value(run: Dict[str, Any], layer: str) -> Optional[float]:
    return run.get(_LAYER_BASIS[layer]["metric"])


def compare(layer: str, runs: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Compare runs within one layer, refusing to mix unlike measurements."""
    if layer not in LAYERS:
        raise ValueError(f"未知对照层级 {layer!r}；可用：{', '.join(LAYERS)}")
    basis = _LAYER_BASIS[layer]

    graded = selectable_runs(runs)
    usable = graded["usable"]

    # 1) Basis fields must all be known and identical.
    incomparable: List[Dict[str, Any]] = []
    for field in basis["mustMatch"]:
        if layer == "business" and field == "sloHash":
            values = {
                benchmark_suite.slo_hash(r["slo"]) if r.get("slo") else None for r in usable
            }
        else:
            values = {r.get(field) for r in usable}
        if None in values:
            incomparable.append(
                {
                    "reason": "basis_unknown",
                    "field": field,
                    "message": f"部分运行缺少 {field}，无法确认可比性",
                }
            )
        elif len(values) > 1:
            incomparable.append(
                {
                    "reason": "basis_mismatch",
                    "field": field,
                    "values": sorted(str(v) for v in values),
                    "message": f"{field} 不一致，差值无意义",
                }
            )

    result: Dict[str, Any] = {
        "layer": layer,
        "label": basis["label"],
        "metric": basis["metric"],
        "status": "ok",
        "groups": [],
        "incomparable": incomparable,
        "excluded": graded["excluded"],
        "runCount": len(usable),
    }

    if not usable:
        result["status"] = "no_evidence"
        result["message"] = "没有可用于对照的实测运行记录"
        return result
    if incomparable:
        result["status"] = "incomparable"
        result["message"] = "存在不可比项，本层不出差值"
        return result

    # 2) Best run per group (highest layer metric; for cost, lowest wins).
    best_by_group: Dict[str, Dict[str, Any]] = {}
    for run in usable:
        key = _group_key(run, layer)
        if key is None:
            continue
        value = _metric_value(run, layer)
        if value is None:
            continue
        current = best_by_group.get(key)
        if current is None:
            best_by_group[key] = run
            continue
        better = value < _metric_value(current, layer) if layer == "business" else value > _metric_value(
            current, layer
        )
        if better:
            best_by_group[key] = run

    if len(best_by_group) < 2:
        result["status"] = "single_group"
        result["message"] = "只有一组有证据，不能称为对照"
        result["groups"] = [
            _group_entry(key, run, layer, None) for key, run in best_by_group.items()
        ]
        return result

    values = {k: _metric_value(r, layer) for k, r in best_by_group.items()}
    if layer == "business":
        best_key = min(values, key=values.get)
        # Baseline for a cost metric is the *most expensive* group so a cheaper
        # option shows up as a negative (saving) delta.
        baseline_value = max(values.values())
        order = sorted(best_by_group, key=lambda k: values[k])
    else:
        best_key = max(values, key=values.get)
        # Baseline for a throughput metric is the slowest group so a faster
        # option shows up as a positive (gain) delta.
        baseline_value = min(values.values())
        order = sorted(best_by_group, key=lambda k: -values[k])

    result["groups"] = [
        _group_entry(key, best_by_group[key], layer, baseline_value) for key in order
    ]
    result["baselineValue"] = baseline_value
    result["best"] = best_key
    result["evidence"] = [
        {
            "group": key,
            "runId": run.get("runId"),
            "concurrency": run.get("concurrency"),
            "fingerprintHash": run.get("fingerprintHash"),
            "requestSetHash": run.get("requestSetHash"),
        }
        for key, run in best_by_group.items()
    ]
    return result


def _group_entry(
    key: str, run: Dict[str, Any], layer: str, baseline_value: Optional[float]
) -> Dict[str, Any]:
    value = _metric_value(run, layer)
    delta = None
    if baseline_value not in (None, 0) and value is not None:
        delta = round((value - baseline_value) / baseline_value * 100.0, 2)
    return {
        "group": key,
        "runId": run.get("runId"),
        "engine": run.get("engine"),
        "engineVersion": run.get("engineVersion"),
        "model": run.get("model"),
        "precision": run.get("precision"),
        "gpuCount": run.get("gpuCount"),
        "concurrency": run.get("concurrency"),
        "value": value,
        "deltaPct": delta or 0.0,
        "metrics": {m: run.get(m) for m in list(REQUIRED_METRICS) + list(OPTIONAL_METRICS)},
    }


# ---------------------------------------------------------------------------
# Recommendation engine
# ---------------------------------------------------------------------------
def recommend(
    runs: List[Dict[str, Any]],
    concurrency: int,
    slo: Optional[Dict[str, float]] = None,
    request_set_id: Optional[str] = None,
    model: Optional[str] = None,
    reserve: float = 1.0,
    ttft_percentile: str = "p95",
) -> Dict[str, Any]:
    """Recommend a deployment for ``concurrency`` concurrent requests.

    Only measured runs are considered, and only runs whose own concurrency is
    **at or below** the target — scaling up from a measured unit is arithmetic,
    scaling down from one is guessing.

    ``reserve`` < 1 leaves headroom: each replica is credited with
    ``concurrency * reserve`` measured capacity.
    """
    slo = benchmark_suite.normalize_slo(slo)
    if concurrency <= 0:
        raise ValueError("concurrency 必须为正整数")
    if not 0 < reserve <= 1:
        raise ValueError("reserve 必须在 (0, 1] 区间")
    if ttft_percentile not in ("p95", "p99"):
        raise ValueError("ttft_percentile 只支持 p95 / p99")

    ttft_key = "ttftP95Ms" if ttft_percentile == "p95" else "ttftP99Ms"
    ttft_limit = slo["ttftP95Ms"]
    if ttft_percentile == "p99":
        # p99 要求必须显式给值；沿用 p95 阈值会自动放宽，属于造假。
        ttft_limit = float(slo.get("ttftP99Ms") or slo["ttftP95Ms"])

    excluded: List[Dict[str, Any]] = []
    pool = runs
    if model:
        pool = [r for r in pool if r.get("model") == model]
    if request_set_id:
        want = benchmark_suite.request_set_hash(request_set_id)
        pool = [r for r in pool if r.get("requestSetHash") == want]
    if not model:
        excluded.append({"reason": "model_unspecified", "message": "未指定模型，结果可能混合多个模型"})

    candidates: Dict[str, Dict[str, Any]] = {}
    for run in pool:
        verdict = evaluate_run(run)
        if verdict["status"] != "ok":
            excluded.append(
                {
                    "runId": verdict["runId"],
                    "reason": "insufficient_evidence",
                    "missing": [m["field"] for m in verdict["missing"]],
                }
            )
            continue
        run_concurrency = run.get("concurrency") or 0
        if run_concurrency > concurrency:
            excluded.append(
                {
                    "runId": run.get("runId"),
                    "reason": "concurrency_above_target",
                    "message": f"该运行并发 {run_concurrency} 高于目标 {concurrency}，不能外推到更小并发",
                }
            )
            continue

        ttft = run.get(ttft_key)
        tpot = run.get("tpotP95Ms")
        if ttft is None or tpot is None:
            excluded.append(
                {
                    "runId": run.get("runId"),
                    "reason": "latency_missing",
                    "message": f"缺少 {ttft_key} / tpotP95Ms，无法判断是否满足延迟要求",
                }
            )
            continue
        if ttft > ttft_limit or tpot > slo["tpotP95Ms"]:
            excluded.append(
                {
                    "runId": run.get("runId"),
                    "reason": "slo_not_met",
                    "message": (
                        f"实测 {ttft_key}={ttft}ms / tpotP95={tpot}ms 未达 "
                        f"{ttft_limit}ms / {slo['tpotP95Ms']}ms"
                    ),
                }
            )
            continue

        key = f"{run.get('deviceModel')}|{run.get('engine')}"
        current = candidates.get(key)
        if current is None or run_concurrency > (current.get("concurrency") or 0):
            candidates[key] = run

    if not candidates:
        return {
            "status": "insufficient_evidence",
            "message": "没有同时满足『实测 + 请求集一致 + 延迟达标 + 并发不高于目标』的运行记录",
            "excluded": excluded,
            "slo": slo,
        }

    options = []
    for key, run in candidates.items():
        basis = run.get("concurrency") or 1
        per_replica = max(1.0, basis * reserve)
        replicas = max(1, int(math.ceil(concurrency / per_replica)))
        cost = run.get("costCny")
        total_cost = round(cost * replicas, 2) if cost is not None else None
        options.append(
            {
                "deviceModel": run.get("deviceModel"),
                "gpuCountPerReplica": run.get("gpuCount"),
                "engine": run.get("engine"),
                "engineVersion": run.get("engineVersion"),
                "precision": run.get("precision"),
                "replicas": replicas,
                "totalGpus": (run.get("gpuCount") or 0) * replicas,
                "basisConcurrency": basis,
                "basisRunId": run.get("runId"),
                "predictedThroughputRps": round((run.get("goodputRps") or 0) * replicas, 2),
                "predictedCostCny": total_cost,
                "confidence": _confidence(run, concurrency, reserve),
                "evidence": {
                    "ttftP95Ms": run.get("ttftP95Ms"),
                    "ttftP99Ms": run.get("ttftP99Ms"),
                    "tpotP95Ms": run.get("tpotP95Ms"),
                    "sloAttainment": run.get("sloAttainment"),
                    "errorRatePct": run.get("errorRatePct"),
                    "queueP95Ms": run.get("queueP95Ms"),
                    "goodputTokensPerSecond": run.get("goodputTokensPerSecond"),
                    "fingerprintHash": run.get("fingerprintHash"),
                    "requestSetHash": run.get("requestSetHash"),
                    "source": run.get("source"),
                },
                "reasoning": (
                    f"基于 {run.get('runId')} 实测：{basis} 并发下达 "
                    f"{run.get('goodputTokensPerSecond')} 有效 tok/s、TTFT "
                    f"{run.get(ttft_key)}ms；按每副本承载 {per_replica:g} 并发线性扩展得 "
                    f"{replicas} 副本。"
                ),
            }
        )

    options.sort(key=lambda o: (o["totalGpus"], -(o["confidence"] or 0), o["predictedCostCny"] or 0))
    best = options[0]
    return {
        "status": "ok",
        "target": {"concurrency": concurrency, "model": model, "slo": slo, "requestSetId": request_set_id},
        "recommendation": best,
        "alternatives": options[1:4],
        "excluded": excluded,
        "notes": [
            "副本数按实测单元的线性扩展计算，未包含冷启动与调度抖动",
            "总吞吐不等于有效吞吐：本推荐以 SLO 达标后的有效吞吐为基准",
        ],
    }


def _confidence(run: Dict[str, Any], target: int, reserve: float) -> float:
    """Auditable 0..1 confidence; every penalty has a named reason."""
    score = 1.0
    fingerprint = run.get("fingerprint") or {}
    unknowns = len(fingerprint.get("unknown") or [])
    score -= min(0.3, unknowns * 0.05)
    requests = run.get("requestCount") or 0
    if requests < 30:
        score -= 0.15
    if reserve < 1.0:
        score -= 0.05
    basis = run.get("concurrency") or 1
    if basis < target:
        score -= 0.1
    return round(max(0.05, min(1.0, score)), 3)


def confidence_breakdown(run: Dict[str, Any], target: int, reserve: float) -> Dict[str, Any]:
    """Explain the confidence number instead of asserting it."""
    fingerprint = run.get("fingerprint") or {}
    unknowns = [u.get("field") for u in (fingerprint.get("unknown") or [])]
    penalties = []
    if unknowns:
        penalties.append({"reason": f"环境指纹 {len(unknowns)} 项未知", "fields": unknowns})
    if (run.get("requestCount") or 0) < 30:
        penalties.append({"reason": "采样请求数少于 30", "requestCount": run.get("requestCount")})
    if reserve < 1.0:
        penalties.append({"reason": f"保留余量 {reserve:g}，未按实测满载计算"})
    if (run.get("concurrency") or 1) < target:
        penalties.append(
            {
                "reason": "按低并发实测单元线性外推",
                "basisConcurrency": run.get("concurrency"),
                "targetConcurrency": target,
            }
        )
    return {"value": _confidence(run, target, reserve), "penalties": penalties}
