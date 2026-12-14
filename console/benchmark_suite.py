"""Standardized request sets and SLO definitions for heterogeneous profiling.

Why this module exists
----------------------
A performance number is only comparable when the *work* was the same. Before
this module the platform compared results measured with arbitrary prompts,
arbitrary output lengths and arbitrary concurrency, then ranked devices by a
vendor coefficient — which produced numbers that could not be reproduced or
defended.

The rule enforced here: every profiling run must declare a request-set id and
carry the hash of that definition. Two runs may only be compared when their
hashes match. Anything else is rejected as incomparable rather than averaged
into a pretty table.
"""

import hashlib
import json
from typing import Any, Dict, Iterable, List, Optional


class BenchmarkSuiteError(ValueError):
    """Raised for unknown request sets or malformed SLO definitions."""


# ---------------------------------------------------------------------------
# Standard request sets
# ---------------------------------------------------------------------------
# Token counts are *targets* for prompt construction. The runner records the
# token counts the server actually reported (``usage``) and stores both, so a
# drifting prompt builder shows up in the data instead of hiding.
STANDARD_SETS: Dict[str, Dict[str, Any]] = {
    "text-standard-v1": {
        "setId": "text-standard-v1",
        "version": 1,
        "workload": "text",
        "description": "文本推理标准请求集：固定输入/输出长度分布 + 并发阶梯",
        "inputTokens": {"min": 128, "p50": 512, "p95": 2048, "max": 4096},
        "outputTokens": {"min": 32, "p50": 128, "p95": 512, "max": 1024},
        "concurrencyLadder": [1, 4, 8, 16, 32],
        "sampling": {
            "temperature": 0.0,
            "topP": 1.0,
            "seed": 20261214,
            "ignoreEos": True,
            "stream": True,
        },
        "repetitions": 3,
    },
    "video-standard-v1": {
        "setId": "video-standard-v1",
        "version": 1,
        "workload": "video",
        "description": "视频生成标准请求集：固定分辨率/帧数/步数 + 并发阶梯",
        "resolution": {"width": 832, "height": 480},
        "frames": 81,
        "steps": 20,
        "concurrencyLadder": [1, 2, 4],
        "sampling": {"seed": 20261214},
        "repetitions": 2,
    },
}

# Default SLO used when the caller does not supply one. Kept explicit (rather
# than an implicit constant inside the recommender) so that every stored run
# records the threshold it was graded against.
DEFAULT_SLO: Dict[str, float] = {
    "ttftP95Ms": 1000.0,
    "tpotP95Ms": 50.0,
    "errorRatePct": 1.0,
}

# Required thresholds plus optional stricter percentiles. ``ttftP99Ms`` is
# opt-in: if a caller asks for p99 they must state the p99 bound explicitly,
# otherwise the p95 bound would silently be reused for a stricter claim.
SLO_FIELDS = ("ttftP95Ms", "ttftP99Ms", "tpotP95Ms", "tpotP99Ms", "errorRatePct")
SLO_REQUIRED = ("ttftP95Ms", "tpotP95Ms", "errorRatePct")


def get_request_set(set_id: str) -> Dict[str, Any]:
    """Return a copy of a standard request set."""
    try:
        return json.loads(json.dumps(STANDARD_SETS[set_id]))
    except KeyError:
        raise BenchmarkSuiteError(
            f"未知请求集 {set_id!r}；可用：{', '.join(sorted(STANDARD_SETS))}"
        ) from None


def list_request_sets() -> List[Dict[str, Any]]:
    return [get_request_set(k) for k in sorted(STANDARD_SETS)]


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def canonical_hash(obj: Any) -> str:
    return hashlib.sha256(canonical_json(obj).encode("utf-8")).hexdigest()


def request_set_hash(set_id: str) -> str:
    """Stable hash of the *definition*, not of any measurement."""
    return canonical_hash(get_request_set(set_id))


def normalize_slo(slo: Optional[Dict[str, Any]]) -> Dict[str, float]:
    """Validate and normalize an SLO spec. Required keys fall back to default."""
    merged: Dict[str, float] = dict(DEFAULT_SLO)
    if slo:
        for key, value in slo.items():
            if key not in SLO_FIELDS:
                raise BenchmarkSuiteError(f"未知 SLO 字段 {key!r}；允许：{', '.join(SLO_FIELDS)}")
            try:
                merged[key] = float(value)
            except (TypeError, ValueError):
                raise BenchmarkSuiteError(f"SLO 字段 {key!r} 必须是数字") from None
    for key, value in merged.items():
        if value < 0:
            raise BenchmarkSuiteError(f"SLO 字段 {key!r} 不能为负")
    return merged


def slo_hash(slo: Dict[str, float]) -> str:
    return canonical_hash(normalize_slo(slo))


def single_concurrency_run_id(set_id: str, model: str, concurrency: int) -> str:
    """Deterministic id so re-running a cell replaces instead of duplicating."""
    digest = canonical_hash(
        {"set": set_id, "model": model, "concurrency": int(concurrency)}
    )[:10]
    return f"run-{digest}"


def assert_same_set(runs: Iterable[Dict[str, Any]]) -> Optional[str]:
    """Return the shared request-set hash, or ``None`` when runs disagree."""
    hashes = {r.get("requestSetHash") for r in runs}
    if len(hashes) == 1:
        return hashes.pop()
    return None
