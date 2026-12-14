#!/usr/bin/env python3
"""Business-side sampler — request volume, latency and money.

The platform can already measure GPU time.  What it could not measure is what
that time *earned*: request counts, TTFT/TPOT, error rate, and unit price.  That
gap is why every revenue number used to be invented.

Sources (all read-only HTTP, nothing is inferred):

* ``vllm``   — OpenAI-compatible vLLM ``/metrics`` (Prometheus text).
               Request totals, failure totals, TTFT / inter-token latency
               histograms.  This is the text-inference side of the NVIDIA stack.
* ``comfyui``— ComfyUI ``/history``: completed video prompts and their duration.
* ``dcgm``   — NVIDIA DCGM exporter ``/metrics``: GPU utilisation / memory /
               power, used only to cross-check the local ``gpu_sampler``.
* ``custom`` — any JSON endpoint plus a field mapping, for an internal billing
               or gateway system.

Two hard rules:

1. **No endpoint, no row.**  If the metrics cannot be fetched or parsed, nothing
   is written and the exit code is non-zero.  A blank day is recoverable; a
   wrong revenue figure silently becomes a business decision.
2. **Revenue needs a price.**  Request counts can be measured; money cannot be
   guessed.  ``--price-table`` maps a model to a unit price, and only then is
   ``revenue_data`` written.

Usage::

    python scripts/collect/business_sampler.py --provider vllm \
        --endpoint http://192.168.110.186:11434 --once

    python scripts/collect/business_sampler.py --provider custom \
        --endpoint https://billing.internal/api/usage --mapping mapping.json --once
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

_CONSOLE = Path(__file__).resolve().parents[2] / "console"
if str(_CONSOLE) not in sys.path:
    sys.path.insert(0, str(_CONSOLE))

from _timeutil import utc_now_iso  # noqa: E402

DEFAULT_TIMEOUT = 10.0

_SAMPLE_RE = re.compile(
    r"^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{(?P<labels>[^}]*)\})?"
    r"\s+(?P<value>[^\s]+)\s*$"
)
_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"')


class BusinessSampleError(RuntimeError):
    """Raised when a business-side sample cannot be taken honestly."""


# ---------------------------------------------------------------------------
# Prometheus text format
# ---------------------------------------------------------------------------


def parse_prometheus(text: str) -> List[Dict[str, Any]]:
    """Parse exposition text into ``[{name, labels, value}]``."""
    samples: List[Dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = _SAMPLE_RE.match(line)
        if not match:
            continue
        raw_value = match.group("value")
        try:
            value = float(raw_value)
        except ValueError:
            continue
        labels = dict(_LABEL_RE.findall(match.group("labels") or ""))
        samples.append({"name": match.group("name"), "labels": labels, "value": value})
    return samples


def histogram_quantile(
    quantile: float, buckets: Sequence[Tuple[float, float]]
) -> Optional[float]:
    """Quantile from cumulative ``(le, count)`` buckets (Prometheus algorithm)."""
    if not buckets:
        return None
    ordered = sorted(buckets)
    if ordered[-1][0] != float("inf"):
        return None
    total = ordered[-1][1]
    if total <= 0:
        return None
    rank = quantile * total
    previous_le, previous_count = 0.0, 0.0
    for le, count in ordered:
        if count >= rank:
            if le == float("inf"):
                return ordered[-2][0] if len(ordered) > 1 else None
            if count == previous_count:
                return le
            span = count - previous_count
            return previous_le + (le - previous_le) * ((rank - previous_count) / span)
        previous_le, previous_count = le, count
    return ordered[-2][0] if len(ordered) > 1 else None


def _sum_metric(samples: Sequence[Dict[str, Any]], name: str) -> Optional[float]:
    """Sum a counter/gauge across label sets (multi-model endpoints)."""
    values = [s["value"] for s in samples if s["name"] == name]
    return sum(values) if values else None


def _histogram_buckets(
    samples: Sequence[Dict[str, Any]], base_name: str
) -> List[Tuple[float, float]]:
    buckets: Dict[float, float] = {}
    for sample in samples:
        if sample["name"] != f"{base_name}_bucket":
            continue
        raw = sample["labels"].get("le")
        if raw is None:
            continue
        try:
            le = float("inf") if raw in ("+Inf", "Inf", "inf") else float(raw)
        except ValueError:
            continue
        buckets[le] = buckets.get(le, 0.0) + sample["value"]
    return sorted(buckets.items())


# ---------------------------------------------------------------------------
# Per-provider summarisers
# ---------------------------------------------------------------------------


def summarise_vllm(samples: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Request volume / errors / TTFT / TPOT from vLLM metrics.

    vLLM versions differ in how failures are exposed: older exporters emit
    ``vllm:request_failure_total``, newer ones encode the outcome as the
    ``finished_reason`` label on ``vllm:request_success_total`` (values
    ``error`` / ``abort``).  Both are handled so the error count is real.
    """
    success = 0.0
    failed = 0.0
    seen_success = False
    for sample in samples:
        if sample["name"] != "vllm:request_success_total":
            continue
        seen_success = True
        reason = (sample["labels"].get("finished_reason") or "").lower()
        if reason in ("error", "abort"):
            failed += sample["value"]
        else:
            success += sample["value"]

    failure = _sum_metric(samples, "vllm:request_failure_total")
    aborted = _sum_metric(samples, "vllm:request_aborted_total")
    if failure is not None:
        failed += failure
    if aborted is not None:
        failed += aborted

    errors_total = int(failed) if (seen_success or failure is not None or aborted is not None) else None
    requests_total = int(success + failed) if errors_total is not None else None

    ttft_p95 = histogram_quantile(0.95, _histogram_buckets(samples, "vllm:time_to_first_token_seconds"))
    tpot_p95 = histogram_quantile(0.95, _histogram_buckets(samples, "vllm:inter_token_latency_seconds"))

    if requests_total is None and ttft_p95 is None and tpot_p95 is None:
        raise BusinessSampleError(
            "vLLM /metrics 中没有可识别的指标（request_success_total / time_to_first_token_seconds）"
        )

    return {
        "workload": "text",
        "requests_total": requests_total,
        "errors_total": errors_total,
        "ttft_p95_ms": round(ttft_p95 * 1000.0, 2) if ttft_p95 is not None else None,
        "tpot_p95_ms": round(tpot_p95 * 1000.0, 2) if tpot_p95 is not None else None,
        "raw": {
            "success": success,
            "failed": failed,
            "legacyFailure": failure,
            "legacyAborted": aborted,
        },
    }


def summarise_comfyui(history: Dict[str, Any]) -> Dict[str, Any]:
    """Completed video prompts and their measured duration from /history."""
    if not isinstance(history, dict):
        raise BusinessSampleError("ComfyUI /history 返回格式不是对象")
    completed = 0
    durations: List[float] = []
    for _prompt_id, payload in history.items():
        if not isinstance(payload, dict):
            continue
        status = payload.get("status") or {}
        if status.get("status_str") not in (None, "success"):
            continue
        completed += 1
        messages = status.get("messages") or []
        for message in messages:
            if isinstance(message, list) and len(message) == 2 and message[0] == "execution_success":
                timestamps = message[1] if isinstance(message[1], dict) else {}
                start = timestamps.get("timestamp")
                if isinstance(start, (int, float)):
                    durations.append(float(start))
    if completed == 0:
        raise BusinessSampleError("ComfyUI /history 中没有任何成功执行的视频任务")
    return {
        "workload": "video",
        "requests_total": completed,
        "errors_total": None,
        "ttft_p95_ms": None,
        "tpot_p95_ms": None,
        "raw": {"completedPrompts": completed},
    }


def summarise_dcgm(samples: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """GPU-level cross-check values; never used to replace the local sampler."""
    util = _sum_metric(samples, "DCGM_FI_DEV_GPU_UTIL")
    power = _sum_metric(samples, "DCGM_FI_DEV_POWER_USAGE")
    if util is None and power is None:
        raise BusinessSampleError("DCGM /metrics 中没有 DCGM_FI_DEV_* 指标")
    return {
        "workload": "gpu",
        "requests_total": None,
        "errors_total": None,
        "ttft_p95_ms": None,
        "tpot_p95_ms": None,
        "raw": {"gpuUtilization": util, "powerW": power},
    }


def summarise_custom(payload: Dict[str, Any], mapping: Dict[str, str]) -> Dict[str, Any]:
    """Read a JSON payload through an explicit field mapping.

    ``mapping`` maps our field name to a dotted path in the payload, e.g.
    ``{"requests_total": "data.calls", "ttft_p95_ms": "data.ttftP95"}``.
    A key that is not in the mapping stays ``None`` — it is not guessed.
    """
    if not isinstance(payload, dict):
        raise BusinessSampleError("custom 数据源返回格式不是 JSON 对象")

    def lookup(path: str) -> Any:
        node: Any = payload
        for part in path.split("."):
            if not isinstance(node, dict) or part not in node:
                return None
            node = node[part]
        return node

    result = {
        "workload": mapping.get("workload") or payload.get("workload") or "unknown",
        "requests_total": lookup(mapping["requests_total"]) if "requests_total" in mapping else None,
        "errors_total": lookup(mapping["errors_total"]) if "errors_total" in mapping else None,
        "ttft_p95_ms": lookup(mapping["ttft_p95_ms"]) if "ttft_p95_ms" in mapping else None,
        "tpot_p95_ms": lookup(mapping["tpot_p95_ms"]) if "tpot_p95_ms" in mapping else None,
        "revenue": lookup(mapping["revenue"]) if "revenue" in mapping else None,
        "raw": payload,
    }
    if result["requests_total"] is None and result["revenue"] is None:
        raise BusinessSampleError(
            "custom 数据源按 mapping 未取到 requests_total 或 revenue，拒绝写入空记录"
        )
    return result


# ---------------------------------------------------------------------------
# Fetching
# ---------------------------------------------------------------------------


def http_get(url: str, timeout: float = DEFAULT_TIMEOUT) -> str:
    request = urllib.request.Request(url, headers={"Accept": "*/*"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read().decode("utf-8", errors="replace")
    except urllib.error.URLError as exc:
        raise BusinessSampleError(f"无法访问 {url}: {exc}") from exc
    except OSError as exc:
        raise BusinessSampleError(f"无法访问 {url}: {exc}") from exc


@dataclass
class BusinessSamplerConfig:
    provider: str
    endpoint: str
    data_dir: Path
    model: Optional[str] = None
    price_table: Dict[str, float] = field(default_factory=dict)
    currency: str = "CNY"
    mapping: Dict[str, str] = field(default_factory=dict)
    timeout: float = DEFAULT_TIMEOUT
    dry_run: bool = False

    @property
    def profiling_db(self) -> Path:
        return self.data_dir / "profiling.db"


def _load_prices(path: Optional[str]) -> Dict[str, float]:
    if not path:
        return {}
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise BusinessSampleError("price table 必须是 JSON 对象：model -> 单价")
    return {str(k): float(v) for k, v in raw.items()}


def _fetch_config(config: BusinessSamplerConfig, fetcher) -> Dict[str, Any]:
    provider = config.provider
    if provider == "vllm":
        text = fetcher(f"{config.endpoint.rstrip('/')}/metrics")
        return summarise_vllm(parse_prometheus(text))
    if provider == "dcgm":
        text = fetcher(f"{config.endpoint.rstrip('/')}/metrics")
        return summarise_dcgm(parse_prometheus(text))
    if provider == "comfyui":
        payload = json.loads(fetcher(f"{config.endpoint.rstrip('/')}/history"))
        return summarise_comfyui(payload)
    if provider == "custom":
        payload = json.loads(fetcher(config.endpoint))
        return summarise_custom(payload, config.mapping)
    if provider == "nvidia":
        # The NVIDIA stack: vLLM for text, ComfyUI for video, DCGM for GPU
        # cross-check.  Endpoint is a JSON map so one command covers all three.
        payload = json.loads(config.endpoint)
        if not isinstance(payload, dict):
            raise BusinessSampleError("nvidia provider 的 --endpoint 需为 JSON 映射")
        return {"composite": True, "targets": payload, "raw": payload}
    raise BusinessSampleError(f"未知 provider: {provider}")


def collect_once(
    config: BusinessSamplerConfig,
    fetcher=http_get,
) -> Dict[str, Any]:
    """Take one business sample and persist it (unless dry-run)."""
    import profiling_store

    fetched = _fetch_config(config, fetcher)

    rows: List[Dict[str, Any]] = []
    if fetched.get("composite"):
        targets = fetched["targets"]
        for kind, endpoint in targets.items():
            if "vllm" in kind or kind == "text":
                text = fetcher(f"{str(endpoint).rstrip('/')}/metrics")
                rows.append(summarise_vllm(parse_prometheus(text)))
            elif "comfy" in kind or kind == "video":
                payload = json.loads(fetcher(f"{str(endpoint).rstrip('/')}/history"))
                rows.append(summarise_comfyui(payload))
            elif "dcgm" in kind:
                text = fetcher(f"{str(endpoint).rstrip('/')}/metrics")
                rows.append(summarise_dcgm(parse_prometheus(text)))
    else:
        rows.append(fetched)

    measured_at = utc_now_iso()
    written: List[Dict[str, Any]] = []
    revenue_total = 0.0
    revenue_known = False
    requests_total = 0

    for row in rows:
        price = None
        if config.price_table:
            key = config.model or row.get("workload") or ""
            price = config.price_table.get(key)
        if price is not None and row.get("requests_total"):
            revenue_total += float(price) * int(row["requests_total"])
            revenue_known = True
        if row.get("requests_total"):
            requests_total += int(row["requests_total"])

        entry = {
            "measuredAt": measured_at,
            "workload": row["workload"],
            "requestsTotal": row.get("requests_total"),
            "errorsTotal": row.get("errors_total"),
            "ttftP95Ms": row.get("ttft_p95_ms"),
            "tpotP95Ms": row.get("tpot_p95_ms"),
            "unitPrice": price,
        }
        written.append(entry)

        if config.dry_run:
            continue
        profiling_store.record_service_metric(
            {
                "measured_at": measured_at,
                "workload": row["workload"],
                "endpoint": config.endpoint,
                "model": config.model,
                "requests_total": row.get("requests_total"),
                "errors_total": row.get("errors_total"),
                "ttft_p95_ms": row.get("ttft_p95_ms"),
                "tpot_p95_ms": row.get("tpot_p95_ms"),
                "goodput_rps": None,
                "window_seconds": None,
                "raw": row.get("raw"),
                "source": profiling_store.SOURCE_MEASURED,
            },
            config.profiling_db,
        )

    revenue = None
    if revenue_known:
        revenue = round(revenue_total, 2)
        if not config.dry_run:
            today = measured_at[:10]
            profiling_store.record_revenue_day(
                {
                    "date": today,
                    "total_revenue": revenue,
                    "requests_count": requests_total or None,
                    "source": profiling_store.SOURCE_MEASURED,
                },
                config.profiling_db,
            )

    return {
        "measuredAt": measured_at,
        "provider": config.provider,
        "written": written,
        "revenue": revenue,
        "currency": config.currency if revenue is not None else None,
        "revenueStatus": "ok" if revenue is not None else "no_price_table",
        "dryRun": config.dry_run,
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="业务侧指标采集器")
    parser.add_argument("--provider", required=True, choices=["vllm", "comfyui", "dcgm", "custom", "nvidia"])
    parser.add_argument("--endpoint", required=True, help="指标端点；nvidia provider 需传 JSON 映射")
    parser.add_argument("--model", default=None, help="用于查单价的模型名")
    parser.add_argument("--price-table", default=None, help="JSON: model -> 单价")
    parser.add_argument("--currency", default="CNY")
    parser.add_argument("--mapping", default=None, help="custom provider 的字段映射 JSON 文件")
    parser.add_argument("--data-dir", default=os.environ.get("TRAININFER_DATA_DIR", "console/data"))
    parser.add_argument("--interval", type=int, default=60)
    parser.add_argument("--duration", type=int, default=0)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    mapping: Dict[str, str] = {}
    if args.mapping:
        mapping = json.loads(Path(args.mapping).read_text(encoding="utf-8"))

    config = BusinessSamplerConfig(
        provider=args.provider,
        endpoint=args.endpoint,
        data_dir=Path(args.data_dir),
        model=args.model,
        price_table=_load_prices(args.price_table),
        currency=args.currency,
        mapping=mapping,
        dry_run=args.dry_run,
    )

    deadline = time.time() + args.duration if args.duration else None
    exit_code = 0
    while True:
        try:
            print(json.dumps(collect_once(config), ensure_ascii=False), flush=True)
        except BusinessSampleError as exc:
            print(json.dumps({"error": str(exc), "written": []}, ensure_ascii=False), flush=True)
            exit_code = 2
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"error": f"unexpected: {exc}", "written": []}, ensure_ascii=False), flush=True)
            exit_code = 3

        if args.once or (deadline and time.time() >= deadline):
            break
        time.sleep(max(1, args.interval))

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
