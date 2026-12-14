#!/usr/bin/env python
"""Run a standardized profiling workload and record real metrics.

This is the only supported way to produce P3 evidence. It:

1. builds prompts whose token count is verified with the server's ``/tokenize``
   endpoint (no "about 512 tokens" hand-waving),
2. runs a closed-loop concurrency ladder with streaming responses, measuring
   TTFT / TPOT per request from the stream itself,
3. reads queue time from the engine's own histogram (delta over the step),
4. computes total throughput **and** SLO-attained goodput separately,
5. refuses to write a row when the run produced no successful request.

Usage (text, against the in-cluster vLLM endpoint)::

    python scripts/collect/perf_run.py \
        --endpoint http://192.168.110.186:11434 \
        --model qwen3-coder:30b --set text-standard-v1 \
        --concurrency 1,4,8 --rounds 3 --confirm
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "console"))
sys.path.insert(0, str(REPO_ROOT / "scripts" / "collect"))

import benchmark_suite  # noqa: E402
import env_fingerprint  # noqa: E402
import profiling_store  # noqa: E402
from _stats import percentile  # noqa: E402


class PerfRunError(RuntimeError):
    pass


FILLER = (
    "The quick brown fox jumps over the lazy dog while the engineer measures "
    "latency on the rack. "
)


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------
def _http_json(url: str, payload: Optional[Dict[str, Any]] = None, timeout: float = 60.0) -> Any:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method="POST" if data else "GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - operator-supplied endpoint
        return json.loads(resp.read().decode("utf-8"))


def count_tokens(endpoint: str, model: str, text: str) -> int:
    body = _http_json(f"{endpoint}/tokenize", {"model": model, "prompt": text}, timeout=20.0)
    count = body.get("count")
    if not isinstance(count, int):
        raise PerfRunError(f"/tokenize 未返回有效 count：{body}")
    return count


def build_prompt(endpoint: str, model: str, target_tokens: int) -> Tuple[str, int]:
    """Grow the filler until the prompt hits ``target_tokens`` (±2 tokens)."""
    if target_tokens < 8:
        raise PerfRunError("target_tokens 过小")
    prefix = "Continue the passage below without commentary.\n\n"
    prefix_tokens = count_tokens(endpoint, model, prefix)

    lo, hi = 1, max(2, target_tokens)
    best = (1, count_tokens(endpoint, model, prefix + FILLER))
    while lo <= hi:
        mid = (lo + hi) // 2
        tokens = count_tokens(endpoint, model, prefix + FILLER * mid)
        if tokens <= target_tokens:
            best = (mid, tokens)
            lo = mid + 1
        else:
            hi = mid - 1

    repeats, tokens = best
    text = prefix + FILLER * repeats
    # Fine-tune with single words: an exact token count makes the goodput
    # arithmetic defensible.
    pad = 0
    while tokens < target_tokens and pad < 64:
        pad += 1
        candidate = text + " x" * pad
        candidate_tokens = count_tokens(endpoint, model, candidate)
        if candidate_tokens == target_tokens:
            return candidate, candidate_tokens
        if candidate_tokens > target_tokens:
            break
        text, tokens = candidate, candidate_tokens

    if tokens < target_tokens // 2:
        raise PerfRunError(f"无法构造 {target_tokens} token 提示（实际 {tokens}）")
    return text, tokens


@dataclass
class RequestSample:
    ttft_ms: Optional[float] = None
    tpot_ms: Optional[float] = None
    total_ms: Optional[float] = None
    output_tokens: int = 0
    prompt_tokens: int = 0
    ok: bool = True
    error: Optional[str] = None


def stream_chat(
    endpoint: str,
    model: str,
    prompt: str,
    max_tokens: int,
    temperature: float,
    seed: Optional[int],
    ignore_eos: bool,
    timeout: float,
) -> RequestSample:
    """One streamed request; TTFT/TPOT come from the token arrival times."""
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": temperature,
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    if seed is not None:
        payload["seed"] = seed
    if ignore_eos:
        payload["ignore_eos"] = True

    req = urllib.request.Request(
        f"{endpoint}/v1/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "Accept": "text/event-stream"},
        method="POST",
    )
    start = time.perf_counter()
    first: Optional[float] = None
    last: Optional[float] = None
    usage: Dict[str, Any] = {}
    chunks = 0
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            for raw in resp:
                line = raw.decode("utf-8", "replace").strip()
                if not line or not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    event = json.loads(data)
                except json.JSONDecodeError:
                    continue
                if event.get("usage"):
                    usage = event["usage"]
                for choice in event.get("choices") or []:
                    delta = choice.get("delta") or {}
                    if delta.get("content"):
                        now = time.perf_counter()
                        if first is None:
                            first = now
                        last = now
                        chunks += 1
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        return RequestSample(ok=False, error=str(exc))

    if first is None:
        return RequestSample(ok=False, error="流中没有内容分片（0 token 输出）")

    output_tokens = int(usage.get("completion_tokens") or chunks)
    prompt_tokens = int(usage.get("prompt_tokens") or 0)
    ttft_ms = (first - start) * 1000.0
    decode_seconds = (last - first) if last is not None else 0.0
    tpot_ms = (decode_seconds * 1000.0 / (output_tokens - 1)) if output_tokens > 1 else None
    return RequestSample(
        ttft_ms=round(ttft_ms, 2),
        tpot_ms=round(tpot_ms, 2) if tpot_ms is not None else None,
        total_ms=round((last - start) * 1000.0, 2) if last else None,
        output_tokens=output_tokens,
        prompt_tokens=prompt_tokens,
    )


# ---------------------------------------------------------------------------
# Engine-side queue time
# ---------------------------------------------------------------------------
def _queue_buckets(metrics_text: str) -> Dict[float, float]:
    buckets: Dict[float, float] = {}
    for line in metrics_text.splitlines():
        if not line.startswith("vllm:request_queue_time_seconds_bucket"):
            continue
        try:
            labels, value = line.rsplit(" ", 1)
            le = float(labels.split('le="')[1].split('"')[0])
            buckets[le] = buckets.get(le, 0.0) + float(value)
        except (IndexError, ValueError):
            continue
    return buckets


def _fetch_metrics(endpoint: str) -> Optional[str]:
    try:
        with urllib.request.urlopen(f"{endpoint}/metrics", timeout=10) as resp:  # noqa: S310
            return resp.read().decode("utf-8", "replace")
    except (urllib.error.URLError, OSError):
        return None


def _quantile_upper_bound(delta: Dict[float, float], q: float) -> Optional[Tuple[float, bool]]:
    """Conservative quantile from a cumulative histogram.

    vLLM's queue-time buckets are coarse (0.3, 0.5, 0.8, 1.0 ...). Interpolating
    inside a bucket invents precision — reporting "P95 = 285ms" when every
    request queued for less than 50ms is actively wrong. We return the upper
    bound of the bucket that contains the quantile instead, flagged as a bound.
    """
    if not delta:
        return None
    items = sorted(delta.items())
    total = max(v for _, v in items)
    if total <= 0:
        return None
    rank = q * total
    for le, cum in items:
        if cum >= rank:
            if le == float("inf"):
                return None
            return le, True
    return None


def measure_queue_p95(endpoint: str, before: Optional[str], after: Optional[str]) -> Dict[str, Any]:
    if not before or not after:
        return {"ms": None, "reason": "unavailable", "detail": "引擎未暴露 /metrics"}
    b, a = _queue_buckets(before), _queue_buckets(after)
    delta = {le: a.get(le, 0.0) - b.get(le, 0.0) for le in a}
    sampled = max(delta.values()) if delta else 0.0
    if sampled <= 0:
        return {
            "ms": None,
            "reason": "no_samples",
            "detail": "本次测量窗口内引擎没有新增排队样本",
        }
    bound = _quantile_upper_bound(delta, 0.95)
    if bound is None:
        return {"ms": None, "reason": "unbounded", "detail": "P95 落在 +Inf 桶，无法给出上界"}
    return {
        "ms": round(bound[0] * 1000.0, 1),
        "reason": "ok",
        "upperBound": bound[1],
        "sampleCount": int(sampled),
    }


# ---------------------------------------------------------------------------
# Ladder execution
# ---------------------------------------------------------------------------
@dataclass
class StepResult:
    concurrency: int
    samples: List[RequestSample] = field(default_factory=list)
    wall_seconds: float = 0.0
    queue: Dict[str, Any] = field(default_factory=dict)


def run_step(
    endpoint: str,
    model: str,
    prompt: str,
    step: Dict[str, Any],
    concurrency: int,
    rounds: int,
    timeout: float,
) -> StepResult:
    samples: List[RequestSample] = []
    lock = threading.Lock()

    def worker() -> None:
        for _ in range(rounds):
            sample = stream_chat(
                endpoint,
                model,
                prompt,
                max_tokens=int(step["outputTokens"]["p50"]),
                temperature=float(step["sampling"].get("temperature", 0.0)),
                seed=step["sampling"].get("seed"),
                ignore_eos=bool(step["sampling"].get("ignoreEos", True)),
                timeout=timeout,
            )
            with lock:
                samples.append(sample)

    before = _fetch_metrics(endpoint)
    start = time.perf_counter()
    threads = [threading.Thread(target=worker) for _ in range(concurrency)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.perf_counter() - start
    after = _fetch_metrics(endpoint)

    return StepResult(
        concurrency=concurrency,
        samples=samples,
        wall_seconds=round(wall, 3),
        queue=measure_queue_p95(endpoint, before, after),
    )


def summarize(
    result: StepResult, slo: Dict[str, float], card_hour_rate: Optional[float], gpu_count: Optional[int]
) -> Dict[str, Any]:
    ok_samples = [s for s in result.samples if s.ok]
    if not ok_samples:
        raise PerfRunError(
            f"并发 {result.concurrency} 没有任何成功请求，拒绝写入零值："
            + "; ".join({(s.error or "unknown") for s in result.samples})
        )

    ttfts = [s.ttft_ms for s in ok_samples if s.ttft_ms is not None]
    tpots = [s.tpot_ms for s in ok_samples if s.tpot_ms is not None]
    compliant = [
        s
        for s in ok_samples
        if s.ttft_ms is not None
        and s.ttft_ms <= slo["ttftP95Ms"]
        and (s.tpot_ms is None or s.tpot_ms <= slo["tpotP95Ms"])
    ]

    total_tokens = sum(s.output_tokens for s in ok_samples)
    good_tokens = sum(s.output_tokens for s in compliant)
    errors = len(result.samples) - len(ok_samples)

    cost = None
    cost_per_million = None
    if card_hour_rate is not None and gpu_count:
        cost = round(result.wall_seconds / 3600.0 * card_hour_rate * gpu_count, 6)
        if good_tokens > 0:
            cost_per_million = round(cost / (good_tokens / 1_000_000.0), 4)

    return {
        "throughputRps": round(len(ok_samples) / result.wall_seconds, 4),
        "outputTokensPerSecond": round(total_tokens / result.wall_seconds, 3),
        "goodputRps": round(len(compliant) / result.wall_seconds, 4),
        "goodputTokensPerSecond": round(good_tokens / result.wall_seconds, 3),
        "sloAttainment": round(len(compliant) / len(ok_samples), 4),
        "errorRatePct": round(errors / len(result.samples) * 100.0, 3),
        "queueP95Ms": result.queue.get("ms"),
        "queueStatus": result.queue.get("reason"),
        "queueDetail": result.queue.get("detail"),
        "queueUpperBound": bool(result.queue.get("upperBound")),
        "ttftP50Ms": percentile(ttfts, 0.50),
        "ttftP95Ms": percentile(ttfts, 0.95),
        "ttftP99Ms": percentile(ttfts, 0.99),
        "tpotP50Ms": percentile(tpots, 0.50),
        "tpotP95Ms": percentile(tpots, 0.95),
        "requestCount": len(ok_samples),
        "errorCount": errors,
        "outputTokensTotal": total_tokens,
        "wallSeconds": result.wall_seconds,
        "costCny": cost,
        "costPerMillionGoodTokens": cost_per_million,
        "medianPromptTokens": int(statistics.median([s.prompt_tokens for s in ok_samples])),
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def parse_ladder(raw: Optional[str], default: List[int]) -> List[int]:
    if not raw:
        return list(default)
    try:
        values = sorted({int(v) for v in raw.split(",") if v.strip()})
    except ValueError:
        raise PerfRunError("--concurrency 必须是逗号分隔的整数") from None
    if not values or values[0] <= 0:
        raise PerfRunError("--concurrency 必须为正整数")
    return values


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="标准请求集性能实测")
    parser.add_argument("--endpoint", required=True, help="推理服务根地址，如 http://192.168.110.186:11434")
    parser.add_argument("--model", required=True)
    parser.add_argument("--set", dest="set_id", default="text-standard-v1")
    parser.add_argument("--concurrency", default=None, help="覆盖请求集的并发阶梯，如 1,4,8")
    parser.add_argument("--rounds", type=int, default=None, help="每个 worker 的请求数（默认取请求集）")
    parser.add_argument("--slo", default=None, help="JSON，如 '{\"ttftP95Ms\":1000,\"tpotP95Ms\":50}'")
    parser.add_argument("--ttft-ms", type=float, default=None)
    parser.add_argument("--tpot-ms", type=float, default=None)
    parser.add_argument("--error-pct", type=float, default=None)
    parser.add_argument("--data-dir", default="console/data")
    parser.add_argument("--engine", default="vllm")
    parser.add_argument("--engine-version", default=None)
    parser.add_argument("--precision", default=None)
    parser.add_argument("--gpu-count", type=int, default=None)
    parser.add_argument("--device-uuid", default=None)
    parser.add_argument("--device-model", default=None)
    parser.add_argument("--card-hour-rate", type=float, default=None, help="单卡小时成本，用于单位有效吞吐成本")
    parser.add_argument("--tensor-parallel", type=int, default=None)
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--dry-run", action="store_true", help="只打印计划，不发请求")
    parser.add_argument("--confirm", action="store_true", help="确认对目标服务发起压测流量")
    args = parser.parse_args(argv)

    try:
        request_set = benchmark_suite.get_request_set(args.set_id)
        ladder = parse_ladder(args.concurrency, request_set.get("concurrencyLadder", [1]))
        rounds = args.rounds or int(request_set.get("repetitions", 3))
        slo = benchmark_suite.normalize_slo(json.loads(args.slo) if args.slo else None)
    except (benchmark_suite.BenchmarkSuiteError, json.JSONDecodeError) as exc:
        print(f"参数错误：{exc}", file=sys.stderr)
        return 2

    if args.ttft_ms is not None:
        slo["ttftP95Ms"] = float(args.ttft_ms)
    if args.tpot_ms is not None:
        slo["tpotP95Ms"] = float(args.tpot_ms)
    if args.error_pct is not None:
        slo["errorRatePct"] = float(args.error_pct)

    set_hash = benchmark_suite.request_set_hash(args.set_id)
    plan = {
        "endpoint": args.endpoint,
        "model": args.model,
        "requestSet": args.set_id,
        "requestSetHash": set_hash[:12],
        "concurrencyLadder": ladder,
        "roundsPerWorker": rounds,
        "requestsPerStep": {c: c * rounds for c in ladder},
        "slo": slo,
        "inputTokensTarget": request_set["inputTokens"]["p50"],
        "outputTokens": request_set["outputTokens"]["p50"],
    }
    if args.dry_run:
        print(json.dumps({"status": "dry_run", "plan": plan}, ensure_ascii=False, indent=2))
        return 0
    if not args.confirm:
        print("拒绝执行：需要 --confirm 才会向目标服务发送压测流量", file=sys.stderr)
        return 2

    data_dir = Path(args.data_dir)
    if not data_dir.is_absolute():
        data_dir = REPO_ROOT / data_dir
    db_path = data_dir / "profiling.db"

    try:
        prompt, prompt_tokens = build_prompt(
            args.endpoint, args.model, int(request_set["inputTokens"]["p50"])
        )
    except (PerfRunError, urllib.error.URLError, OSError) as exc:
        print(f"构造标准提示失败：{exc}", file=sys.stderr)
        return 3

    engine_version = args.engine_version
    if not engine_version:
        try:
            engine_version = _http_json(f"{args.endpoint}/version", timeout=10).get("version")
        except (urllib.error.URLError, OSError, json.JSONDecodeError):
            engine_version = None

    fingerprint = env_fingerprint.collect(
        model=args.model,
        engine=args.engine,
        engine_version=engine_version,
        precision=args.precision,
        parallel={"tp": args.tensor_parallel},
        device_uuids=[args.device_uuid] if args.device_uuid else None,
    )
    if args.device_model:
        # The operator may name the card when nvidia-smi is not reachable from
        # the harness host; record it as a declared fact, not a measured one.
        fingerprint["hardware"]["gpus"] = [
            {"uuid": args.device_uuid, "model": args.device_model, "vramGb": None, "declared": True}
        ]
        fingerprint["hardware"]["gpuCount"] = args.gpu_count or 1
        fingerprint["hardware"]["status"] = "declared"
        fingerprint["unknown"] = [
            u for u in fingerprint["unknown"] if u["field"] != "hardware.gpus"
        ]
        fingerprint["unknown"].append(
            {"field": "hardware.gpus[0].vramGb", "reason": "显存由调用方声明，未经 nvidia-smi 校验"}
        )
        fingerprint["hash"] = env_fingerprint.fingerprint_hash(fingerprint)

    print(
        json.dumps(
            {
                "phase": "fingerprint",
                "promptTokens": prompt_tokens,
                "fingerprintHash": fingerprint["hash"][:12],
                "unknown": [u["field"] for u in fingerprint["unknown"]],
            },
            ensure_ascii=False,
        ),
        flush=True,
    )

    written: List[Dict[str, Any]] = []
    for concurrency in ladder:
        print(json.dumps({"phase": "step", "concurrency": concurrency}, ensure_ascii=False), flush=True)
        try:
            result = run_step(
                args.endpoint,
                args.model,
                prompt,
                request_set,
                concurrency,
                rounds,
                args.timeout,
            )
            metrics = summarize(result, slo, args.card_hour_rate, args.gpu_count)
        except PerfRunError as exc:
            print(json.dumps({"step": concurrency, "status": "skipped", "reason": str(exc)}, ensure_ascii=False))
            continue

        run_id = benchmark_suite.single_concurrency_run_id(args.set_id, args.model, concurrency)
        queue_note = (
            f"队列 P95≤{metrics['queueP95Ms']}ms（引擎直方图上界，保守值）"
            if metrics["queueUpperBound"]
            else f"队列时间不可评估（{metrics['queueStatus']}: {metrics['queueDetail']}）"
        )
        record = {
            "run_id": run_id,
            "workload": request_set["workload"],
            "model": args.model,
            "precision": args.precision,
            "engine": args.engine,
            "engine_version": engine_version,
            "device_model": args.device_model
            or (fingerprint["hardware"]["gpus"][0]["model"] if fingerprint["hardware"]["gpus"] else None),
            "device_uuid": args.device_uuid,
            "gpu_count": args.gpu_count or fingerprint["hardware"]["gpuCount"],
            "concurrency": concurrency,
            "request_set_id": args.set_id,
            "request_set_hash": set_hash,
            "fingerprint_hash": fingerprint["hash"],
            "fingerprint_json": fingerprint,
            "slo_json": slo,
            "throughput_rps": metrics["throughputRps"],
            "output_tokens_per_second": metrics["outputTokensPerSecond"],
            "goodput_rps": metrics["goodputRps"],
            "goodput_tokens_per_second": metrics["goodputTokensPerSecond"],
            "slo_attainment": metrics["sloAttainment"],
            "error_rate_pct": metrics["errorRatePct"],
            "queue_p95_ms": metrics["queueP95Ms"],
            "ttft_p50_ms": metrics["ttftP50Ms"],
            "ttft_p95_ms": metrics["ttftP95Ms"],
            "ttft_p99_ms": metrics["ttftP99Ms"],
            "tpot_p50_ms": metrics["tpotP50Ms"],
            "tpot_p95_ms": metrics["tpotP95Ms"],
            "request_count": metrics["requestCount"],
            "error_count": metrics["errorCount"],
            "output_tokens_total": metrics["outputTokensTotal"],
            "wall_seconds": metrics["wallSeconds"],
            "cost_cny": metrics["costCny"],
            "cost_per_million_good_tokens": metrics["costPerMillionGoodTokens"],
            "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "source": profiling_store.SOURCE_MEASURED,
            "notes": (
                f"promptTokens≈{metrics['medianPromptTokens']}, "
                f"maxTokens={request_set['outputTokens']['p50']}; {queue_note}"
            ),
        }
        profiling_store.record_perf_run(record, db_path)
        written.append(
            {
                "runId": run_id,
                "concurrency": concurrency,
                "goodputTokensPerSecond": metrics["goodputTokensPerSecond"],
                "throughputRps": metrics["throughputRps"],
                "sloAttainment": metrics["sloAttainment"],
                "ttftP95Ms": metrics["ttftP95Ms"],
                "ttftP99Ms": metrics["ttftP99Ms"],
                "tpotP95Ms": metrics["tpotP95Ms"],
                "queueP95Ms": metrics["queueP95Ms"],
                "queueNote": queue_note,
                "errorRatePct": metrics["errorRatePct"],
            }
        )
        print(json.dumps({"phase": "recorded", **written[-1]}, ensure_ascii=False), flush=True)

    if not written:
        print("没有写入任何运行记录：全部并发档位都缺少成功请求", file=sys.stderr)
        return 4

    print(json.dumps({"status": "ok", "db": str(db_path), "runs": written}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
