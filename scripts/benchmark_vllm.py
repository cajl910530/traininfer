#!/usr/bin/env python3
"""vLLM 推理容量压测脚本。

对 OpenAI 兼容端点施加并发负载，采集：
  - TTFT (Time To First Token) — 流式首 token 延迟
  - 端到端延迟 (E2E)
  - 吞吐 (tokens/s, requests/s)
  - P50/P90/P99 分位数
  - SLO 达标率 (TTFT < threshold)

用法：
  python benchmark_vllm.py --url http://<NODE_IP>:11434 \
      --model qwen3-coder:30b \
      --concurrency 4 --duration 60 \
      --prompt-len 128 --max-tokens 256 \
      --slo-ttft 5000 \
      --output capacity_result.json

零第三方依赖（仅 stdlib + urllib）。
"""

import argparse
import json
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field


@dataclass
class RequestResult:
    success: bool
    ttft_ms: float = 0.0
    e2e_ms: float = 0.0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    error: str = ""


@dataclass
class BenchmarkReport:
    # 配置
    url: str
    model: str
    concurrency: int
    duration_s: int
    prompt_len: int
    max_tokens: int
    slo_ttft_ms: int

    # 结果
    total_requests: int = 0
    successful: int = 0
    failed: int = 0
    total_prompt_tokens: int = 0
    total_completion_tokens: int = 0
    wall_time_s: float = 0.0

    # 吞吐
    requests_per_second: float = 0.0
    tokens_per_second: float = 0.0  # 总 token 吞吐（prompt+completion）
    completion_tokens_per_second: float = 0.0

    # 延迟分位数
    ttft_p50_ms: float = 0.0
    ttft_p90_ms: float = 0.0
    ttft_p99_ms: float = 0.0
    e2e_p50_ms: float = 0.0
    e2e_p90_ms: float = 0.0
    e2e_p99_ms: float = 0.0

    # SLO
    slo_ttft_pass: int = 0
    slo_ttft_rate: float = 0.0

    # 容量记录
    qualified_rps: float = 0.0  # SLO 达标时的 RPS（用于潮汐决策）

    # 原始分布
    ttft_samples: list = field(default_factory=list, repr=False)
    e2e_samples: list = field(default_factory=list, repr=False)


def percentile(values, p):
    """计算分位数（线性插值）。"""
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * p / 100.0
    f = int(k)
    c = f + 1 if f + 1 < len(s) else f
    d = k - f
    return s[f] * (1 - d) + s[c] * d


def make_prompt(target_len):
    """构造约 target_len token 的 prompt（英文 ~4 chars/token）。"""
    base = "Tell me about distributed systems and GPU scheduling. "
    repeat = max(1, target_len * 4 // len(base))
    prompt = (base * repeat)[: target_len * 4]
    return prompt


def send_streaming_request(url, model, prompt, max_tokens, timeout=120):
    """发送流式 completion 请求，测量 TTFT 和 E2E。"""
    body = json.dumps(
        {
            "model": model,
            "prompt": prompt,
            "max_tokens": max_tokens,
            "temperature": 0,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
    ).encode()

    req = urllib.request.Request(
        f"{url}/v1/completions",
        data=body,
        headers={"Content-Type": "application/json"},
    )

    t_start = time.monotonic()
    ttft = None
    completion_tokens = 0
    prompt_tokens_real = 0

    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            for line in resp:
                line = line.strip()
                if not line or not line.startswith(b"data: "):
                    continue
                payload = line[6:]
                if payload == b"[DONE]":
                    break
                try:
                    chunk = json.loads(payload)
                except json.JSONDecodeError:
                    continue
                if ttft is None:
                    ttft = time.monotonic() - t_start
                choices = chunk.get("choices", [])
                if choices:
                    # completions streaming: choices[0].text
                    text = choices[0].get("text", "")
                    if text:
                        completion_tokens += 1
                usage = chunk.get("usage")
                if usage and usage.get("completion_tokens"):
                    completion_tokens = usage["completion_tokens"]
                    prompt_tokens_real = usage.get("prompt_tokens", 0)

        t_end = time.monotonic()
        return RequestResult(
            success=True,
            ttft_ms=ttft * 1000 if ttft else (t_end - t_start) * 1000,
            e2e_ms=(t_end - t_start) * 1000,
            prompt_tokens=prompt_tokens_real or len(prompt.split()),
            completion_tokens=completion_tokens,
        )
    except (urllib.error.URLError, urllib.error.HTTPError, OSError, Exception) as e:
        t_end = time.monotonic()
        return RequestResult(
            success=False, e2e_ms=(t_end - t_start) * 1000, error=str(e)
        )


def run_benchmark(args):
    url = args.url.rstrip("/")
    prompt = make_prompt(args.prompt_len)

    print(f"=== vLLM 容量压测 ===")
    print(f"端点: {url}")
    print(f"模型: {args.model}")
    print(f"并发: {args.concurrency}  |  时长: {args.duration}s")
    print(f"Prompt: ~{args.prompt_len} tokens  |  Max tokens: {args.max_tokens}")
    print(f"SLO: TTFT < {args.slo_ttft}ms")
    print(f"{'=' * 50}")

    results = []
    results_lock = threading.Lock()
    stop_event = threading.Event()
    t_begin = time.monotonic()

    def worker():
        """每个 worker 连续发请求直到 stop_event。"""
        while not stop_event.is_set():
            remaining = args.duration - (time.monotonic() - t_begin)
            if remaining <= 0:
                break
            r = send_streaming_request(
                url,
                args.model,
                prompt,
                args.max_tokens,
                timeout=min(120, max(10, remaining)),
            )
            with results_lock:
                results.append(r)

    # 启动并发 workers
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(worker) for _ in range(args.concurrency)]
        # 等待指定时长
        time.sleep(args.duration)
        stop_event.set()
        # 等待所有 worker 完成（有超时保护）
        for f in futures:
            f.result(timeout=130)

    wall_time = time.monotonic() - t_begin

    # 汇总
    ok = [r for r in results if r.success]
    fail = [r for r in results if not r.success]

    ttft_samples = [r.ttft_ms for r in ok]
    e2e_samples = [r.e2e_ms for r in ok]
    total_prompt = sum(r.prompt_tokens for r in ok)
    total_completion = sum(r.completion_tokens for r in ok)

    slo_pass = sum(1 for t in ttft_samples if t < args.slo_ttft)
    slo_rate = slo_pass / len(ttft_samples) if ttft_samples else 0.0

    rps = len(ok) / wall_time if wall_time > 0 else 0
    tps = (total_prompt + total_completion) / wall_time if wall_time > 0 else 0
    ctps = total_completion / wall_time if wall_time > 0 else 0

    # qualified_rps: SLO 达标时的 RPS（保守估计）
    qualified_rps = rps * slo_rate if slo_rate < 1.0 else rps

    report = BenchmarkReport(
        url=url,
        model=args.model,
        concurrency=args.concurrency,
        duration_s=args.duration,
        prompt_len=args.prompt_len,
        max_tokens=args.max_tokens,
        slo_ttft_ms=args.slo_ttft,
        total_requests=len(results),
        successful=len(ok),
        failed=len(fail),
        total_prompt_tokens=total_prompt,
        total_completion_tokens=total_completion,
        wall_time_s=round(wall_time, 2),
        requests_per_second=round(rps, 3),
        tokens_per_second=round(tps, 1),
        completion_tokens_per_second=round(ctps, 1),
        ttft_p50_ms=round(percentile(ttft_samples, 50), 1),
        ttft_p90_ms=round(percentile(ttft_samples, 90), 1),
        ttft_p99_ms=round(percentile(ttft_samples, 99), 1),
        e2e_p50_ms=round(percentile(e2e_samples, 50), 1),
        e2e_p90_ms=round(percentile(e2e_samples, 90), 1),
        e2e_p99_ms=round(percentile(e2e_samples, 99), 1),
        slo_ttft_pass=slo_pass,
        slo_ttft_rate=round(slo_rate, 4),
        qualified_rps=round(qualified_rps, 3),
        ttft_samples=ttft_samples,
        e2e_samples=e2e_samples,
    )

    # 打印
    print(f"\n--- 结果 ({wall_time:.1f}s) ---")
    print(f"请求总数: {len(results)}  成功: {len(ok)}  失败: {len(fail)}")
    print(f"吞吐: {rps:.2f} req/s  |  {tps:.0f} tok/s  |  {ctps:.0f} completion tok/s")
    print(
        f"TTFT:  P50={report.ttft_p50_ms:.0f}ms  P90={report.ttft_p90_ms:.0f}ms  P99={report.ttft_p99_ms:.0f}ms"
    )
    print(
        f"E2E:   P50={report.e2e_p50_ms:.0f}ms  P90={report.e2e_p90_ms:.0f}ms  P99={report.e2e_p99_ms:.0f}ms"
    )
    print(f"SLO (TTFT<{args.slo_ttft}ms): {slo_pass}/{len(ok)} = {slo_rate * 100:.1f}%")
    print(f"Qualified RPS (SLO-aware): {qualified_rps:.3f}")

    if fail:
        errs = {}
        for r in fail:
            key = r.error[:80]
            errs[key] = errs.get(key, 0) + 1
        print(f"\n失败原因 (top 3):")
        for e, c in sorted(errs.items(), key=lambda x: -x[1])[:3]:
            print(f"  {c}× {e}")

    # 输出 JSON
    output = asdict(report)
    # 不输出完整 sample 列表到文件（太大），只保留统计
    output.pop("ttft_samples", None)
    output.pop("e2e_samples", None)

    out_path = args.output
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)
    print(f"\n结果已写入: {out_path}")

    return report


def main():
    p = argparse.ArgumentParser(description="vLLM 推理容量压测")
    p.add_argument("--url", required=True, help="vLLM 端点 (如 http://host:11434)")
    p.add_argument("--model", required=True, help="模型 ID")
    p.add_argument("--concurrency", type=int, default=4, help="并发请求数")
    p.add_argument("--duration", type=int, default=60, help="压测时长 (秒)")
    p.add_argument("--prompt-len", type=int, default=128, help="prompt 目标 token 数")
    p.add_argument("--max-tokens", type=int, default=256, help="最大生成 token 数")
    p.add_argument("--slo-ttft", type=int, default=5000, help="SLO TTFT 阈值 (ms)")
    p.add_argument("--output", default="capacity_result.json", help="结果输出文件")
    args = p.parse_args()
    run_benchmark(args)


if __name__ == "__main__":
    main()
