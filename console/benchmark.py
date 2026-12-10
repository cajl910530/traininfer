"""Measure streaming chat completions from an operator-configured endpoint."""

import json
import math
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from threading import BoundedSemaphore
from time import perf_counter, sleep
from urllib.request import Request, urlopen


class BenchmarkCancelled(Exception):
    pass


def stream_lines(response, deadline, cancel_event):
    pending = bytearray()
    limit = 256 * 1024
    while True:
        if cancel_event and cancel_event.is_set():
            raise BenchmarkCancelled
        if perf_counter() >= deadline:
            raise ValueError("推理流超过单请求时间预算")
        chunk = response.read1(8192)
        if cancel_event and cancel_event.is_set():
            raise BenchmarkCancelled
        if perf_counter() >= deadline:
            raise ValueError("推理流超过单请求时间预算")
        if not chunk:
            if pending:
                yield bytes(pending)
            return
        *lines, tail = chunk.split(b"\n")
        for line in lines:
            if len(pending) + len(line) > limit:
                raise ValueError("流式响应事件超过大小限制")
            pending.extend(line)
            yield bytes(pending)
            pending.clear()
        pending.extend(tail)
        if len(pending) > limit:
            raise ValueError("流式响应事件超过大小限制")


def measure(
    url,
    model,
    prompt,
    count,
    concurrency,
    max_tokens,
    *,
    target_rps=None,
    ttft_limit_ms=None,
    request_timeout=30,
    on_progress=None,
    cancel_event=None,
):
    prompts = [prompt] if isinstance(prompt, str) else prompt

    def sample(index):
        body = json.dumps(
            {
                "model": model,
                "messages": [
                    {"role": "user", "content": prompts[index % len(prompts)]}
                ],
                "stream": True,
                "stream_options": {"include_usage": True},
                "max_tokens": max_tokens,
            }
        ).encode()
        start = perf_counter()
        first = last = None
        tokens = None
        finished = False
        try:
            request = Request(
                url, data=body, headers={"Content-Type": "application/json"}
            )
            with urlopen(request, timeout=request_timeout) as response:
                for line in stream_lines(
                    response, start + request_timeout, cancel_event
                ):
                    if not line.startswith(b"data:"):
                        continue
                    payload = line[5:].strip()
                    if payload == b"[DONE]":
                        finished = True
                        break
                    event = json.loads(payload)
                    if not isinstance(event, dict):
                        raise ValueError("无效的流式响应事件")
                    if event.get("error") is not None:
                        error = event["error"]
                        message = (
                            error.get("message") if isinstance(error, dict) else error
                        )
                        raise ValueError(f"推理端返回错误：{message or '未知错误'}")
                    choices = event.get("choices", [])
                    if not isinstance(choices, list):
                        raise ValueError("流式响应的 choices 不是数组")
                    for choice in choices:
                        delta = (
                            choice.get("delta") if isinstance(choice, dict) else None
                        )
                        if not isinstance(delta, dict):
                            raise ValueError("流式响应缺少有效的 delta")
                        content = delta.get("content")
                        if content is not None and not isinstance(content, str):
                            raise ValueError("流式响应的正文不是字符串")
                        if content:
                            last = perf_counter()
                            if first is None:
                                first = last
                    usage = event.get("usage")
                    if usage is not None:
                        if not isinstance(usage, dict):
                            raise ValueError("流式响应的 usage 不是对象")
                        tokens = usage.get("completion_tokens")
            if not finished or first is None:
                raise ValueError("流式响应缺少正文或结束标记")
            if type(tokens) is not int or tokens < 1:
                tokens = None
            tpot = (
                (last - first) / (tokens - 1)
                if tokens and tokens > 1 and last > first
                else None
            )
            return (first - start, perf_counter() - start, tokens, tpot), None
        except (OSError, HTTPException, ValueError) as error:
            if cancel_event and cancel_event.is_set():
                raise BenchmarkCancelled from error
            return None, str(error)

    def tracked_sample(index):
        try:
            if cancel_event and cancel_event.is_set():
                raise BenchmarkCancelled
            result, error = sample(index)
        except BenchmarkCancelled:
            if on_progress:
                on_progress("cancelled")
            return None, None
        if on_progress:
            on_progress("failed" if error is not None else "succeeded")
        return result, error

    slots = BoundedSemaphore(concurrency)

    def admitted_sample(index):
        try:
            return tracked_sample(index)
        finally:
            slots.release()

    dropped = 0
    start = perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        if target_rps is None:
            results = list(executor.map(tracked_sample, range(count)))
        else:
            futures = []
            for index in range(count):
                delay = max(0, start + index / target_rps - perf_counter())
                if cancel_event:
                    if cancel_event.wait(delay):
                        if on_progress:
                            for _ in range(index, count):
                                on_progress("cancelled")
                        break
                else:
                    sleep(delay)
                if slots.acquire(blocking=False):
                    futures.append(executor.submit(admitted_sample, index))
                else:
                    dropped += 1
                    if on_progress:
                        on_progress("dropped")
            results = [future.result() for future in futures]
    elapsed = perf_counter() - start
    samples = [sample for sample, _ in results if sample is not None]
    errors = [error for _, error in results if error is not None]

    def quantiles(index):
        values = sorted(
            sample[index] * 1000 for sample in samples if sample[index] is not None
        )
        return (
            {
                f"p{p}": round(values[math.ceil(len(values) * p / 100) - 1], 2)
                for p in (50, 95, 99)
            }
            if values
            else None
        )

    tokens = [sample[2] for sample in samples]
    within_slo = (
        None
        if ttft_limit_ms is None
        else sum(sample[0] * 1000 <= ttft_limit_ms for sample in samples)
    )
    return {
        "ttftLimitMs": ttft_limit_ms,
        "withinSlo": within_slo,
        "sloPassRate": within_slo / count if within_slo is not None else None,
        "sloGoodputRps": round(within_slo / elapsed, 3)
        if within_slo is not None
        else None,
        "requests": count,
        "succeeded": len(samples),
        "errors": len(errors) + dropped,
        "failed": len(errors),
        "cancelled": count - len(samples) - len(errors) - dropped,
        "dropped": dropped,
        "targetRps": target_rps,
        "firstError": errors[0] if errors else None,
        "requestsPerSecond": round(len(samples) / elapsed, 3),
        "outputTokensPerSecond": round(sum(tokens) / elapsed, 3)
        if tokens and None not in tokens
        else None,
        "ttftMs": quantiles(0),
        "latencyMs": quantiles(1),
        "tpotMs": quantiles(3),
        "tpotSamples": sum(sample[3] is not None for sample in samples),
    }
