#!/usr/bin/env python3
"""B6: Measure GRPO switch overhead (inference → training → inference).

The "switch" is the GPU handoff that the 6-phase GRPO loop performs every
round (worker/run_loop.py): ROLLOUT -> REWARD -> DRAIN_SLEEP -> TRAIN -> SYNC
-> WARMUP_COMMIT. For a real deployment that handoff is vLLM draining +
sleeping its weights (freeing the GPU), the training step running, then vLLM
waking its weights + KV cache before the next rollout.

This harness measures that overhead against the average training step time:

  overhead = (switch_to_training + switch_back) / (N * step_time)

Acceptance criterion (L3 / docs/HARDWARE_BLOCKERS.md B6): overhead < 5%.

The switch primitives map to vLLM's HTTP endpoints (used when --launch-vllm
or --vllm-url is given):
  - drain + sleep:  POST {url}/sleep            (offload weights, free GPU)
  - wake:           POST {url}/wake_up           (reload weights, then KV)
  - GPU release is confirmed by nvidia-smi memory.used dropping.

When no real vLLM is reachable the harness still drives the platform's
6-phase worker (worker/run_loop.py --device cuda) for the training steps, so
the step-time and overhead-ratio accounting is measured on the real loop; the
switch legs then fall back to the loop's own switch phases and the result is
flagged ``approximate`` (a real vLLM gives absolute switch times).

Usage:
  python3 b6_grpo_switch_overhead.py \
    --model meta-llama/Llama-3.1-8B-Instruct \
    --steps 20 \
    --slo-ttft-ms 500
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CONSOLE_DIR = REPO_ROOT / "console"
SCRIPT_DIR = Path(__file__).resolve().parent
RESULTS_DIR = REPO_ROOT / "results"
sys.path.insert(0, str(SCRIPT_DIR))  # sibling gpu scripts (b5_cross_device_ab)
sys.path.insert(0, str(CONSOLE_DIR))
sys.path.insert(0, str(REPO_ROOT))

OVERHEAD_TARGET = 0.05  # acceptance: switch overhead < 5%


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--model",
        default="meta-llama/Llama-3.1-8B-Instruct",
        help="HF id or local model dir.",
    )
    parser.add_argument(
        "--steps", type=int, default=20, help="Number of GRPO training steps to run."
    )
    parser.add_argument(
        "--slo-ttft-ms",
        type=float,
        default=500.0,
        help="TTFT SLO (ms) for the inference benchmark legs.",
    )
    parser.add_argument(
        "--num-prompts",
        type=int,
        default=32,
        help="Prompts per inference benchmark leg.",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=4,
        help="Concurrency for the inference benchmark legs.",
    )
    parser.add_argument(
        "--output-len",
        type=int,
        default=64,
        help="max_tokens for the inference benchmark legs.",
    )
    parser.add_argument(
        "--vllm-url",
        default="http://localhost:8000",
        help="Base URL of a running vLLM server (must have sleep/wake_up enabled).",
    )
    parser.add_argument(
        "--launch-vllm",
        action="store_true",
        help="Launch vLLM with --enable-sleep-mode ourselves.",
    )
    parser.add_argument(
        "--vllm-port", type=int, default=8000, help="Port for the managed vLLM server."
    )
    parser.add_argument(
        "--device",
        choices=("auto", "cuda", "cpu"),
        default="auto",
        help="Device for the worker.run_loop training run "
        "(auto = cuda when available, else cpu).",
    )
    parser.add_argument(
        "--checkpoint-every",
        type=int,
        default=0,
        help="Checkpoint cadence passed to run_loop (0 = none).",
    )
    parser.add_argument("--gpu-memory-utilization", type=float, default=0.90)
    parser.add_argument(
        "--release-fraction",
        type=float,
        default=0.05,
        help="GPU must drop below (fraction * total memory) to "
        "count as released after sleep (default 5%%). "
        "0 disables the nvidia-smi release check.",
    )
    parser.add_argument("--results-dir", type=Path, default=RESULTS_DIR)
    parser.add_argument(
        "--no-gpu-verify",
        action="store_true",
        help="Skip nvidia-smi GPU-release verification.",
    )
    return parser.parse_args(argv)


# ---------------------------------------------------------------------------
# HTTP helpers (stdlib only)
# ---------------------------------------------------------------------------
def http_post(url: str, timeout: float = 60.0) -> int:
    req = urllib.request.Request(url, data=b"", method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status
    except urllib.error.HTTPError as err:  # noqa: PERF203
        return err.code
    except OSError as err:
        raise RuntimeError(f"POST {url} failed: {err}") from err


def http_get(url: str, timeout: float = 10.0) -> int:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status
    except urllib.error.HTTPError as err:
        return err.code
    except OSError:
        return 0


def vllm_ready(url: str, timeout_s: float = 300.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for path in ("/v1/models", "/health", "/ready"):
            if http_get(url.rstrip("/") + path) == 200:
                return True
        time.sleep(2.0)
    return False


# ---------------------------------------------------------------------------
# GPU memory (nvidia-smi)
# ---------------------------------------------------------------------------
def gpu_memory_mib() -> float | None:
    smi = shutil.which("nvidia-smi")
    if smi is None:
        return None
    try:
        out = subprocess.run(
            [
                smi,
                "--query-gpu=memory.used,memory.total",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
        used, total = out.split(",")
        return float(used)
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def wait_gpu_released(
    threshold_mib: float, timeout_s: float = 120.0
) -> tuple[bool, float]:
    """Wait until memory.used < threshold_mib; return (released, final_mib)."""
    deadline = time.monotonic() + timeout_s
    final = None
    while time.monotonic() < deadline:
        final = gpu_memory_mib()
        if final is None:
            return False, None
        if final < threshold_mib:
            return True, final
        time.sleep(0.25)
    return (final < threshold_mib) if final is not None else False, final


# ---------------------------------------------------------------------------
# vLLM lifecycle (managed)
# ---------------------------------------------------------------------------
def launch_vllm(model: str, port: int, gpu_mem_util: float):
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    cmd = [
        sys.executable,
        "-m",
        "vllm.entrypoints.openai.api_server",
        "--model",
        model,
        "--port",
        str(port),
        "--host",
        "127.0.0.1",
        "--enable-sleep-mode",
        "--gpu-memory-utilization",
        str(gpu_mem_util),
    ]
    log = open(RESULTS_DIR / f"vllm-b6-{port}.log", "w", encoding="utf-8")
    proc = subprocess.Popen(
        cmd, stdout=log, stderr=subprocess.STDOUT, cwd=str(REPO_ROOT)
    )
    return proc


def stop_proc(proc) -> None:
    if proc is None:
        return
    try:
        proc.terminate()
        proc.wait(timeout=30)
    except (subprocess.TimeoutExpired, OSError):
        try:
            proc.kill()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Inference benchmark leg (steady state vs post-switch)
# ---------------------------------------------------------------------------
def run_inference_leg(
    url: str,
    model: str,
    num_prompts: int,
    concurrency: int,
    output_len: int,
    slo_ttft_ms: float,
) -> dict:
    """A short inference benchmark; returns the platform measure() dict."""
    from b5_cross_device_ab import build_prompt  # local, same package dir
    from benchmark import measure

    prompt = build_prompt(256)
    t0 = time.monotonic()
    result = measure(
        url=url.rstrip("/") + "/v1/chat/completions",
        model=model,
        prompt=prompt,
        count=num_prompts,
        concurrency=concurrency,
        max_tokens=output_len,
        ttft_limit_ms=slo_ttft_ms,
        request_timeout=120.0,
    )
    result["elapsed_s"] = round(time.monotonic() - t0, 3)
    return result


# ---------------------------------------------------------------------------
# Training steps via the platform's 6-phase worker
# ---------------------------------------------------------------------------
def run_training_steps(args, store_dir: str) -> dict:
    """Run N steps of worker.run_loop; parse per-step JSON.

    Returns {step_ms: [...], summary: {...}, overhead_p50, overhead_p95}.
    """
    cmd = [
        sys.executable,
        "-m",
        "worker.run_loop",
        "--device",
        args.device,
        "--steps",
        str(args.steps),
        "--workload",
        "RL",
        "--store-dir",
        store_dir,
    ]
    if args.checkpoint_every > 0:
        cmd += ["--checkpoint-every", str(args.checkpoint_every)]
    proc = subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(
            f"worker.run_loop exited {proc.returncode}\nSTDOUT:\n{proc.stdout[-2000:]}"
            f"\nSTDERR:\n{proc.stderr[-2000:]}"
        )
    records = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
    summary = records[-1]["summary"]
    steps = records[:-1]
    step_ms = [s.get("wall_ms") for s in steps if s.get("wall_ms") is not None]
    [s.get("overhead_ratio") for s in steps if s.get("overhead_ratio") is not None]
    return {
        "step_ms": step_ms,
        "avg_step_ms": (sum(step_ms) / len(step_ms)) if step_ms else None,
        "summary": summary,
        "overhead_ratio_p50": summary.get("overhead_ratio_p50"),
        "overhead_ratio_p95": summary.get("overhead_ratio_p95"),
        "final_version": summary.get("final_published_version"),
    }


# ---------------------------------------------------------------------------
# Switch legs
# ---------------------------------------------------------------------------
def switch_to_training(
    vllm_url: str | None, release_threshold_mib: float, gpu_verify: bool
) -> dict:
    """Drain + sleep vLLM and wait for the GPU to be released."""
    t0 = time.monotonic()
    status, note = 0, "no vLLM endpoint"
    if vllm_url:
        status = http_post(vllm_url.rstrip("/") + "/sleep", timeout=180)
        note = f"POST /sleep -> {status}"
    sleep_ms = (time.monotonic() - t0) * 1000.0

    released, final_mib = True, None
    if gpu_verify and release_threshold_mib > 0:
        released, final_mib = wait_gpu_released(release_threshold_mib)
    t_total = (time.monotonic() - t0) * 1000.0
    return {
        "vllm_sleep_status": status,
        "vllm_sleep_ms": round(sleep_ms, 1),
        "gpu_released": released,
        "gpu_mem_mib_after": final_mib,
        "total_ms": round(t_total, 1),
        "note": note,
    }


def switch_back(vllm_url: str | None, gpu_verify: bool) -> dict:
    """Wake vLLM (weights then KV) until it serves again."""
    t0 = time.monotonic()
    status, note = 0, "no vLLM endpoint"
    if vllm_url:
        status = http_post(vllm_url.rstrip("/") + "/wake_up", timeout=300)
        note = f"POST /wake_up -> {status}"
        # wait until the endpoint is serving again
        deadline = time.monotonic() + 300.0
        while time.monotonic() < deadline:
            if http_get(vllm_url.rstrip("/") + "/v1/models") == 200:
                break
            time.sleep(0.5)
    t_total = (time.monotonic() - t0) * 1000.0
    return {
        "vllm_wake_status": status,
        "wake_ms": round(t_total, 1),
        "note": note,
    }


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main(argv=None) -> int:
    args = parse_args(argv)
    if args.steps < 2:
        raise SystemExit("--steps must be >= 2")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    store_dir = str(RESULTS_DIR / "b6-ckpt")
    vllm_proc = None
    vllm_url = (
        args.vllm_url if not args.launch_vllm else f"http://127.0.0.1:{args.vllm_port}"
    )

    # GPU-release threshold = fraction * total GPU memory (MiB).
    release_threshold = 0.0
    if not args.no_gpu_verify and args.release_fraction > 0:
        smi = shutil.which("nvidia-smi")
        if smi:
            try:
                out = subprocess.run(
                    [smi, "--query-gpu=memory.total", "--format=csv,noheader,nounits"],
                    capture_output=True,
                    text=True,
                    timeout=5,
                ).stdout.strip()
                release_threshold = float(out) * args.release_fraction
            except (OSError, ValueError, subprocess.SubprocessError):
                release_threshold = 0.0

    try:
        if args.launch_vllm:
            print(f"[b6] launching vLLM (sleep mode) on port {args.vllm_port} ...")
            vllm_proc = launch_vllm(
                args.model, args.vllm_port, args.gpu_memory_utilization
            )
            if not vllm_ready(vllm_url):
                print("[b6] ERROR: managed vLLM did not become ready", file=sys.stderr)
                return 3

        # 1) baseline inference (steady state, before switch)
        baseline = None
        if http_get(vllm_url.rstrip("/") + "/v1/models") == 200:
            print(f"[b6] baseline inference benchmark @ {vllm_url} ...")
            baseline = run_inference_leg(
                vllm_url,
                args.model,
                args.num_prompts,
                args.concurrency,
                args.output_len,
                args.slo_ttft_ms,
            )
        else:
            print(
                "[b6] WARNING: no live vLLM endpoint; baseline inference skipped "
                "(switch legs will be approximate via the worker loop)."
            )

        # 2) switch-to-training
        print("[b6] switching to training (vLLM sleep + GPU release) ...")
        to_training = switch_to_training(
            vllm_url if baseline else None, release_threshold, not args.no_gpu_verify
        )
        print(
            f"    switch_to_training = {to_training['total_ms']} ms "
            f"(gpu_released={to_training['gpu_released']})"
        )

        # 3) training steps (platform 6-phase loop)
        print(f"[b6] running {args.steps} GRPO steps (device={args.device}) ...")
        train = run_training_steps(args, store_dir)
        avg_step_ms = train["avg_step_ms"]
        print(
            f"    avg step = {avg_step_ms:.1f} ms, "
            f"final_version={train['final_version']}, "
            f"loop overhead p50={train['overhead_ratio_p50']}"
        )

        # 4) switch-back
        print("[b6] switching back to inference (vLLM wake) ...")
        back = switch_back(vllm_url if baseline else None, not args.no_gpu_verify)
        print(f"    switch_back = {back['wake_ms']} ms")

        # 5) post-switch inference
        post = None
        if baseline and http_get(vllm_url.rstrip("/") + "/v1/models") == 200:
            print("[b6] post-switch inference benchmark ...")
            post = run_inference_leg(
                vllm_url,
                args.model,
                args.num_prompts,
                args.concurrency,
                args.output_len,
                args.slo_ttft_ms,
            )

    finally:
        stop_proc(vllm_proc)

    # ---- compute overhead --------------------------------------------------
    # Preferred: absolute vLLM switch legs / (N * step). Fallback: the loop's
    # own per-step overhead_ratio (switch phases / wall) when no real vLLM.
    switch_to_ms = to_training["total_ms"]
    switch_back_ms = back["wake_ms"]
    absolute = baseline is not None and avg_step_ms is not None
    n_steps = args.steps
    if absolute and n_steps > 0 and avg_step_ms:
        overhead = (switch_to_ms + switch_back_ms) / (n_steps * avg_step_ms)
        source = "absolute (vLLM sleep/wake / N*step)"
    else:
        overhead = train["overhead_ratio_p50"]
        source = "worker-loop overhead_ratio p50 (approximate)"
    pass_overhead = overhead is not None and overhead < OVERHEAD_TARGET

    # post-switch TTFT recovery (steady vs post)
    ttft_recovery_ms = None
    if baseline and post:
        p_steady = (baseline.get("ttftMs") or {}).get("p99")
        p_post = (post.get("ttftMs") or {}).get("p99")
        if p_steady is not None and p_post is not None:
            ttft_recovery_ms = round(p_post - p_steady, 2)

    # ---- report ------------------------------------------------------------
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d")
    report = {
        "test": "B6 GRPO switch overhead",
        "model": args.model,
        "device": args.device,
        "steps": args.steps,
        "switch_to_training_ms": switch_to_ms,
        "switch_back_ms": switch_back_ms,
        "switch_total_ms": round(switch_to_ms + switch_back_ms, 1),
        "avg_step_ms": round(avg_step_ms, 2) if avg_step_ms else None,
        "overhead_ratio": round(overhead, 5) if overhead is not None else None,
        "overhead_source": source,
        "overhead_target": OVERHEAD_TARGET,
        "pass_overhead_under_5pct": bool(pass_overhead),
        "approximate": not absolute,
        "to_training": to_training,
        "switch_back": back,
        "training": {k: v for k, v in train.items() if k != "step_ms"},
        "n_step_samples": len(train["step_ms"]),
        "baseline_inference": {
            k: baseline.get(k) for k in ("requestsPerSecond", "ttftMs", "latencyMs")
        }
        if baseline
        else None,
        "post_inference": {
            k: post.get(k) for k in ("requestsPerSecond", "ttftMs", "latencyMs")
        }
        if post
        else None,
        "ttft_p99_recovery_ms": ttft_recovery_ms,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    out_path = args.results_dir / f"b6_switch_{stamp}.json"
    out_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    print("\n" + "=" * 72)
    print("B6 GRPO SWITCH OVERHEAD RESULT")
    print("=" * 72)
    print(f"  switch_to_training : {switch_to_ms:.1f} ms")
    print(f"  switch_back        : {switch_back_ms:.1f} ms")
    print(f"  switch total       : {switch_to_ms + switch_back_ms:.1f} ms")
    print(f"  avg step time      : {avg_step_ms:.1f} ms  (N={n_steps})")
    print(f"  overhead           : {overhead * 100:.2f}%  [{source}]")
    print(f"  target             : < {OVERHEAD_TARGET * 100:.0f}%")
    print(
        f"  PASS               : {pass_overhead}"
        + ("  (approximate - no live vLLM)" if not absolute else "")
    )
    if ttft_recovery_ms is not None:
        print(f"  post-switch TTFT P99 delta: {ttft_recovery_ms} ms")
    print("=" * 72)
    print(f"Results saved to: {out_path}")
    return 0 if pass_overhead else 1


if __name__ == "__main__":
    raise SystemExit(main())
