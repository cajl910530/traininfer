#!/usr/bin/env python3
"""B7: Tidal e2e recovery test.

Tests the full tidal scale-down / scale-up cycle on a real inference
Deployment and measures two L3 acceptance numbers
(docs/HARDWARE_BLOCKERS.md B7 / docs/TEST-ARCHITECTURE.md L3):

  1. e2e recovery  < 15s   (scale-up start -> first successful 200)
  2. TTFT P99 jitter < 5%  (|post_P99 - steady_P99| / steady_P99)

Cycle:
  1. Inference at N replicas (steady state).
  2. Tidal scale-down: N replicas -> 1 (training peak frees the GPU).
  3. (Training would run here; the harness holds briefly.)
  4. Tidal scale-up: 1 replica -> N replicas (training trough).
  5. Measure recovery time + post-recovery TTFT P99 vs steady-state.

The scale actions are issued with ``kubectl scale`` against the inference
Deployment (the same object the tidal executor patches; see
deploy/inference-gateway/gateway.example.yaml). The harness polls the
gateway Service /v1/chat/completions for the first 200 and then runs the
post-recovery benchmark.

Usage:
  python3 b7_tidal_e2e_recovery.py \
    --model meta-llama/Llama-3.1-8B-Instruct \
    --replicas 2 \
    --slo-ttft-ms 500

  # against a specific Deployment / gateway:
  python3 b7_tidal_e2e_recovery.py \
    --namespace traininfer-inference \
    --deployment model-service \
    --gateway-url http://localhost:8090
"""

from __future__ import annotations

import argparse
import json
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
sys.path.insert(0, str(SCRIPT_DIR))
sys.path.insert(0, str(CONSOLE_DIR))
sys.path.insert(0, str(REPO_ROOT))

RECOVERY_TARGET_S = 15.0  # e2e recovery < 15s
JITTER_TARGET = 0.05  # TTFT P99 jitter < 5% of steady-state P99
MIN_READY = 1  # scale-down floor (tidal keeps minReadyReplicas)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--model", default="meta-llama/Llama-3.1-8B-Instruct")
    p.add_argument(
        "--replicas",
        type=int,
        default=2,
        help="Steady-state replica count N (scaled down to 1 and back up to N).",
    )
    p.add_argument("--slo-ttft-ms", type=float, default=500.0)
    p.add_argument("--namespace", default="traininfer-inference")
    p.add_argument(
        "--deployment",
        default="model-service",
        help="Inference Deployment name to scale.",
    )
    p.add_argument(
        "--gateway-url",
        default="http://localhost:8090",
        help="Gateway base URL (proxies /v1/chat/completions).",
    )
    p.add_argument(
        "--num-prompts",
        type=int,
        default=64,
        help="Prompts per benchmark leg (steady + post).",
    )
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--output-len", type=int, default=64)
    p.add_argument(
        "--ready-timeout-s",
        type=float,
        default=60.0,
        help="Max wait for a replica to become ready after scale-up.",
    )
    p.add_argument(
        "--recovery-timeout-s",
        type=float,
        default=30.0,
        help="Max wait for the first successful 200 after scale-up.",
    )
    p.add_argument(
        "--hold-s",
        type=float,
        default=5.0,
        help="Seconds to hold at the scaled-down count (simulate the training peak).",
    )
    p.add_argument("--results-dir", type=Path, default=RESULTS_DIR)
    return p.parse_args(argv)


# ---------------------------------------------------------------------------
# kubectl helpers
# ---------------------------------------------------------------------------
def kubectl(*args: str, timeout: float = 30.0) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["kubectl", *args], capture_output=True, text=True, timeout=timeout
    )


def kubectl_ok(*args: str, timeout: float = 30.0) -> bool:
    try:
        return kubectl(*args, timeout=timeout).returncode == 0
    except (subprocess.SubprocessError, OSError):
        return False


def scale_deployment(namespace: str, deployment: str, replicas: int) -> int:
    """Issue kubectl scale; returns the command return code."""
    proc = kubectl(
        "scale",
        "deployment",
        deployment,
        "-n",
        namespace,
        "--replicas",
        str(replicas),
        timeout=60,
    )
    if proc.returncode != 0:
        print(
            f"    kubectl scale -> {replicas}: {proc.stderr.strip()}", file=sys.stderr
        )
    return proc.returncode


def deployment_ready(
    namespace: str, deployment: str, want: int, timeout_s: float
) -> tuple[bool, int]:
    """Wait until the Deployment reports `want` ready replicas."""
    deadline = time.monotonic() + timeout_s
    ready = 0
    while time.monotonic() < deadline:
        try:
            out = kubectl(
                "get",
                "deployment",
                deployment,
                "-n",
                namespace,
                "-o",
                "jsonpath={.status.readyReplicas}",
                timeout=10,
            ).stdout.strip()
            ready = int(out) if out else 0
        except (subprocess.SubprocessError, OSError, ValueError):
            ready = 0
        if ready >= want:
            return True, ready
        time.sleep(0.5)
    return ready >= want, ready


# ---------------------------------------------------------------------------
# Gateway readiness / first-200 probe
# ---------------------------------------------------------------------------
def first_ok_time(url: str, model: str, timeout_s: float) -> float | None:
    """Return seconds from the start of probing until the first 200, or None.

    Sends small non-streaming chat requests; the first HTTP 200 is the
    "first successful inference" that defines e2e recovery.
    """
    body = json.dumps(
        {
            "model": model,
            "messages": [{"role": "user", "content": "ping"}],
            "stream": False,
            "max_tokens": 4,
        }
    ).encode()
    start = time.monotonic()
    deadline = start + timeout_s
    while time.monotonic() < deadline:
        try:
            req = urllib.request.Request(
                url.rstrip("/") + "/v1/chat/completions",
                data=body,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=5) as resp:
                if resp.status == 200:
                    return time.monotonic() - start
        except (urllib.error.HTTPError, OSError, ValueError):
            pass
        time.sleep(0.25)
    return None


def gateway_up(url: str) -> bool:
    try:
        with urllib.request.urlopen(url.rstrip("/") + "/healthz", timeout=5) as r:
            return r.status == 200
    except (OSError, ValueError):
        return False


# ---------------------------------------------------------------------------
# Benchmark leg (steady vs post-recovery) -> TTFT P99
# ---------------------------------------------------------------------------
def benchmark_ttft_p99(
    gateway_url: str,
    model: str,
    num_prompts: int,
    concurrency: int,
    output_len: int,
    slo_ttft_ms: float,
) -> dict:
    from b5_cross_device_ab import build_prompt
    from benchmark import measure

    prompt = build_prompt(256)
    t0 = time.monotonic()
    result = measure(
        url=gateway_url.rstrip("/") + "/v1/chat/completions",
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
# Main
# ---------------------------------------------------------------------------
def main(argv=None) -> int:
    args = parse_args(argv)
    if args.replicas < 2:
        raise SystemExit("--replicas must be >= 2 (scale down to 1 and back)")
    if not kubectl_ok("version", "--client"):
        print("B7 SKIP: kubectl not available (hardware blocker B2)", file=sys.stderr)
        return 0
    if not gateway_up(args.gateway_url):
        print(
            f"B7 SKIP: gateway {args.gateway_url} not reachable; "
            f"deploy the inference stack first",
            file=sys.stderr,
        )
        return 0
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    ns, dep = args.namespace, args.deployment
    n = args.replicas

    print(f"[b7] steady state: scaling {dep} (-n {ns}) to {n} replicas ...")
    if scale_deployment(ns, dep, n) != 0:
        print("[b7] ERROR: initial scale-up failed", file=sys.stderr)
        return 2
    ok, ready = deployment_ready(ns, dep, n, args.ready_timeout_s)
    if not ok:
        print(
            f"[b7] ERROR: only {ready}/{n} replicas ready at steady state",
            file=sys.stderr,
        )
        return 2
    print(f"    {ready} replicas ready; running steady-state benchmark ...")
    steady = benchmark_ttft_p99(
        args.gateway_url,
        args.model,
        args.num_prompts,
        args.concurrency,
        args.output_len,
        args.slo_ttft_ms,
    )

    # ---- tidal scale-down (training peak) ---------------------------------
    print(f"[b7] tidal scale-down: {n} -> {MIN_READY} replicas ...")
    t_down0 = time.monotonic()
    scale_deployment(ns, dep, MIN_READY)
    down_ok, down_ready = deployment_ready(ns, dep, MIN_READY, args.ready_timeout_s)
    t_down = time.monotonic() - t_down0
    print(f"    scale-down complete in {t_down:.1f}s (ready={down_ready})")

    # ---- (training peak) ---------------------------------------------------
    print(
        f"[b7] holding {args.hold_s:.0f}s at {MIN_READY} replicas (training peak) ..."
    )
    time.sleep(args.hold_s)

    # ---- tidal scale-up (training trough) ---------------------------------
    print(f"[b7] tidal scale-up: {MIN_READY} -> {n} replicas ...")
    scale_up_start = time.monotonic()
    scale_deployment(ns, dep, n)
    # e2e recovery = scale-up start -> first successful 200
    recovery_s = first_ok_time(args.gateway_url, args.model, args.recovery_timeout_s)
    scale_up_end = time.monotonic()
    # also wait for full readiness to confirm all replicas are back
    up_ok, up_ready = deployment_ready(ns, dep, n, args.ready_timeout_s)
    t_up_full = time.monotonic() - scale_up_start

    if recovery_s is None:
        print(
            "[b7] ERROR: no successful inference within recovery timeout",
            file=sys.stderr,
        )
        recovery_s = args.recovery_timeout_s
    recovery_s = min(recovery_s, scale_up_end - scale_up_start)

    print(f"[b7] e2e recovery = {recovery_s:.2f}s (full ready in {t_up_full:.1f}s)")
    print("[b7] post-recovery benchmark ...")
    post = benchmark_ttft_p99(
        args.gateway_url,
        args.model,
        args.num_prompts,
        args.concurrency,
        args.output_len,
        args.slo_ttft_ms,
    )

    # ---- compute jitter + steady-state throughput recovery ----------------
    steady_p99 = (steady.get("ttftMs") or {}).get("p99")
    post_p99 = (post.get("ttftMs") or {}).get("p99")
    jitter = None
    if steady_p99 and post_p99 is not None:
        jitter = abs(post_p99 - steady_p99) / steady_p99
    steady_rps = steady.get("requestsPerSecond") or 0.0
    post_rps = post.get("requestsPerSecond") or 0.0
    throughput_recovery = (post_rps / steady_rps) if steady_rps > 0 else None

    pass_recovery = recovery_s is not None and recovery_s < RECOVERY_TARGET_S
    pass_jitter = jitter is not None and jitter < JITTER_TARGET
    overall = pass_recovery and pass_jitter and up_ok

    # ---- report ------------------------------------------------------------
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d")
    report = {
        "test": "B7 tidal e2e recovery",
        "model": args.model,
        "namespace": ns,
        "deployment": dep,
        "replicas": n,
        "steady_state": {
            "ready_replicas": ready,
            "ttft_p99_ms": steady_p99,
            "rps": steady_rps,
        },
        "scale_down_ms": round(t_down * 1000, 1),
        "scale_down_ready": down_ready,
        "hold_s": args.hold_s,
        "scale_up_full_ms": round(t_up_full * 1000, 1),
        "scale_up_ready": up_ready,
        "scale_up_ready_ok": up_ok,
        "recovery_s": round(recovery_s, 3),
        "recovery_target_s": RECOVERY_TARGET_S,
        "pass_recovery_under_15s": bool(pass_recovery),
        "post_recovery": {
            "ttft_p99_ms": post_p99,
            "rps": post_rps,
        },
        "ttft_p99_steady_ms": steady_p99,
        "ttft_p99_post_ms": post_p99,
        "ttft_p99_jitter": round(jitter, 5) if jitter is not None else None,
        "jitter_target": JITTER_TARGET,
        "pass_jitter_under_5pct": bool(pass_jitter),
        "throughput_recovery": round(throughput_recovery, 4)
        if throughput_recovery is not None
        else None,
        "overall_pass": bool(overall),
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    out_path = args.results_dir / f"b7_tidal_{stamp}.json"
    out_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    print("\n" + "=" * 72)
    print("B7 TIDAL E2E RECOVERY RESULT")
    print("=" * 72)
    print(f"  steady-state TTFT P99 : {steady_p99} ms  @ {steady_rps} RPS")
    print(
        f"  e2e recovery          : {recovery_s:.2f}s   (target < {RECOVERY_TARGET_S:.0f}s)"
    )
    print(f"  post-recovery TTFT P99: {post_p99} ms")
    print(
        f"  TTFT P99 jitter       : {jitter * 100:.2f}%   (target < {JITTER_TARGET * 100:.0f}%)"
        if jitter is not None
        else "  TTFT P99 jitter       : n/a"
    )
    if throughput_recovery is not None:
        print(
            f"  throughput recovery   : {throughput_recovery * 100:.1f}%  (target 100%)"
        )
    print(f"  PASS                  : {overall}")
    print("=" * 72)
    print(f"Results saved to: {out_path}")
    return 0 if overall else 1


if __name__ == "__main__":
    raise SystemExit(main())
