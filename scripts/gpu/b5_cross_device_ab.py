#!/usr/bin/env python3
"""B5: Cross-device A/B benchmark.

Runs the same model + workload on two different GPU types and compares:
  - Goodput (SLO-qualified RPS)
  - TTFT P50/P99
  - TPL P50/P99
  - GPU utilization

Uses the platform's ``compare_device_benchmarks()`` from
``console/capacity.py`` to determine the winner (same model digest +
same request set, different device pool -> higher SLO goodput wins).

Usage:
  python3 b5_cross_device_ab.py \
    --model meta-llama/Llama-3.1-8B-Instruct \
    --num-prompts 100 \
    --input-len 512 \
    --output-len 256

  # A/B on two devices of the SAME machine (GPU 0 vs GPU 1):
  python3 b5_cross_device_ab.py --model ... --gpu-device 0,1

  # Cross-machine (local gateway vs remote gateway):
  python3 b5_cross_device_ab.py --model ... --gpu-device local,remote \
    --local-url http://localhost:8000 \
    --remote-url http://remote-host:8000

Results are saved to ``<repo>/results/b5_ab_YYYYMMDD.json`` and a
human-readable summary (winner, reason, full metrics table) is printed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Repo root: make the platform's console/ modules importable.
# This file lives at <repo>/scripts/gpu/b5_cross_device_ab.py, so the repo
# root is two levels up. capacity.py / benchmark.py live in <repo>/console/.
# ---------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[2]
CONSOLE_DIR = REPO_ROOT / "console"
RESULTS_DIR = REPO_ROOT / "results"

# The console modules (capacity, benchmark) are a flat dir with no package
# __init__; make them importable as top-level modules.
sys.path.insert(0, str(CONSOLE_DIR))
sys.path.insert(0, str(REPO_ROOT))  # allow `from worker.run_loop import ...` etc.


# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------
def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--model",
        default="meta-llama/Llama-3.1-8B-Instruct",
        help="HuggingFace model id or a local path to a model directory.",
    )
    parser.add_argument(
        "--num-prompts",
        type=int,
        default=100,
        help="Number of prompts to send per device (total, not per concurrency).",
    )
    parser.add_argument(
        "--input-len",
        type=int,
        default=512,
        help="Target input length in tokens for the synthetic prompt.",
    )
    parser.add_argument(
        "--output-len",
        type=int,
        default=256,
        help="max_tokens for each request.",
    )
    parser.add_argument(
        "--gpu-device",
        default="0,1",
        help="Two comma-separated device identifiers. Use GPU indices "
        "(e.g. '0,1') for a same-machine A/B, or 'local,remote' for a "
        "cross-machine A/B (paired with --local-url/--remote-url).",
    )
    parser.add_argument(
        "--local-url",
        default="http://localhost:8000",
        help="Base URL of device A's vLLM endpoint (/v1/chat/completions).",
    )
    parser.add_argument(
        "--remote-url",
        default="",
        help="Base URL of device B's vLLM endpoint (cross-machine mode).",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=8,
        help="Max in-flight requests per benchmark run.",
    )
    parser.add_argument(
        "--target-rps",
        type=float,
        default=0.0,
        help="Optional target RPS for open-loop load (0 = closed-loop, all "
        "requests admitted at once up to concurrency).",
    )
    parser.add_argument(
        "--slo-ttft-ms",
        type=float,
        default=500.0,
        help="TTFT SLO (ms). Goodput = RPS over requests whose TTFT is below "
        "this value.",
    )
    parser.add_argument(
        "--request-timeout",
        type=float,
        default=120.0,
        help="Per-request wall-clock budget in seconds.",
    )
    parser.add_argument(
        "--vllm-port-a",
        type=int,
        default=8000,
        help="Port for a freshly launched device-A vLLM server (managed mode).",
    )
    parser.add_argument(
        "--vllm-port-b",
        type=int,
        default=8001,
        help="Port for a freshly launched device-B vLLM server (managed mode).",
    )
    parser.add_argument(
        "--launch-vllm",
        action="store_true",
        help="Launch vLLM servers ourselves (one per GPU device). Without this "
        "flag the script assumes servers are already running at "
        "--local-url / --remote-url.",
    )
    parser.add_argument(
        "--max-model-len",
        type=int,
        default=0,
        help="Override vLLM --max-model-len (0 = leave to vLLM default).",
    )
    parser.add_argument(
        "--gpu-memory-utilization",
        type=float,
        default=0.90,
        help="vLLM --gpu-memory-utilization for managed servers.",
    )
    parser.add_argument(
        "--results-dir",
        type=Path,
        default=RESULTS_DIR,
        help="Directory for the JSON report (default <repo>/results).",
    )
    return parser.parse_args(argv)


# ---------------------------------------------------------------------------
# Prompt generation (deterministic so the request set is identical per side)
# ---------------------------------------------------------------------------
def build_prompt(target_len: int) -> str:
    """Build a synthetic prompt of roughly ``target_len`` tokens.

    Token count is not exact (depends on the model tokenizer) but a long
    repeating body is stable enough that the *same* string is sent to both
    devices, which is what the A/B gate requires (identical request set).
    """
    # ~1.3 words per token is a coarse heuristic for English; pad generously.
    words_per_line = 12
    " ".join(f"token{i % 97}" for i in range(words_per_line))
    body = []
    est_tokens = 0
    target_words = int(target_len * 1.3)
    i = 0
    while est_tokens < target_words:
        line_i = " ".join(
            f"word{i}" for i in range(i * words_per_line, (i + 1) * words_per_line)
        )
        body.append(line_i)
        est_tokens += words_per_line
        i += 1
    return "Please summarize the following. " + "\n".join(body)


def request_set_sha256(prompt: str, output_len: int, num_prompts: int) -> str:
    """Content hash of the request set, used as the A/B gate's identity."""
    payload = json.dumps(
        {"prompt": prompt, "output_len": output_len, "num_prompts": num_prompts},
        sort_keys=True,
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def model_version_sha256(model: str) -> str:
    """Stable model-version identity.

    For a local model directory we hash the manifest (if present); otherwise we
    hash the model id. The two sides MUST agree, so the same value is computed
    on both A and B (B5 contract: same model artifact, same request set).
    """
    path = Path(model)
    if path.is_dir():
        manifest = path / "model-manifest.json"
        if manifest.is_file():
            return hashlib.sha256(manifest.read_bytes()).hexdigest()
        # Fallback: hash the sorted file names + sizes (content-independent).
        entries = []
        for p in sorted(path.rglob("*")):
            if p.is_file():
                entries.append(f"{p.relative_to(path).as_posix()}:{p.stat().st_size}")
        return hashlib.sha256("\n".join(entries).encode("utf-8")).hexdigest()
    return hashlib.sha256(model.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# GPU utilization sampling (nvidia-smi)
# ---------------------------------------------------------------------------
def sample_gpu_utilization(
    gpu_device: str, duration_s: float, interval_s: float = 0.5
) -> dict:
    """Poll ``nvidia-smi`` for utilization + memory over a window.

    Used to record the device's GPU utilization alongside the A/B numbers.
    ``gpu_device`` is a CUDA index for a same-machine device, or "local";
    cross-machine "remote" cannot be sampled from this host and returns nulls.
    """
    smi = shutil.which("nvidia-smi")
    if smi is None:
        return {
            "available": False,
            "avg_util_pct": None,
            "max_util_pct": None,
            "max_mem_mib": None,
        }
    if gpu_device == "remote":
        return {
            "available": True,
            "sampled": False,
            "avg_util_pct": None,
            "max_util_pct": None,
            "max_mem_mib": None,
        }
    idx = str(gpu_device) if str(gpu_device).isdigit() else "0"
    utils, mems = [], []
    end = time.monotonic() + duration_s
    while time.monotonic() < end:
        try:
            out = subprocess.run(
                [
                    smi,
                    f"--id={idx}",
                    "--query-gpu=utilization.gpu,memory.used",
                    "--format=csv,noheader,nounits",
                ],
                capture_output=True,
                text=True,
                timeout=5,
            ).stdout.strip()
            util, mem = out.split(",")
            utils.append(float(util))
            mems.append(float(mem))
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
        time.sleep(interval_s)
    if not utils:
        return {
            "available": True,
            "sampled": False,
            "avg_util_pct": None,
            "max_util_pct": None,
            "max_mem_mib": None,
        }
    return {
        "available": True,
        "sampled": True,
        "avg_util_pct": round(sum(utils) / len(utils), 2),
        "max_util_pct": round(max(utils), 2),
        "max_mem_mib": round(max(mems), 1),
    }


def probe_gpu_name(gpu_device: str) -> str | None:
    """Return the GPU model name for the device, or None if unavailable."""
    smi = shutil.which("nvidia-smi")
    if smi is None or gpu_device == "remote":
        return None
    idx = str(gpu_device) if str(gpu_device).isdigit() else "0"
    try:
        return (
            subprocess.run(
                [
                    smi,
                    f"--id={idx}",
                    "--query-gpu=name",
                    "--format=csv,noheader,nounits",
                ],
                capture_output=True,
                text=True,
                timeout=5,
            ).stdout.strip()
            or None
        )
    except (OSError, subprocess.SubprocessError):
        return None


# ---------------------------------------------------------------------------
# vLLM server lifecycle (managed mode)
# ---------------------------------------------------------------------------
@dataclass
class VllmServer:
    proc: subprocess.Popen
    url: str
    gpu_device: str


def launch_vllm(
    model: str, gpu_device: str, port: int, max_model_len: int, gpu_mem_util: float
) -> VllmServer:
    """Launch a vLLM OpenAI-compatible server pinned to one GPU."""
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
        "--gpu-memory-utilization",
        str(gpu_mem_util),
    ]
    if max_model_len > 0:
        cmd += ["--max-model-len", str(max_model_len)]
    env = dict(os.environ)
    env["CUDA_VISIBLE_DEVICES"] = str(gpu_device)
    log_path = RESULTS_DIR / f"vllm-{gpu_device}-{port}.log"
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    log = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(
        cmd, env=env, stdout=log, stderr=subprocess.STDOUT, cwd=str(REPO_ROOT)
    )
    return VllmServer(proc=proc, url=f"http://127.0.0.1:{port}", gpu_device=gpu_device)


def wait_until_ready(url: str, timeout_s: float = 300.0) -> bool:
    """Poll /v1/models (or /health) until the server answers 200."""
    import urllib.request

    deadline = time.monotonic() + timeout_s
    candidate_paths = ("/v1/models", "/health", "/ready")
    while time.monotonic() < deadline:
        for path in candidate_paths:
            try:
                with urllib.request.urlopen(url + path, timeout=5) as resp:
                    if resp.status == 200:
                        return True
            except (OSError, ValueError):
                continue
        time.sleep(2.0)
    return False


def stop_vllm(server: VllmServer | None) -> None:
    if server is None:
        return
    try:
        server.proc.terminate()
        server.proc.wait(timeout=30)
    except (subprocess.TimeoutExpired, OSError):
        try:
            server.proc.kill()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Benchmark a single device endpoint, build a CapacityRecord
# ---------------------------------------------------------------------------
def benchmark_device(
    device_id: str,
    url: str,
    model: str,
    prompt: str,
    num_prompts: int,
    output_len: int,
    concurrency: int,
    target_rps: float,
    slo_ttft_ms: float,
    request_timeout: float,
) -> tuple[dict, dict]:
    """Run the platform benchmark client against ``url``; return (raw, record).

    ``raw`` is the dict returned by ``console.benchmark.measure``; ``record``
    is a fully-populated ``console.capacity.CapacityRecord``.
    """
    # measure() blocks; sample nvidia-smi concurrently on a background thread
    # so the recorded utilization overlaps the actual inference load.
    import threading

    from benchmark import measure
    from capacity import CapacityRecord, utc_now_iso

    util_holder: dict = {}

    def _util_sampler() -> None:
        util_holder["util"] = sample_gpu_utilization(
            device_id, max(2.0, num_prompts / max(1, concurrency) * 0.4)
        )

    sampler = threading.Thread(target=_util_sampler, daemon=True)
    sampler.start()
    t0 = time.monotonic()
    result = measure(
        url=url.rstrip("/") + "/v1/chat/completions",
        model=model,
        prompt=prompt,
        count=num_prompts,
        concurrency=concurrency,
        max_tokens=output_len,
        target_rps=(target_rps if target_rps > 0 else None),
        ttft_limit_ms=slo_ttft_ms,
        request_timeout=request_timeout,
    )
    sampler.join(timeout=10)
    elapsed = time.monotonic() - t0
    util = util_holder.get("util", {})
    ttft = result.get("ttftMs") or {}
    lat = result.get("latencyMs") or {}
    tpot = result.get("tpotMs") or {}
    qualified = result.get("sloGoodputRps") or 0.0
    rps = result.get("requestsPerSecond") or 0.0

    record = CapacityRecord(
        id=f"cap-{device_id}-{int(time.time())}",
        model_version=model_version_sha256(model),
        device=device_id,
        image_digest=os.environ.get("VLLM_IMAGE_DIGEST", "unknown"),
        request_set=request_set_sha256(prompt, output_len, num_prompts),
        max_concurrency=concurrency,
        target_rps=(target_rps if target_rps > 0 else None),
        qualified_rps=round(float(qualified), 4),
        ttft_p50_ms=ttft.get("p50", 0.0),
        ttft_p95_ms=ttft.get("p95", 0.0),
        ttft_p99_ms=ttft.get("p99", 0.0),
        latency_p50_ms=lat.get("p50", 0.0),
        latency_p95_ms=lat.get("p95", 0.0),
        latency_p99_ms=lat.get("p99", 0.0),
        error_rate=round(
            result.get("errors", 0) / max(1, result.get("requests", 1)), 6
        ),
        slo_ttft_limit_ms=slo_ttft_ms,
        slo_pass_rate=(
            result.get("sloPassRate") if result.get("sloPassRate") is not None else None
        ),
        benchmark_run_id=f"b5-{device_id}-{int(time.time())}",
        created_at=utc_now_iso(),
        metadata={
            "params": {
                "num_prompts": num_prompts,
                "output_len": output_len,
                "concurrency": concurrency,
                "input_len": result.get("inputLen"),  # echoed if present
                "model": model,
            },
            "total_rps": rps,
            "ttft_p50_ms": ttft.get("p50"),
            "ttft_p99_ms": ttft.get("p99"),
            "tpl_p50_ms": tpot.get("p50"),
            "tpl_p99_ms": tpot.get("p99"),
            "gpu": util,
            "gpu_name": probe_gpu_name(device_id),
            "elapsed_s": round(elapsed, 3),
        },
    )
    return result, record


# ---------------------------------------------------------------------------
# Device identifier resolution
# ---------------------------------------------------------------------------
def resolve_devices(args) -> tuple[list[str], list[str]]:
    """Return (device_ids, urls) for the two benchmark targets.

    Mode A (indices): --gpu-device "0,1" -> two managed vLLM servers on local
    GPU 0 and GPU 1 (when --launch-vllm) or pre-running URLs.
    Mode B (cross-machine): --gpu-device "local,remote" -> --local-url and
    --remote-url.
    """
    parts = [p.strip() for p in args.gpu_device.split(",") if p.strip()]
    if len(parts) != 2:
        raise SystemExit(
            "--gpu-device must be two comma-separated values, "
            "e.g. '0,1' or 'local,remote'"
        )
    a, b = parts
    if a == "local" and b == "remote":
        if not args.remote_url:
            raise SystemExit("cross-machine mode requires --remote-url")
        return ["local", "remote"], [args.local_url, args.remote_url]
    # Index mode: pin each side to its own GPU. With --launch-vllm we stand up
    # one server per GPU on its own port; otherwise both sides hit the single
    # pre-running server at --local-url (operator is responsible for pinning).
    if args.launch_vllm:
        url_a = f"http://127.0.0.1:{args.vllm_port_a}"
        url_b = f"http://127.0.0.1:{args.vllm_port_b}"
    else:
        url_a = url_b = args.local_url
    return [str(a), str(b)], [url_a, url_b]


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main(argv=None) -> int:
    args = parse_args(argv)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    from capacity import CompareGateRejection, compare_device_benchmarks

    device_ids, urls = resolve_devices(args)
    prompt = build_prompt(args.input_len)

    # Managed vLLM servers (one per side) if requested.
    servers: list[VllmServer] = []
    if args.launch_vllm and device_ids[0] != "local" and device_ids[1] != "remote":
        ports = [args.vllm_port_a, args.vllm_port_b]
        for dev, port in zip(device_ids, ports):
            print(f"[b5] launching vLLM on GPU {dev} at port {port} ...")
            server = launch_vllm(
                args.model, dev, port, args.max_model_len, args.gpu_memory_utilization
            )
            servers.append(server)
            if not wait_until_ready(server.url):
                print(
                    f"[b5] ERROR: vLLM on GPU {dev} did not become ready",
                    file=sys.stderr,
                )
                stop_vllm(server)
                for other in servers:
                    stop_vllm(other)
                return 3
    try:
        results = {}
        for dev, url in zip(device_ids, urls):
            print(f"\n[b5] benchmarking device '{dev}' @ {url} ...")
            raw, record = benchmark_device(
                device_id=dev,
                url=url,
                model=args.model,
                prompt=prompt,
                num_prompts=args.num_prompts,
                output_len=args.output_len,
                concurrency=args.concurrency,
                target_rps=args.target_rps,
                slo_ttft_ms=args.slo_ttft_ms,
                request_timeout=args.request_timeout,
            )
            results[dev] = {"raw": raw, "record": record}
            print(
                f"    RPS={raw.get('requestsPerSecond')} "
                f"goodput={raw.get('sloGoodputRps')} "
                f"TTFT p50/p99={raw.get('ttftMs', {}).get('p50')}/"
                f"{raw.get('ttftMs', {}).get('p99')} ms"
            )
    finally:
        for server in servers:
            stop_vllm(server)

    record_a = results[device_ids[0]]["record"]
    record_b = results[device_ids[1]]["record"]

    # Determine the winner via the platform's fail-closed A/B gate.
    try:
        verdict = compare_device_benchmarks(
            record_a,
            record_b,
            current_model_version=record_a.model_version,
            current_device=None,  # do NOT freeze on device identity
            current_params={
                "num_prompts": args.num_prompts,
                "output_len": args.output_len,
                "concurrency": args.concurrency,
            },
        )
        gate_error = None
    except CompareGateRejection as error:
        verdict = {
            "admissible": False,
            "winner": None,
            "tie": None,
            "reason": str(error),
        }
        gate_error = str(error)

    # ---- human-readable summary ------------------------------------------
    print("\n" + "=" * 72)
    print("B5 CROSS-DEVICE A/B RESULT")
    print("=" * 72)
    header = f"{'metric':<24}{device_ids[0]:>18}{device_ids[1]:>18}"
    print(header)
    print("-" * 72)

    def row(label, key_a, key_b, fmt="{:.2f}"):
        try:
            va = fmt.format(key_a)
        except (TypeError, ValueError):
            va = str(key_a)
        try:
            vb = fmt.format(key_b)
        except (TypeError, ValueError):
            vb = str(key_b)
        print(f"{label:<24}{va:>18}{vb:>18}")

    ra, rb = results[device_ids[0]]["raw"], results[device_ids[1]]["raw"]
    row("Goodput (RPS)", record_a.qualified_rps, record_b.qualified_rps, "{:.3f}")
    row("Total RPS", ra.get("requestsPerSecond"), rb.get("requestsPerSecond"), "{:.3f}")
    row(
        "TTFT P50 (ms)",
        ra.get("ttftMs", {}).get("p50"),
        rb.get("ttftMs", {}).get("p50"),
    )
    row(
        "TTFT P99 (ms)",
        ra.get("ttftMs", {}).get("p99"),
        rb.get("ttftMs", {}).get("p99"),
    )
    row(
        "TPL P50 (ms)", ra.get("tpotMs", {}).get("p50"), rb.get("tpotMs", {}).get("p50")
    )
    row(
        "TPL P99 (ms)", ra.get("tpotMs", {}).get("p99"), rb.get("tpotMs", {}).get("p99")
    )
    row("SLO pass rate", ra.get("sloPassRate"), rb.get("sloPassRate"), "{:.3f}")
    row("Error rate", ra.get("errors", 0), rb.get("errors", 0), "{}")
    print("-" * 72)
    if verdict.get("admissible"):
        print(f"WINNER: {verdict['winner']}  (tie={verdict.get('tie')})")
        if verdict.get("reason"):
            print(f"Reason: {verdict['reason']}")
    else:
        print(f"GATE REJECTED: {verdict.get('reason')}")
    print("=" * 72)

    # ---- JSON report ------------------------------------------------------
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d")
    report = {
        "test": "B5 cross-device A/B",
        "model": args.model,
        "model_version": record_a.model_version,
        "request_set": record_a.request_set,
        "num_prompts": args.num_prompts,
        "input_len": args.input_len,
        "output_len": args.output_len,
        "concurrency": args.concurrency,
        "slo_ttft_ms": args.slo_ttft_ms,
        "devices": {
            dev: {
                "device_id": dev,
                "url": urls[i],
                "record": results[dev]["record"].to_json(),
                "raw": results[dev]["raw"],
            }
            for i, dev in enumerate(device_ids)
        },
        "verdict": verdict,
        "gate_error": gate_error,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    out_path = args.results_dir / f"b5_ab_{stamp}.json"
    out_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(f"\nResults saved to: {out_path}")

    # Exit 0 only if the gate admitted a winner; non-zero if rejected (fail-
    # closed) so run_all.sh can surface a broken A/B setup.
    return 0 if verdict.get("admissible") else 1


if __name__ == "__main__":
    raise SystemExit(main())
