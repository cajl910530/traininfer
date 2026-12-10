#!/usr/bin/env bash
# B1: Verify the CUDA torch environment on a GPU machine.
#
# This is the hardware unblocker for blocker B1 (docs/HARDWARE_BLOCKERS.md §6,
# docs/PLATFORM-OVERVIEW.md §12.2). It proves the stack the rest of B3 depends
# on: NVIDIA driver + CUDA runtime + a CUDA build of PyTorch + (for 2+ GPUs)
# a working NCCL collective path, plus a raw matmul throughput sanity number.
#
# It does NOT download weights or start an engine — that is b3_setup_inference.sh
# / b3_setup_training.sh. Run it from anywhere:
#   bash scripts/gpu/b1_verify_cuda.sh
#
# Exit 0 only when every check passes. Any failed assertion exits non-zero so
# CI / acceptance runs record a hard FAIL (distinct from the SKIP semantics
# used by scripts/test_gpu_*.sh on CPU-only hosts).
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"

# --- pick an interpreter ----------------------------------------------------
# Prefer the candidate that can actually `import torch`; fall back to PATH
# order (python3, then python). This also copes with the Windows Store
# `python3` alias stub (which is on PATH but cannot run scripts).
_pick_python() {
  local c
  for c in python3 python; do
    command -v "$c" >/dev/null 2>&1 || continue
    if "$c" -c "import torch" 2>/dev/null; then
      echo "$c"; return 0
    fi
  done
  for c in python3 python; do
    command -v "$c" >/dev/null 2>&1 && { echo "$c"; return 0; }
  done
  return 1
}
if ! PY="$(_pick_python)"; then
  echo "FAIL: no working python3/python interpreter found on PATH" >&2
  exit 1
fi

echo "=== B1: CUDA Environment Verification ==="
echo "interpreter:   $PY ($("$PY" --version 2>&1))"
echo "repo root:     $REPO_ROOT"
echo

# 1. nvidia-smi (driver + device presence) ----------------------------------
echo "--- [1/4] nvidia-smi (driver + devices) ---"
if command -v nvidia-smi >/dev/null 2>&1; then
  nvidia-smi
  # Capture GPU name + count into shell vars for the JSON report.
  GPU_NAME="$(nvidia-smi --query-gpu=name --format=csv,noheader,nounits | head -1 | tr -d '[:space:]')"
  GPU_COUNT="$(nvidia-smi --query-gpu=name --format=csv,noheader,nounits | wc -l | tr -d ' ')"
  DRIVER_VERSION="$(nvidia-smi --query-gpu=driver_version --format=csv,noheader,nounits | head -1)"
  # Assert at least one GPU is actually visible to the driver.
  "$PY" - <<'EOF'
import re, subprocess
out = subprocess.check_output(["nvidia-smi", "--query-gpu=index,name,memory.total,driver_version",
                               "--format=csv,noheader,nounits"], text=True)
gpus = [l for l in out.strip().splitlines() if l.strip()]
assert gpus, "nvidia-smi reports no GPUs"
print(f"driver sees {len(gpus)} GPU(s):")
for g in gpus:
    print("   ", g)
EOF
else
  echo "FAIL: nvidia-smi not on PATH (driver not installed or not exported)" >&2
  exit 1
fi
echo

# 2. Python + PyTorch CUDA ---------------------------------------------------
echo "--- [2/4] PyTorch CUDA ---"
Torch_INFO="$("$PY" - <<'EOF'
import torch
print(f"PyTorch:      {torch.__version__}")
print(f"CUDA build:   {torch.version.cuda}")
print(f"available:    {torch.cuda.is_available()}")
print(f"device_count: {torch.cuda.device_count()}")
assert torch.version.cuda, "PyTorch is a CPU build (torch.version.cuda is None)"
assert torch.cuda.is_available(), "torch.cuda.is_available() is False — driver/CUDA mismatch"
assert torch.cuda.device_count() >= 1, "no CUDA devices visible to torch"
for i in range(torch.cuda.device_count()):
    props = torch.cuda.get_device_properties(i)
    print(f"  GPU {i}: {torch.cuda.get_device_name(i)}  "
          f"({props.total_memory / 1e9:.1f} GB, {props.major}.{props.minor})")
print("OK: PyTorch CUDA")
EOF
)"
TORCH_VERSION="$("$PY" -c 'import torch; print(torch.__version__)')"
CUDA_VERSION="$("$PY" -c 'import torch; print(torch.version.cuda)')"
echo "$Torch_INFO"
echo

# 3. NCCL (multi-GPU collective path) ---------------------------------------
# With a single visible GPU we can only prove the NCCL *build* is present and
# importable. With 2+ GPUs we run a real cross-device all_reduce (one process
# per GPU via torch.multiprocessing spawn) to prove the inter-GPU fabric
# (NVLink/PCIe) actually works — not just the version string. The full
# multi-*rank* NCCL test lives in scripts/test_gpu_multi.sh (B7).
echo "--- [3/4] NCCL ---"
NCCL_INFO="$("$PY" - <<'EOF'
import os, sys, subprocess, tempfile
import torch
n = torch.cuda.device_count()
print(f"NCCL build:   {torch.cuda.nccl.version()}")
assert torch.cuda.nccl.version() > 0, "NCCL build reports no version"
if n < 2:
    print("single GPU — skipping cross-device all_reduce (B7 multi-rank is covered separately)")
    print("OK: NCCL build present (single-GPU host)")
    sys.exit(0)

# Write a tiny per-rank worker, then run one process per GPU via subprocess
# (spawn semantics — the supported way to fan out CUDA processes on Linux/WSL).
script = os.path.join(tempfile.gettempdir(), "_traininfer_nccl_check.py")
with open(script, "w", encoding="utf-8") as f:
    f.write(
        "import os, torch\n"
        "import torch.distributed as dist\n"
        "rank = int(os.environ['LOCAL_RANK'])\n"
        f"n = {n}\n"
        "os.environ['MASTER_ADDR'] = '127.0.0.1'\n"
        "os.environ['MASTER_PORT'] = '29517'\n"
        "dist.init_process_group(backend='nccl', rank=rank, world_size=n)\n"
        "t = torch.ones(1024, 1024, device=f'cuda:{rank}') * (rank + 1)\n"
        "dist.all_reduce(t, op=dist.ReduceOp.SUM)\n"
        "torch.cuda.synchronize()\n"
        "expected = n * (n + 1) / 2.0  # 1+2+...+n\n"
        "assert torch.allclose(t, torch.full_like(t, expected)), f'rank {rank} all_reduce mismatch'\n"
        "dist.destroy_process_group()\n"
        "print(f'rank {rank} all_reduce OK')\n"
    )
procs = []
for rank in range(n):
    procs.append(subprocess.Popen(
        [sys.executable, "-u", script],
        env=dict(os.environ, LOCAL_RANK=str(rank)),
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))
ok = True
for rank, p in enumerate(procs):
    out, _ = p.communicate(timeout=120)
    if p.returncode != 0:
        ok = False
        print(f"rank {rank} FAILED (exit {p.returncode}):\n{out}")
assert ok, "cross-device NCCL all_reduce failed"
os.unlink(script)
print(f"OK: NCCL all_reduce across {n} GPUs (NVLink/PCIe fabric verified)")
EOF
)"
NCCL_AVAILABLE="true"
echo "$NCCL_INFO"
echo

# 4. CUDA matmul benchmark ---------------------------------------------------
echo "--- [4/4] CUDA Matmul Benchmark (FP16, 4096x4096) ---"
Matmul_INFO="$("$PY" - <<'EOF'
import torch, time
a = torch.randn(4096, 4096, device="cuda", dtype=torch.float16)
b = torch.randn(4096, 4096, device="cuda", dtype=torch.float16)
for _ in range(10):                      # warmup
    c = a @ b
torch.cuda.synchronize()
N = 100
start = time.perf_counter()
for _ in range(N):
    c = a @ b
torch.cuda.synchronize()
elapsed = time.perf_counter() - start
tflops = (N * 2 * 4096 ** 3) / elapsed / 1e12
print(f"Matmul 4096x4096 FP16: {tflops:.1f} TFLOPS (A100-SXM expected ~150+, A100-PCIe ~310)")
assert tflops > 100, f"FP16 matmul too slow for an A100-class card: {tflops:.1f} TFLOPS (<100)"
print("OK: CUDA matmul throughput")
EOF
)"
MATMUL_TFLOPS="$("$PY" -c "
import torch, time
a = torch.randn(4096,4096,device='cuda',dtype=torch.float16)
b = torch.randn(4096,4096,device='cuda',dtype=torch.float16)
for _ in range(5): c = a@b
torch.cuda.synchronize()
N=20; t0=time.perf_counter()
for _ in range(N): c = a@b
torch.cuda.synchronize()
print(round((N*2*4096**3)/(time.perf_counter()-t0)/1e12, 1))
")"
echo "$Matmul_INFO"

echo
echo "=== B1 PASSED ==="
echo "Record these for §12.3 evidence: driver version (nvidia-smi top-right),"
echo "torch.version.cuda, per-GPU name/GB, NCCL build, and the TFLOPS number above."

# --- JSON report (for gen_section_12_3.py) ----------------------------------
RESULTS_DIR="$REPO_ROOT/results"
mkdir -p "$RESULTS_DIR"
STAMP="$(date -u +%Y%m%d)"
"$PY" - "$RESULTS_DIR/b1_verify_${STAMP}.json" "$GPU_NAME" "$GPU_COUNT" "$CUDA_VERSION" "$TORCH_VERSION" "$MATMUL_TFLOPS" "$NCCL_AVAILABLE" <<'EOF'
import json, sys, os
out_path, gpu_name, gpu_count, cuda_ver, torch_ver, matmul, nccl = sys.argv[1:8]
report = {
    "test": "B1 CUDA environment",
    "gpu_name": gpu_name,
    "gpu_count": int(gpu_count),
    "cuda_version": cuda_ver,
    "torch_version": torch_ver,
    "matmul_tflops": float(matmul),
    "nccl_available": nccl == "true",
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(report, f, indent=2)
    f.write("\n")
print(f"Results saved to: {out_path}")
EOF
