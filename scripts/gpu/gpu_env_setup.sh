#!/usr/bin/env bash
# One-shot GPU environment setup for trainInfer acceptance testing.
#
# Installs the CUDA stack the acceptance scripts depend on, then runs B1 so a
# fresh GPU host can go from "bare machine" to "B1 verified" in one shot.
#
# What it does:
#   1. Detects the installed NVIDIA driver and picks a matching CUDA wheel.
#   2. Installs a CUDA build of PyTorch (+torchaudio, which pulls NCCL).
#   3. Installs the platform's Python deps (grpcio/protobuf) if no
#      requirements file is pinned — the repo ships no top-level requirements
#      today; worker/Dockerfile pins torch==2.2.0 cpu + grpcio + protobuf.
#   4. Optionally installs vLLM (VLLM=1) and the full verl engine stack
#      (VERL=1: verl==0.5.0 + ray + vllm) for b3_setup_inference / b3_setup_training.
#   5. Runs b1_verify_cuda.sh as the verification gate.
#
# Usage:
#   bash scripts/gpu/gpu_env_setup.sh                 # torch only, then B1
#   VLLM=1 bash scripts/gpu/gpu_env_setup.sh          # + vLLM
#   VERL=1  bash scripts/gpu/gpu_env_setup.sh         # + verl+ray+vllm (production engine)
#
# Tunables (env, with defaults):
#   CUDA_INDEX=cu121        PyTorch wheel index (cu118|cu121|cu124)
#   TORCH_VERSION=          pin, e.g. 2.4.0 (empty = latest for the index)
#   PYPI=1                  allow plain pip index for non-torch deps (default on)
#
# Notes:
#   - Driver vs CUDA: a CUDA 12.x torch build runs on any driver >= 525.60.13
#     (and forward-compat >= 545). b1_verify_cuda.sh will surface a mismatch
#     as a hard assertion failure with a clear message.
#   - This script is idempotent: re-running reuses the existing venv/site.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

if ! command -v python3 >/dev/null 2>&1 && ! command -v python >/dev/null 2>&1; then
  echo "FAIL: no python interpreter" >&2; exit 1
fi
# Prefer the candidate that can `import torch` (post-install the CUDA build
# must be importable); fall back to PATH order (python3, then python). This
# also copes with the Windows Store `python3` alias stub.
_pick_python() {
  local c
  for c in python3 python; do
    command -v "$c" >/dev/null 2>&1 || continue
    if "$c" -c "import torch" 2>/dev/null; then echo "$c"; return 0; fi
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
PIP="$("$PY" -m pip)"

CUDA_INDEX="${CUDA_INDEX:-cu121}"
TORCH_VERSION="${TORCH_VERSION:-}"
VLLM="${VLLM:-1}"
VERL="${VERL:-1}"

echo "=== GPU Environment Setup ==="
echo "python:      $PY ($("$PY" --version 2>&1))"
echo "repo root:   $REPO_ROOT"
echo "cuda index:  $CUDA_INDEX   torch pin: ${TORCH_VERSION:-<latest>}"
echo "install vllm:$VLLM   install verl: $VERL"
echo

# 0. Driver presence (informational — B1 asserts it authoritatively).
echo "--- [0/5] NVIDIA driver ---"
if command -v nvidia-smi >/dev/null 2>&1; then
  nvidia-smi --query-gpu=driver_version --format=csv,noheader | head -n1
  echo "CUDA driver visible. (b1_verify_cuda.sh will validate the torch build matches.)"
else
  echo "WARNING: nvidia-smi not found. Installing torch will still proceed, but"
  echo "B1 verification will FAIL until the driver is installed. Continue anyway."
fi
echo

# 1. CUDA build of PyTorch ---------------------------------------------------
echo "--- [1/5] PyTorch (CUDA $CUDA_INDEX) ---"
TORCH_SPEC="torch"
[ -n "$TORCH_VERSION" ] && TORCH_SPEC="torch==$TORCH_VERSION"
# torchvision/torchaudio match the same index; torchaudio bundles the NCCL dep.
"$PIP" install --upgrade pip
"$PIP" install "$TORCH_SPEC" torchvision torchaudio \
  --index-url "https://download.pytorch.org/whl/$CUDA_INDEX" \
  || { echo "FAIL: PyTorch CUDA install failed (check CUDA_INDEX matches your driver)." >&2; exit 1; }
"$PY" -c "import torch; print('torch', torch.__version__, '| cuda build:', torch.version.cuda)"
echo

# 2. Platform Python deps (worker gRPC control link) -------------------------
echo "--- [2/5] Platform deps (grpcio + protobuf) ---"
# The repo has no top-level requirements.txt; worker/Dockerfile pins grpcio +
# protobuf. Install unpinned (matching the image) so the contract gRPC loop
# (worker/grpc_service.py) can import.
if "$PY" -c "import grpc, google.protobuf" 2>/dev/null; then
  echo "grpcio + protobuf already present — skipping."
else
  "$PIP" install grpcio protobuf
fi
echo

# 3. Optional: vLLM (inference engine) ---------------------------------------
if [[ "$VLLM" == "1" ]]; then
  echo "--- [3/5] vLLM ---"
  if "$PY" -c "import vllm" 2>/dev/null; then
    echo "vLLM already present — skipping."
  else
    "$PIP" install vllm || { echo "FAIL: vLLM install failed." >&2; exit 1; }
  fi
else
  echo "--- [3/5] vLLM (skipped, set VLLM=1 to install) ---"
fi
echo

# 4. Optional: verl engine stack (verl==0.5.0 + ray + vllm) ------------------
if [[ "$VERL" == "1" ]]; then
  echo "--- [4/5] verl engine stack (verl==0.5.0 + ray + vllm) ---"
  if "$PY" -c "import verl" 2>/dev/null; then
    echo "verl already present — skipping."
  else
    # verl 0.5.0 requires vllm + ray; install together so the launcher's
    # version assertion (verl==0.5.0) and the engine deps line up.
    "$PIP" install "verl==0.5.0" ray vllm \
      || { echo "WARN: verl install failed — verl mode of b3_setup_training.sh will SKIP." >&2; }
  fi
else
  echo "--- [4/5] verl (skipped, set VERL=1 to install) ---"
fi
echo

# 5. Verification gate: B1 ---------------------------------------------------
echo "--- [5/5] Verification (b1_verify_cuda.sh) ---"
bash "$SCRIPT_DIR/b1_verify_cuda.sh"

echo
echo "=== GPU Environment Setup Complete ==="
echo "Next:"
echo "  bash scripts/gpu/b3_setup_inference.sh            # vLLM inference (B3)"
echo "  bash scripts/gpu/b3_setup_training.sh loop        # platform 6-phase GRPO (B3)"
echo "  VERL_MODEL=... bash scripts/gpu/b3_setup_training.sh verl  # production verl (B3)"
