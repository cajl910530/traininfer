#!/usr/bin/env bash
# B3: Set up and verify GRPO training on GPU.
#
# Unblocks the training half of blocker B3. There are TWO distinct engines in
# this repo and this script drives BOTH, because they prove different things:
#
#   Mode "loop"  (default) — worker.run_loop --device cuda
#     The platform's own 6-phase contract loop (load ckpt -> rollout -> reward
#     -> update -> save -> sleep) with the reference model. It needs only a CUDA
#     build of torch — no vLLM, no ray, no model download. It proves the
#     B1/B3-critical invariants on real hardware: version monotonicity, the
#     per-round per-tensor handoff gate, and a REAL overhead_ratio (the CPU
#     value is not an acceptance basis — see docs/HARDWARE_BLOCKERS.md).
#
#   Mode "verl"  — worker.verl_launcher (real verl 0.5.0 GRPO/FSDP/vLLM)
#     The production engine. Needs verl==0.5.0 + ray + vllm installed, a local
#     HF model directory, and local train/val Parquet files (blocker B5 for the
#     model digest). Requires Linux. This is the path that proves real vLLM
#     rollout + FSDP update + weight sync at scale.
#
# Usage:
#   bash scripts/gpu/b3_setup_training.sh [loop|verl]
#
#   loop env:
#     STEPS=5                 training steps
#     DEVICE=cuda             cuda | cuda-split (cuda-split needs 2+ GPUs)
#     WORKLOAD=RL             RL | OfflineTrain
#
#   verl env:
#     VERL_MODEL=/path/to/model          (REQUIRED — local HF dir, must exist)
#     VERL_TRAIN_DATA=/path/train.parquet    (REQUIRED)
#     VERL_VAL_DATA=/path/val.parquet        (REQUIRED)
#     VERL_CKPT=/tmp/traininfer-verl-ckpt
#     GPUS=1  TP=1  BATCH_SIZE=2  GROUP_SIZE=2  EPOCHS=1  CKPT_EVERY=1
#
# Exit 0 only when the selected mode's run completes cleanly.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
MODE="${1:-loop}"

if ! command -v python3 >/dev/null 2>&1 && ! command -v python >/dev/null 2>&1; then
  echo "FAIL: no python interpreter" >&2; exit 1
fi
# Prefer the candidate that can `import torch`; fall back to PATH order.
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

echo "=== B3: GRPO Training Setup (mode: $MODE) ==="
echo "repo root:     $REPO_ROOT"
echo

# Shared preflight: CUDA must be visible (B1).
echo "--- Preflight: CUDA ---"
"$PY" - <<'EOF'
import torch
assert torch.cuda.is_available(), "CUDA unavailable — run b1_verify_cuda.sh first"
print(f"torch {torch.__version__} | CUDA {torch.version.cuda} | {torch.cuda.device_count()} GPU(s)")
EOF
echo

if [[ "$MODE" == "loop" ]]; then
  # -------------------------------------------------------------------------
  # Platform's own 6-phase contract loop (reference model).
  # Real CLI flags come from worker/run_loop.py (NOT --model/--batch-size/etc.):
  #   --device {auto,cpu,cuda,cuda-split} --steps N --job-id --seed
  #   --kl-coef F --workload {RL,OfflineTrain} --checkpoint-every N
  #   --store-dir DIR --resume-step N
  STEPS="${STEPS:-5}"
  DEVICE="${DEVICE:-cuda}"
  WORKLOAD="${WORKLOAD:-RL}"
  JOB_ID="gpu-accept-$$"
  STORE_DIR="tmp/ckpt-gpu-accept"

  echo "--- [loop] Running 6-phase GRPO loop (worker.run_loop) ---"
  echo "steps=$STEPS device=$DEVICE workload=$WORKLOAD job=$JOB_ID"
  T_LOOP_START="$(date +%s)"
  echo "The loop prints one JSON line per step + a final {\"summary\": {...}} line."
  echo

  # Must run from the repo root so `python -m worker.run_loop` resolves the
  # package and the generated v1.* protos on sys.path (see worker/__init__.py).
  ( cd "$REPO_ROOT" && PYTHONPATH="$REPO_ROOT:$REPO_ROOT/contracts/gen/py" \
      "$PY" -m worker.run_loop \
        --device "$DEVICE" \
        --steps "$STEPS" \
        --job-id "$JOB_ID" \
        --workload "$WORKLOAD" \
        --checkpoint-every 1 \
        --store-dir "$REPO_ROOT/$STORE_DIR" ) \
    | tee /tmp/traininfer-grpo-loop.log
  T_LOOP_END="$(date +%s)"
  STEPS_S=$((T_LOOP_END - T_LOOP_START))

  echo
  echo "--- [loop] Asserting version monotonicity + summary ---"
  "$PY" - /tmp/traininfer-grpo-loop.log "$WORKLOAD" <<'PY'
import json, sys
log, workload = sys.argv[1], sys.argv[2]
steps, summary = [], None
for line in open(log, encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        continue
    if isinstance(obj, dict) and "summary" in obj:
        summary = obj["summary"]
    elif isinstance(obj, dict) and "step" in obj:
        steps.append(obj)
assert steps, "no per-step JSON lines found in the run log"
assert len(steps) == summary["steps"], f"expected {summary['steps']} steps, saw {len(steps)}"
versions = [s["published_version"] for s in steps]
assert versions == list(range(1, len(versions) + 1)), f"version sequence broken: {versions}"
assert summary["training_device"].startswith("cuda"), \
    f"did not actually run on CUDA: {summary['training_device']}"
over = summary.get("overhead_ratio_p50")
print(f"OK: {len(steps)} RL steps, versions {versions[0]}..{versions[-1]} monotonic")
print(f"OK: training_device={summary['training_device']} "
      f"rollout_device={summary['rollout_device']}")
print(f"OK: overhead_ratio_p50={over}  p95={summary.get('overhead_ratio_p95')} "
      f"(CPU value is not an acceptance basis — this real-GPU value is)")
print(f"OK: final_checkpoint_step={summary['final_checkpoint_step']} "
      f"weights_changed_rounds={summary['weights_changed_rounds']}")
PY
  echo
  echo "=== B3 (training, mode=loop) PASSED ==="

  # --- JSON report (for gen_section_12_3.py) ----------------------------------
  RESULTS_DIR="$REPO_ROOT/results"
  mkdir -p "$RESULTS_DIR"
  STAMP="$(date -u +%Y%m%d)"
  "$PY" - /tmp/traininfer-grpo-loop.log "$STEPS_S" <<'PY' > "$RESULTS_DIR/b3_training_${STAMP}.json"
import json, sys
log, steps_s = sys.argv[1], int(sys.argv[2])
steps, summary = [], None
for line in open(log, encoding="utf-8"):
    line = line.strip()
    if not line: continue
    try: obj = json.loads(line)
    except json.JSONDecodeError: continue
    if isinstance(obj, dict) and "summary" in obj: summary = obj["summary"]
    elif isinstance(obj, dict) and "step" in obj: steps.append(obj)
report = {
    "test": "B3 training setup (loop)",
    "steps_s": steps_s,
    "overhead_ratio_p50": summary.get("overhead_ratio_p50") if summary else None,
    "final_version": steps[-1]["published_version"] if steps else None,
}
print(json.dumps(report, indent=2))
PY
  echo "Results saved to: $RESULTS_DIR/b3_training_${STAMP}.json"

elif [[ "$MODE" == "verl" ]]; then
  # -------------------------------------------------------------------------
  # Production verl engine. Real CLI flags from worker/verl_launcher.py.
  if [[ "$(uname -s)" != "Linux" ]]; then
    echo "FAIL: verl mode requires a Linux CUDA worker (verl_launcher enforces this)." >&2
    exit 1
  fi
  VERL_MODEL="${VERL_MODEL:?set VERL_MODEL=/path/to/local/hf/model (must exist, see B5)}"
  VERL_TRAIN_DATA="${VERL_TRAIN_DATA:?set VERL_TRAIN_DATA=/path/train.parquet}"
  VERL_VAL_DATA="${VERL_VAL_DATA:?set VERL_VAL_DATA=/path/val.parquet}"
  VERL_CKPT="${VERL_CKPT:-/tmp/traininfer-verl-ckpt}"
  GPUS="${GPUS:-1}"
  TP="${TP:-1}"
  BATCH_SIZE="${BATCH_SIZE:-2}"
  GROUP_SIZE="${GROUP_SIZE:-2}"
  EPOCHS="${EPOCHS:-1}"
  CKPT_EVERY="${CKPT_EVERY:-1}"

  echo "--- [verl] Dependency check ---"
  "$PY" - <<'EOF'
import importlib.metadata as m
try:
    print("verl:", m.version("verl"), "(expected 0.5.0 — launcher asserts the match)")
except m.PackageNotFoundError:
    raise SystemExit("verl not installed. pip install verl==0.5.0 (and ray + vllm)")
try:
    print("ray: ", m.version("ray"))
except m.PackageNotFoundError:
    print("ray: not found")
EOF

  if [[ ! -d "$VERL_MODEL" ]]; then
    echo "FAIL: VERL_MODEL '$VERL_MODEL' is not a directory (verl_launcher requires a mounted local model dir)." >&2
    exit 1
  fi

  echo "--- [verl] Running verl GRPO (worker.verl_launcher) ---"
  echo "model=$VERL_MODEL gpus=$GPUS tp=$TP batch=$BATCH_SIZE group=$GROUP_SIZE"
  ( cd "$REPO_ROOT" && PYTHONPATH="$REPO_ROOT:$REPO_ROOT/contracts/gen/py" \
      "$PY" -m worker.verl_launcher \
        --model "$VERL_MODEL" \
        --train-data "$VERL_TRAIN_DATA" \
        --validation-data "$VERL_VAL_DATA" \
        --checkpoint-dir "$VERL_CKPT" \
        --gpus "$GPUS" \
        --tensor-parallel "$TP" \
        --batch-size "$BATCH_SIZE" \
        --group-size "$GROUP_SIZE" \
        --epochs "$EPOCHS" \
        --checkpoint-every "$CKPT_EVERY" ) \
    | tee /tmp/traininfer-verl.log

  echo
  echo "--- [verl] Asserting a checkpoint was committed ---"
  "$PY" - "$VERL_CKPT" <<'PY'
import os, sys
ckpt = sys.argv[1]
ptr = os.path.join(ckpt, "latest_checkpointed_iteration.txt")
assert os.path.isfile(ptr), f"no checkpoint pointer at {ptr} — verl run did not commit"
step = int(open(ptr).read().strip())
assert step >= 1, f"checkpoint pointer is not a positive step: {step}"
print(f"OK: verl committed checkpoint at global_step_{step}")
PY
  echo
  echo "=== B3 (training, mode=verl) PASSED ==="
  echo "checkpoint dir: $VERL_CKPT   log: /tmp/traininfer-verl.log"

else
  echo "FAIL: unknown mode '$MODE' (expected 'loop' or 'verl')" >&2
  exit 2
fi
