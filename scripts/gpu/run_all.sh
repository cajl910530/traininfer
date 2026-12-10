#!/usr/bin/env bash
# GPU Acceptance Suite: runs B1–B7 in sequence on a real GPU machine.
#
# B1  CUDA environment verification          (b1_verify_cuda.sh)
# B3  vLLM inference + GRPO training setup   (b3_setup_inference.sh / b3_setup_training.sh)
# B5  Cross-device A/B benchmark             (b5_cross_device_ab.py)
# B6  GRPO switch overhead < 5%              (b6_grpo_switch_overhead.py)
# B7  Tidal e2e recovery < 15s + jitter <5%  (b7_tidal_e2e_recovery.py)
#
# On a GPU host every step must PASS for the suite to pass. On a CPU-only host
# B1/B3 hard-FAIL (the GPU env is the thing under test — its absence IS the
# failure signal), while B7 SKIPs when its K8s/gateway preconditions are absent.
# Run only on a real GPU host for a meaningful suite result.
#
# Tunables (env, with defaults):
#   MODEL=meta-llama/Llama-3.1-8B-Instruct
#   GPU_DEVICE=0,1          # B5 device A/B (same-machine GPU indices, or local,remote)
#   REPLICAS=2              # B7 steady-state replica count
#   SLO_TTFT_MS=500
#   B6_STEPS=20
#   B5_NUM_PROMPTS=100  B5_INPUT_LEN=512  B5_OUTPUT_LEN=256
#   GATEWAY_URL=http://localhost:8090
#   NAMESPACE=traininfer-inference  DEPLOYMENT=model-service
#   STRICT=1                # non-zero: exit non-zero on any failure (default)
#
# Results land in <repo>/results/.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
RESULTS_DIR="$REPO_ROOT/results"
mkdir -p "$RESULTS_DIR"

MODEL="${MODEL:-meta-llama/Llama-3.1-8B-Instruct}"
GPU_DEVICE="${GPU_DEVICE:-0,1}"
REPLICAS="${REPLICAS:-2}"
SLO_TTFT_MS="${SLO_TTFT_MS:-500}"
B6_STEPS="${B6_STEPS:-20}"
B5_NUM_PROMPTS="${B5_NUM_PROMPTS:-100}"
B5_INPUT_LEN="${B5_INPUT_LEN:-512}"
B5_OUTPUT_LEN="${B5_OUTPUT_LEN:-256}"
GATEWAY_URL="${GATEWAY_URL:-http://localhost:8090}"
NAMESPACE="${NAMESPACE:-traininfer-inference}"
DEPLOYMENT="${DEPLOYMENT:-model-service}"
STRICT="${STRICT:-1}"

PASS=0
SKIP=0
FAIL=0
FAILED_STEPS=()

# Run a step; classify exit code 0=PASS, 0+SKIP marker=SKIP, else FAIL.
run_step() {
  local name="$1"; shift
  echo
  echo "=================================================================="
  echo "[$name] $*"
  echo "=================================================================="
  local out rc=0
  out="$("$@" 2>&1)"; rc=$?
  echo "$out"
  # Match the explicit skip markers the gate scripts emit ("B7 SKIP: ..." for
  # B7's kubectl/gateway preconditions, or a line-starting "SKIP:"). Do NOT
  # fall back to a bare "SKIP" substring match: a benign PASS whose log happens
  # to contain the word (e.g. "Skipping warmup") would be miscounted as SKIP.
  if grep -qE "^SKIP:|B[0-9]+ SKIP:" <<<"$out"; then
    echo ">> $name: SKIP"
    SKIP=$((SKIP + 1))
  elif [[ $rc -eq 0 ]]; then
    echo ">> $name: PASS"
    PASS=$((PASS + 1))
  else
    echo ">> $name: FAIL (exit $rc)"
    FAIL=$((FAIL + 1)); FAILED_STEPS+=("$name")
  fi
  return 0
}

echo "=== GPU Acceptance Suite (B1-B7) ==="
echo "starting:  $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "repo:      $REPO_ROOT"
echo "model:     $MODEL"
echo "results:   $RESULTS_DIR"
echo

# --- B1: CUDA environment ---------------------------------------------------
run_step "B1" bash "$SCRIPT_DIR/b1_verify_cuda.sh"

# --- B3: vLLM inference + GRPO training -------------------------------------
run_step "B3-inference" bash "$SCRIPT_DIR/b3_setup_inference.sh" "$MODEL"
run_step "B3-training"  bash "$SCRIPT_DIR/b3_setup_training.sh" loop

# --- B5: cross-device A/B ---------------------------------------------------
# --launch-vllm: stand up one vLLM server per GPU (A on GPU 0, B on GPU 1),
# so the A/B gate actually compares two different devices. Without it both
# sides hit the same pre-running server and the comparison is vacuous.
run_step "B5" python3 "$SCRIPT_DIR/b5_cross_device_ab.py" \
  --model "$MODEL" \
  --num-prompts "$B5_NUM_PROMPTS" \
  --input-len "$B5_INPUT_LEN" \
  --output-len "$B5_OUTPUT_LEN" \
  --gpu-device "$GPU_DEVICE" \
  --launch-vllm \
  --slo-ttft-ms "$SLO_TTFT_MS"

# --- B6: GRPO switch overhead < 5% ------------------------------------------
# --launch-vllm: B6 stands up its own vLLM with --enable-sleep-mode so the
# switch legs are absolute (real sleep/wake), not the approximate loop fallback.
run_step "B6" python3 "$SCRIPT_DIR/b6_grpo_switch_overhead.py" \
  --model "$MODEL" \
  --steps "$B6_STEPS" \
  --launch-vllm \
  --slo-ttft-ms "$SLO_TTFT_MS"

# --- B7: tidal e2e recovery < 15s + jitter < 5% -----------------------------
run_step "B7" python3 "$SCRIPT_DIR/b7_tidal_e2e_recovery.py" \
  --model "$MODEL" \
  --replicas "$REPLICAS" \
  --slo-ttft-ms "$SLO_TTFT_MS" \
  --gateway-url "$GATEWAY_URL" \
  --namespace "$NAMESPACE" \
  --deployment "$DEPLOYMENT"

# --- summary ----------------------------------------------------------------
echo
echo "=================================================================="
echo "=== GPU Acceptance Suite Summary ==="
echo "passed: $PASS   skipped: $SKIP   failed: $FAIL"
if [[ ${#FAILED_STEPS[@]} -gt 0 ]]; then
  echo "failed steps: ${FAILED_STEPS[*]}"
fi
echo "results in: $RESULTS_DIR"
echo "=================================================================="

# Fill-in template for the measured numbers (docs/SECTION-12.3-TEMPLATE.md).
echo
echo "Next: fill the measured numbers into docs/SECTION-12.3-TEMPLATE.md."
echo "Latest results:"
ls -1 "$RESULTS_DIR" | grep -E "^b[0-9]_" | sort || true

if [[ "$STRICT" -eq 1 && "$FAIL" -gt 0 ]]; then
  echo "SUITE: FAIL"
  exit 1
fi
echo "SUITE: COMPLETE"
exit 0
