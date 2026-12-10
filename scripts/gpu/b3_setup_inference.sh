#!/usr/bin/env bash
# B3: Set up and verify vLLM inference on GPU.
#
# Unblocks the inference half of blocker B3 (docs/HARDWARE_BLOCKERS.md §6).
# Launches a vLLM OpenAI-compatible server for a chosen HF model, waits for
# readiness, fires one real /v1/chat/completions request, and asserts a
# non-empty completion came back. Records what §12.3 needs (model, image,
# device, vLLM version, measured TTFT-ish latency).
#
# Usage:
#   bash scripts/gpu/b3_setup_inference.sh [MODEL] [PORT]
#     MODEL  HF repo id or local dir (default: meta-llama/Llama-3.1-8B-Instruct
#            — small enough for a single A100-80G at TP=1)
#     PORT   listen port (default 8000)
#
# Tunables via env (with defaults):
#   TP=1              tensor-parallel size
#   GPU_MEM_UTIL=0.85
#   MAX_MODEL_LEN=4096
#   START_TIMEOUT=600   seconds to wait for the server to become ready
#
# On exit (normal or via Ctrl-C) the vLLM server is stopped. PID is left in
# /tmp/traininfer-vllm.pid while running so an operator can `kill` it by hand.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../../" && pwd)"

MODEL="${1:-meta-llama/Llama-3.1-8B-Instruct}"
PORT="${2:-8000}"
TP="${TP:-1}"
GPU_MEM_UTIL="${GPU_MEM_UTIL:-0.85}"
MAX_MODEL_LEN="${MAX_MODEL_LEN:-4096}"
START_TIMEOUT="${START_TIMEOUT:-600}"

PIDFILE="/tmp/traininfer-vllm.pid"
LOGFILE="/tmp/traininfer-vllm.log"

echo "=== B3: vLLM Inference Setup ==="
echo "model:           $MODEL"
echo "port:            $PORT"
echo "tensor_parallel: $TP"
echo "gpu_mem_util:    $GPU_MEM_UTIL"
echo "max_model_len:   $MAX_MODEL_LEN"
echo "start_timeout:   ${START_TIMEOUT}s"
echo "log:             $LOGFILE"
echo

# 1. vLLM is installed -------------------------------------------------------
echo "--- [1/4] vLLM ---"
if ! command -v python3 >/dev/null 2>&1 && ! command -v python >/dev/null 2>&1; then
  echo "FAIL: no python interpreter" >&2; exit 1
fi
# Prefer the candidate that can `import vllm`; fall back to PATH order.
_pick_python() {
  local c
  for c in python3 python; do
    command -v "$c" >/dev/null 2>&1 || continue
    if "$c" -c "import vllm" 2>/dev/null; then echo "$c"; return 0; fi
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
if ! "$PY" -c 'import vllm' 2>/dev/null; then
  echo "FAIL: vLLM not installed. Run: pip install vllm (see gpu_env_setup.sh)" >&2
  exit 1
fi
VLLM_VERSION="$("$PY" -c 'import vllm; print(vllm.__version__)')"
echo "vLLM: $VLLM_VERSION"

# 2. CUDA visible (B1 must already pass) -------------------------------------
echo "--- [2/4] CUDA preflight ---"
"$PY" - <<'EOF'
import torch
assert torch.cuda.is_available(), "CUDA unavailable — run b1_verify_cuda.sh first"
print(f"torch {torch.__version__} | CUDA {torch.version.cuda} | {torch.cuda.device_count()} GPU(s)")
EOF

# 3. Launch vLLM -------------------------------------------------------------
echo "--- [3/4] Launch vLLM server ---"
T_START="$(date +%s)"
: > "$LOGFILE"
"$PY" -m vllm.entrypoints.openai.api_server \
  --model "$MODEL" \
  --served-model-name "$MODEL" \
  --port "$PORT" \
  --tensor-parallel-size "$TP" \
  --gpu-memory-utilization "$GPU_MEM_UTIL" \
  --max-model-len "$MAX_MODEL_LEN" \
  > "$LOGFILE" 2>&1 &
VLLM_PID=$!
echo "$VLLM_PID" > "$PIDFILE"
echo "vLLM PID: $VLLM_PID"

cleanup() {
  if [[ -n "${VLLM_PID:-}" ]] && kill -0 "$VLLM_PID" 2>/dev/null; then
    echo "stopping vLLM (PID $VLLM_PID)"
    kill "$VLLM_PID" 2>/dev/null || true
    # give it a moment to release the GPU before hard exit
    sleep 3
    kill -0 "$VLLM_PID" 2>/dev/null && kill -9 "$VLLM_PID" 2>/dev/null || true
  fi
  rm -f "$PIDFILE"
}
trap cleanup EXIT INT TERM

# 4. Wait for readiness ------------------------------------------------------
echo "--- [4/4] Waiting for readiness (health probe) ---"
ready=0
for ((i=1; i<=START_TIMEOUT/5; i++)); do
  if curl -s "http://localhost:$PORT/health" >/dev/null 2>&1; then
    ready=1; break
  fi
  # bail out early if the server process died (bad model, OOM, etc.)
  if ! kill -0 "$VLLM_PID" 2>/dev/null; then
    echo "vLLM process died during startup. Last 50 log lines:" >&2
    tail -50 "$LOGFILE" >&2
    exit 1
  fi
  sleep 5
done
if [[ "$ready" != "1" ]]; then
  echo "FAIL: vLLM not ready after ${START_TIMEOUT}s. Last 50 log lines:" >&2
  tail -50 "$LOGFILE" >&2
  exit 1
fi
echo "vLLM ready."
T_READY="$(date +%s)"
STARTUP_S=$((T_READY - T_START))

# 5. Fire a real completion and assert a non-empty answer --------------------
echo "--- Test inference ---"
# Capture with `|| true` so a server-side error (urllib raises -> non-zero)
# does not get silently dropped by `set -e` inside the $() assignment; the
# assertion below then surfaces the real problem from the captured text.
RESP="$("$PY" - "$MODEL" "$PORT" <<'PY' || true
import json, sys, time, urllib.request
model, port = sys.argv[1], sys.argv[2]
body = json.dumps({
    "model": model,
    "messages": [{"role": "user", "content": "Reply with the single word: ok"}],
    "max_tokens": 16,
}).encode()
req = urllib.request.Request(
    f"http://localhost:{port}/v1/chat/completions",
    data=body, headers={"Content-Type": "application/json"})
t0 = time.perf_counter()
with urllib.request.urlopen(req, timeout=60) as r:
    data = json.load(r)
dt = time.perf_counter() - t0
print(json.dumps({
    "content": data["choices"][0]["message"]["content"],
    "finish_reason": data["choices"][0].get("finish_reason"),
    "elapsed_s": round(dt, 3),
    "usage": data.get("usage"),
}, ensure_ascii=False))
PY
)"
echo "response: $RESP"
if ! "$PY" - "$RESP" <<'PY'
import json, sys
raw = sys.argv[1].strip()
try:
    r = json.loads(raw)
except json.JSONDecodeError:
    sys.stderr.write("server returned non-JSON (likely an error). Captured:\n" + raw + "\n")
    sys.exit(1)
assert r.get("content", "").strip(), "completion returned empty content"
assert r.get("finish_reason") in ("stop", "length"), f"unexpected finish_reason {r.get('finish_reason')}"
print(f"OK: vLLM inference (elapsed {r['elapsed_s']}s, usage={r['usage']})")
PY
then
  echo "FAIL: vLLM inference assertion failed. Server log tail:" >&2
  tail -30 "$LOGFILE" >&2
  exit 1
fi

echo
echo "=== B3 (inference) PASSED ==="
echo "Record for §12.3: vLLM=$VLLM_VERSION model=$MODEL tp=$TP"
echo "device=$( "$PY" -c 'import torch;print(torch.cuda.get_device_name(0))' )"
echo "server log: $LOGFILE (kept; cleanup stops the server on exit)"

# --- JSON report (for gen_section_12_3.py) ----------------------------------
RESULTS_DIR="$REPO_ROOT/results"
mkdir -p "$RESULTS_DIR"
STAMP="$(date -u +%Y%m%d)"
# Extract TTFT (ms) from the test response's elapsed_s.
TTFT_MS="$("$PY" -c "
import json, sys
try:
    r = json.loads(sys.argv[1].strip())
    print(round(r['elapsed_s'] * 1000, 1))
except Exception:
    print('0')
" "$RESP")"
"$PY" - "$RESULTS_DIR/b3_inference_${STAMP}.json" "$VLLM_VERSION" "$STARTUP_S" "$TTFT_MS" <<'EOF'
import json, sys
out_path, vllm_ver, startup, ttft = sys.argv[1:5]
report = {
    "test": "B3 inference setup",
    "vllm_version": vllm_ver,
    "startup_s": int(startup),
    "ttft_ms": float(ttft),
    "rps": None,  # B3 is a setup script, not a benchmark; RPS is measured in B5
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(report, f, indent=2)
    f.write("\n")
print(f"Results saved to: {out_path}")
EOF
