#!/usr/bin/env bash
# 单卡 GPU 冒烟（规格 9 节）：两个入口均要求版本递增与每轮逐张量交接校验，
# GPU 入口需报告实测峰值。无 CUDA 环境以 SKIP 单独标记退出。
set -u
cd "$(dirname "$0")/.."

if ! python -c "import torch; exit(0 if torch.cuda.is_available() else 1)" 2>/dev/null; then
  echo "SKIP: no CUDA device in this environment (hardware blocker: see docs/HARDWARE_BLOCKERS.md)"
  exit 0
fi

set -e
echo "== GPU smoke: baseline prototype =="
python scripts/single_gpu_loop.py --device cuda --steps 5
echo "== GPU smoke: contract loop (run_loop) =="
python -m worker.run_loop --device cuda --steps 5 --store-dir tmp/ckpt-gpu
echo "PASS: gpu-single"
