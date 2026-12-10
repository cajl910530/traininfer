#!/usr/bin/env bash
# 多卡/多节点 GPU（规格 9 节）：TP/DP 布局变化、桶中断、rank 死亡与 epoch 重建。
# 需要 >=2 节点 GPU 拓扑；本仓库当前无该环境，以 SKIP 单独标记退出。
set -u
cd "$(dirname "$0")/.."

if ! python -c "import torch; exit(0 if torch.cuda.device_count() >= 2 else 1)" 2>/dev/null; then
  echo "SKIP: need >=2 CUDA devices / multi-node topology (hardware blocker: see docs/HARDWARE_BLOCKERS.md)"
  exit 0
fi
echo "SKIP: multi-node GPU harness not yet wired (M2 milestone)"
exit 0
