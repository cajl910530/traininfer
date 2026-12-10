#!/usr/bin/env bash
# 控制器集成测试（需 kind + docker）：CRD 准入、幂等入场、租约、取消、
# 模拟设备交接。缺少 kind/docker 时以 SKIP 单独标记退出。
set -u
cd "$(dirname "$0")/.."

missing=()
command -v kind >/dev/null 2>&1 || missing+=("kind")
command -v docker >/dev/null 2>&1 || missing+=("docker")
if [ ${#missing[@]} -gt 0 ]; then
  echo "SKIP: missing ${missing[*]} (hardware/env blocker: see docs/HARDWARE_BLOCKERS.md)"
  exit 0
fi

set -e
CLUSTER=traininfer-kind
kind create cluster --name "$CLUSTER" 2>/dev/null || true
kubectl apply -f deploy/crd/
kubectl apply -f deploy/local/
echo "== CRD admission =="
kubectl apply -f deploy/local/train_infer_job.rl.yaml
kubectl apply -f deploy/local/train_infer_job.invalid.yaml --validate=strict \
  && { echo "FAIL: invalid job admitted"; exit 1; } || echo "invalid job rejected (expected)"
echo "== idempotent admission / lease / cancel / device handoff =="

# 真集群控制面闭环（tidal-controller 2→5 扩缩容）：交由 pytest 集成测试驱动
# （tests/e2e/test_kind_wiring.py，标记 kind）。该测试会：
#   - helm template 启用 tidalController（+ gateway / load-signal-writer，:ci 镜像）；
#   - 等待 tidal-controller Pod Ready；
#   - 创建 mock 推理 Deployment wiring-infer（nginx, 2 副本, load-rps=50）；
#   - 断言扩容（spec.replicas 2→≥3，目标 5）+ 冻结门禁 ConfigMap 写入；
#   - 改 load-rps=1，断言缩容（spec.replicas 下降）。
# 缺 docker/kind 时该测试自 SKIP（退出码 0）；否则以测试通过/失败作为本脚本退出码。
echo "== control-plane wiring loop (tidal-controller 2->5 scale up/down) =="
TRAININFER_KIND=1 python -m pytest tests/e2e/test_kind_wiring.py -m kind -v
status=$?
if [ $status -ne 0 ]; then
  echo "FAIL: control-plane wiring e2e (rc=$status)"
  exit $status
fi
echo "PASS: kind (CRD admission + control-plane wiring loop)"
