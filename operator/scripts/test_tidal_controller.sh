#!/usr/bin/env bash
# 潮汐控制器 Kind 集群验证脚本。
# 验证：scale-up 执行 → 重启幂等 → 无重复 scale。
set -euo pipefail

KCTX=${KCTX:-kind-traininfer}
NS=${NS:-default}
DEPLOY=infer-tidal-test
KUBECTL="kubectl --context $KCTX"
KUBECONFIG_FILE=${KUBECONFIG:-$HOME/.kube/config}

# 清理函数
cleanup() {
  echo "=== 清理测试资源 ==="
  $KUBECTL -n "$NS" delete deployment "$DEPLOY" --ignore-not-found 2>/dev/null || true
  $KUBECTL -n "$NS" delete configmap traininfer-tidal-policy --ignore-not-found 2>/dev/null || true
  $KUBECTL -n "$NS" delete configmap traininfer-tidal-admission --ignore-not-found 2>/dev/null || true
}
trap cleanup EXIT

cd "$(dirname "$0")/.."
echo "=== 步骤 0: 构建 tidal-controller ==="
GOTOOLCHAIN=local go build -o /tmp/tidal-controller ./cmd/tidal-controller
echo "构建完成: /tmp/tidal-controller"

echo "=== 步骤 1: 创建测试 Deployment (nginx, 2 replicas) ==="
$KUBECTL -n "$NS" delete deployment "$DEPLOY" --ignore-not-found 2>/dev/null || true
sleep 2
$KUBECTL -n "$NS" apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: $DEPLOY
  namespace: $NS
  labels:
    app: $DEPLOY
spec:
  replicas: 2
  selector:
    matchLabels:
      app: $DEPLOY
  template:
    metadata:
      labels:
        app: $DEPLOY
    spec:
      containers:
      - name: nginx
        image: nginx:alpine
EOF
$KUBECTL -n "$NS" wait --for=condition=Available deployment/"$DEPLOY" --timeout=120s
echo "Deployment ready: $($KUBECTL -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.status.readyReplicas}')/2"

echo "=== 步骤 2: 创建 TidalPolicy ConfigMap ==="
$KUBECTL -n "$NS" delete configmap traininfer-tidal-policy --ignore-not-found 2>/dev/null || true
$KUBECTL -n "$NS" create configmap traininfer-tidal-policy \
  --from-literal=rpsPerReplica=10 \
  --from-literal=minReady=1 \
  --from-literal=highWM=0.75 \
  --from-literal=lowWM=0.30
echo "Policy ConfigMap 创建完成"

echo "=== 步骤 3: 设置高负载 annotation (RPS=50) ==="
# 高负载：50 RPS > highWM(0.75) * 2 replicas * 10 RPS/replica = 15
# 预期 scale-up: need = ceil(50/10) - 2 = 3 → target = 5
$KUBECTL -n "$NS" annotate deployment "$DEPLOY" "traininfer.io/load-rps=50" --overwrite
echo "负载 annotation 设置完成"

echo "=== 步骤 4: dry-run 验证决策逻辑 ==="
timeout 8 /tmp/tidal-controller --namespace "$NS" --interval 2s --dry-run \
  --kubeconfig "$KUBECONFIG_FILE" 2>&1 | tee /tmp/tidal-dryrun.log || true
echo "--- dry-run 日志 ---"
cat /tmp/tidal-dryrun.log
if grep -q '"action":"scale-up"' /tmp/tidal-dryrun.log 2>/dev/null; then
  echo "PASS: dry-run 检测到 scale-up 决策"
else
  echo "WARN: dry-run 未检测到 scale-up 决策（负载窗口可能未满足）"
fi

echo "=== 步骤 5: 启动真实控制器，验证 scale-up ==="
echo "当前 replicas: $($KUBECTL -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.spec.replicas}')"

/tmp/tidal-controller --namespace "$NS" --interval 2s \
  --kubeconfig "$KUBECONFIG_FILE" > /tmp/tidal-run1.log 2>&1 &
CONTROLLER_PID=$!

echo "等待 scale-up 发生 (最多 30s)..."
SCALE_OK=false
for i in $(seq 1 15); do
  sleep 2
  REPLICAS=$($KUBECTL -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo "0")
  if [ "$REPLICAS" -ge 5 ] 2>/dev/null; then
    echo "PASS: scale-up 成功 (replicas=$REPLICAS, 约 $((i*2))s)"
    SCALE_OK=true
    break
  fi
done

if [ "$SCALE_OK" = false ]; then
  REPLICAS=$($KUBECTL -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo "0")
  echo "FAIL: 30 秒内未发生 scale-up (replicas=$REPLICAS)"
  kill $CONTROLLER_PID 2>/dev/null || true
  echo "--- 控制器日志 ---"
  cat /tmp/tidal-run1.log
  exit 1
fi

# 等待 Pod 就绪
echo "等待 Pod 就绪..."
$KUBECTL -n "$NS" wait --for=condition=Available deployment/"$DEPLOY" --timeout=120s 2>/dev/null || true
sleep 5
REPLICAS=$($KUBECTL -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.spec.replicas}')
READY=$($KUBECTL -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo "0")
echo "当前状态: replicas=$REPLICAS ready=$READY"

echo "=== 步骤 6: 停止并重启控制器 (验证幂等) ==="
kill $CONTROLLER_PID 2>/dev/null || true
wait $CONTROLLER_PID 2>/dev/null || true
sleep 1

REPLICAS_BEFORE=$($KUBECTL -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.spec.replicas}')
echo "重启前 replicas: $REPLICAS_BEFORE"

/tmp/tidal-controller --namespace "$NS" --interval 2s \
  --kubeconfig "$KUBECONFIG_FILE" > /tmp/tidal-run2.log 2>&1 &
CONTROLLER_PID2=$!

echo "等待重启后的控制器执行 (10s)..."
sleep 10
kill $CONTROLLER_PID2 2>/dev/null || true
wait $CONTROLLER_PID2 2>/dev/null || true

REPLICAS_AFTER=$($KUBECTL -n "$NS" get deploy "$DEPLOY" -o jsonpath='{.spec.replicas}')
echo "重启后 replicas: $REPLICAS_AFTER"

IDEMPOTENT_OK=false
if [ "$REPLICAS_BEFORE" -eq "$REPLICAS_AFTER" ] 2>/dev/null; then
  echo "PASS: 幂等验证通过 (replicas 未变化: $REPLICAS_BEFORE)"
  IDEMPOTENT_OK=true
else
  echo "FAIL: 幂等验证失败 (replicas 变化: $REPLICAS_BEFORE → $REPLICAS_AFTER)"
fi

echo ""
echo "=== 验证结果摘要 ==="
echo "scale-up: $([ "$SCALE_OK" = true ] && echo PASS || echo FAIL) (2 → $REPLICAS)"
echo "幂等:     $([ "$IDEMPOTENT_OK" = true ] && echo PASS || echo FAIL) ($REPLICAS_BEFORE → $REPLICAS_AFTER)"
echo ""
echo "=== 控制器日志 (运行 1) ==="
cat /tmp/tidal-run1.log
echo ""
echo "=== 控制器日志 (运行 2) ==="
cat /tmp/tidal-run2.log
echo ""

if [ "$SCALE_OK" = true ] && [ "$IDEMPOTENT_OK" = true ]; then
  echo "ALL TESTS PASSED"
else
  echo "SOME TESTS FAILED"
  exit 1
fi
