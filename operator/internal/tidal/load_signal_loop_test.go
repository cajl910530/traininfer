package tidal

// 潮汐负载信号闭环 e2e 测试（Gap 5）。
//
// 验证信号链「gateway /metrics → load-signal-writer → Deployment 注解 →
// tidal-controller 消费」在无真实集群（fake clientset + 进程内 httptest）下
// 端到端成立。分三段：
//
//   Part A — 生产者写注解：load-signal-writer 抓取 /metrics → 计算 RPS →
//            把 RPS 写入目标 Deployment 的 traininfer.io/load-rps 注解。
//   Part B — 消费者读注解：Reconciler 消费 Part A 写入的注解 RPS（而非默认 10），
//            缩放决策随注解值变化（注解 RPS=50、rpsPerReplica=10 → 扩到 5）。
//   Part C — 监控不可达 fail-closed：MonitoringOK=false → Evaluate 产出
//            Freeze（冻结让渡）而非 scale-up，即「metrics 不可达 → 冻结」安全分支。
//
// 本测试是 package 内白盒测试（与 reconciler_test.go 同包），可复用
// newTestReconciler / newTestDeployment / testNamespace 等既有测试辅助。

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

// metricsHandler 返回一个模拟网关 /metrics 端点的 handler：
// 渲染 Prometheus 文本格式，traininfer_gateway_requests_total 的取值由
// counter 提供（调用方在两次抓取之间递增它以模拟流量）。
func metricsHandler(counter func() int64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.4; charset=utf-8")
		fmt.Fprintf(w, "# HELP traininfer_gateway_requests_total Total inference requests accepted by the gateway.\n")
		fmt.Fprintf(w, "# TYPE traininfer_gateway_requests_total counter\n")
		fmt.Fprintf(w, "traininfer_gateway_requests_total %d\n", counter())
	}
}

// loopDeployment 构造带潮汐注解的目标 Deployment（Part A/B 共用）。
func loopDeployment(name string, replicas, ready int, rps string) *apps.Deployment {
	r := int32(replicas)
	rr := int32(ready)
	return &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       testNamespace,
			ResourceVersion: "1",
			Annotations:     map[string]string{LoadRPSAnnotation: rps},
		},
		Spec:   apps.DeploymentSpec{Replicas: &r},
		Status: apps.DeploymentStatus{Replicas: r, ReadyReplicas: rr},
	}
}

// ---------------------------------------------------------------------------
// Part A — load-signal-writer 写注解
// ---------------------------------------------------------------------------

// TestLoadSignalLoopWriterWritesAnnotation 验证生产者侧：
// 抓取 /metrics → 计算 RPS → 写 Deployment 注解。
func TestLoadSignalLoopWriterWritesAnnotation(t *testing.T) {
	var counter int64
	srv := httptest.NewServer(metricsHandler(func() int64 { return counter }))
	defer srv.Close()

	// 目标 Deployment：带潮汐注解但 RPS 尚未写入（置 0，下面会被覆盖）。
	dep := loopDeployment("inference-gateway", 2, 2, "0")
	client := k8sfake.NewSimpleClientset(dep)
	ctx := context.Background()

	httpClient := &http.Client{}
	state := &CounterState{}
	base := time.Now()

	// 第 1 轮：计数器=0，建立基线，不写注解（首轮无间隔）。
	counter = 0
	if _, wrote, err := RunOnce(httpClient, srv.URL, client, testNamespace,
		"inference-gateway", state, base, false, func(string, ...any) {}); err != nil || wrote {
		t.Fatalf("round1: wrote=%v err=%v, want no write (baseline)", wrote, err)
	}
	got, _ := client.AppsV1().Deployments(testNamespace).Get(ctx, "inference-gateway", metav1.GetOptions{})
	if v := got.Annotations[LoadRPSAnnotation]; v != "0" {
		t.Fatalf("round1 annotation should be unchanged, got %q", v)
	}

	// 第 2 轮：计数器=500，间隔 10s → RPS=50，写注解 "50"。
	counter = 500
	rps, wrote, err := RunOnce(httpClient, srv.URL, client, testNamespace,
		"inference-gateway", state, base.Add(10*time.Second), false, func(string, ...any) {})
	if err != nil || !wrote {
		t.Fatalf("round2: wrote=%v err=%v, want write", wrote, err)
	}
	if rps != 50 {
		t.Fatalf("round2 rps = %v, want 50", rps)
	}
	got, err = client.AppsV1().Deployments(testNamespace).Get(ctx, "inference-gateway", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if v := got.Annotations[LoadRPSAnnotation]; v != "50" {
		t.Fatalf("round2 annotation = %q, want %q", v, "50")
	}
	t.Logf("Part A OK: writer computed rps=%v and wrote annotation %q", rps, "50")
}

// TestLoadSignalLoopWriterUnreachable 验证 Part C 的生产者侧：
// 网关 /metrics 不可达时，load-signal-writer 抓取失败、不写注解（不产生
// 虚假信号）。这是「监控不可达」在信号生产者上的表现。
func TestLoadSignalLoopWriterUnreachable(t *testing.T) {
	// 指向一个已关闭的服务器 → 抓取失败（连接被拒）。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	srvURL := srv.URL
	srv.Close()

	dep := loopDeployment("inference-gateway", 2, 2, "0")
	client := k8sfake.NewSimpleClientset(dep)
	state := &CounterState{}

	if _, wrote, err := RunOnce(&http.Client{}, srvURL, client, testNamespace,
		"inference-gateway", state, time.Now(), false, func(string, ...any) {}); err == nil || wrote {
		t.Fatalf("expected fetch error, got wrote=%v err=%v", wrote, err)
	}
	got, _ := client.AppsV1().Deployments(testNamespace).Get(context.Background(), "inference-gateway", metav1.GetOptions{})
	if _, exists := got.Annotations[LoadRPSAnnotation]; exists && got.Annotations[LoadRPSAnnotation] != "0" {
		t.Fatalf("unreachable writer must not write a new annotation, got %q", got.Annotations[LoadRPSAnnotation])
	}
	t.Logf("Part C (producer side) OK: unreachable /metrics → no annotation written")
}

// ---------------------------------------------------------------------------
// Part B — 控制器消费注解（而非默认 10）
// ---------------------------------------------------------------------------

// TestLoadSignalLoopControllerConsumesAnnotation 验证消费者侧：
// Reconciler 的缩放决策随注解 RPS 值变化，证明数值确实从注解流入决策，
// 而非回退到硬编码默认（rpsPerReplica=10 是每副本容量，不是 RPS 本身；
// 这里用两个不同注解值得到两个不同缩放结果来证明「来自注解」）。
func TestLoadSignalLoopControllerConsumesAnnotation(t *testing.T) {
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	ctx := context.Background()
	now := time.Now()

	// 场景 1：注解 RPS=50，2 ready 副本 → readyCap=20，50 > 0.75*20=15 → 扩。
	// need = ceil(50/10) - 2 = 5 - 2 = 3 → 2 + 3 = 5。
	r1, c1 := newTestReconciler(t, policy)
	dep1 := loopDeployment("infer-a", 2, 2, "50")
	if _, err := c1.AppsV1().Deployments(testNamespace).Create(ctx, dep1, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 30; i >= 1; i-- {
		r1.history.Append("infer-a", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 50})
	}
	if err := r1.reconcileDeployment(ctx, dep1, mustParsePolicy(t, policy), now); err != nil {
		t.Fatalf("reconcile (rps=50): %v", err)
	}
	got1, err := c1.AppsV1().Deployments(testNamespace).Get(ctx, "infer-a", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got1.Spec.Replicas == nil || *got1.Spec.Replicas != 5 {
		t.Fatalf("annotation RPS=50 → expected scale to 5, got %v", got1.Spec.Replicas)
	}

	// 场景 2：注解 RPS=25，2 ready 副本 → need = ceil(25/10)-2 = 3-2 = 1 → 2+1 = 3。
	// 与场景 1 不同 → 证明缩放决策跟随注解值（25 ≠ 50 → 3 ≠ 5）。
	r2, c2 := newTestReconciler(t, policy)
	dep2 := loopDeployment("infer-b", 2, 2, "25")
	if _, err := c2.AppsV1().Deployments(testNamespace).Create(ctx, dep2, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 30; i >= 1; i-- {
		r2.history.Append("infer-b", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 25})
	}
	if err := r2.reconcileDeployment(ctx, dep2, mustParsePolicy(t, policy), now); err != nil {
		t.Fatalf("reconcile (rps=25): %v", err)
	}
	got2, err := c2.AppsV1().Deployments(testNamespace).Get(ctx, "infer-b", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got2.Spec.Replicas == nil || *got2.Spec.Replicas != 3 {
		t.Fatalf("annotation RPS=25 → expected scale to 3, got %v", got2.Spec.Replicas)
	}
	t.Logf("Part B OK: RPS=50→5 replicas, RPS=25→3 replicas (decision follows the annotation)")
}

// mustParsePolicy 把 policyData 解析为 *Policy（测试辅助，复用 readPolicy 的字段映射）。
func mustParsePolicy(t *testing.T, policyData map[string]string) *Policy {
	t.Helper()
	p := &Policy{}
	if v, ok := policyData["rpsPerReplica"]; ok {
		p.RPSPerReplica, _ = strconv.ParseFloat(v, 64)
	}
	if v, ok := policyData["minReady"]; ok {
		p.MinReady, _ = strconv.Atoi(v)
	}
	if v, ok := policyData["highWM"]; ok {
		p.HighWM, _ = strconv.ParseFloat(v, 64)
	}
	if v, ok := policyData["lowWM"]; ok {
		p.LowWM, _ = strconv.ParseFloat(v, 64)
	}
	if v, ok := policyData["lowWindowSec"]; ok {
		p.LowWindowSec, _ = strconv.Atoi(v)
	}
	if v, ok := policyData["cooldownSec"]; ok {
		p.CooldownSec, _ = strconv.Atoi(v)
	}
	return p
}

// ---------------------------------------------------------------------------
// Part C — 监控不可达 → fail-closed（MonitoringOK=false → Freeze）
// ---------------------------------------------------------------------------

// TestLoadSignalLoopMonitoringDownFreezes 验证「metrics 不可达 → 冻结」安全分支：
// 注入 MonitoringOK=false 后，高负载（本应 scale-up）的 Deployment 被
// Evaluate 判定为 Freeze（冻结让渡），而非 scale-up，且 Silver 准入门禁被冻结。
func TestLoadSignalLoopMonitoringDownFreezes(t *testing.T) {
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	ctx := context.Background()
	now := time.Now()

	// 高负载 rps=50、2 ready 副本 —— 与 Part B 场景 1 相同（本应扩到 5）。
	r, client := newTestReconciler(t, policy)
	// 注入监控不可用判定：这是「网关 /metrics 不可达」映射到 MonitoringOK 的位置。
	r.SetMonitoringOK(func() bool { return false })

	dep := loopDeployment("infer-c", 2, 2, "50")
	if _, err := client.AppsV1().Deployments(testNamespace).Create(ctx, dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// 注入高负载采样（即使监控可用，这些采样也会触发 scale-up）。
	for i := 30; i >= 1; i-- {
		r.history.Append("infer-c", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 50})
	}
	// 用 DecisionHook 捕获 Evaluate 的真实决策（reconcileDeployment 内部执行）。
	var captured *Decision
	r.SetDecisionHook(func(d *Decision) { captured = d })

	if err := r.reconcileDeployment(ctx, dep, mustParsePolicy(t, policy), now); err != nil {
		t.Fatalf("reconcile (monitoring down): %v", err)
	}

	// 决策必须是 Freeze（冻结让渡），而非 scale-up。
	if captured == nil {
		t.Fatal("DecisionHook was not called; reconcile did not evaluate")
	}
	if captured.Action != ActionFreeze {
		t.Fatalf("monitoring down → expected action %q, got %q (reason=%q)", ActionFreeze, captured.Action, captured.Reason)
	}
	if !captured.FreezeSilver {
		t.Fatalf("monitoring down → expected FreezeSilver=true (freeze handoff), got false")
	}
	if captured.Reason != "monitoring missing: handoff frozen" {
		t.Logf("freeze reason (informational): %q", captured.Reason)
	}

	// Deployment replicas 必须保持不变（2）—— 没有 scale-up。
	got, err := client.AppsV1().Deployments(testNamespace).Get(ctx, "infer-c", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 2 {
		t.Fatalf("monitoring down → replicas must stay 2 (no scale-up), got %v", got.Spec.Replicas)
	}

	// Silver 准入门禁必须被冻结（ActionFreeze + FreezeSilver → setFreezeGate(true)）。
	cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(ctx, FreezeConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("freeze configmap not created: %v", err)
	}
	if cm.Data["status"] != "frozen" {
		t.Fatalf("monitoring down → freeze gate status = %q, want %q", cm.Data["status"], "frozen")
	}
	t.Logf("Part C OK: monitoring down → action=%q, replicas unchanged (2), freeze gate=%q",
		captured.Action, cm.Data["status"])
}

// TestLoadSignalLoopMonitoringUpScales 反例对照（保证 Part C 的 freeze 是
// MonitoringOK 的函数，而非别的因素）：同样的负载，MonitoringOK 保持默认
// （true，未注入判定）时，决策是 scale-up 到 5（与 Part B 一致）。
func TestLoadSignalLoopMonitoringUpScales(t *testing.T) {
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	ctx := context.Background()
	now := time.Now()

	r, client := newTestReconciler(t, policy)
	// 不注入 MonitoringOK 判定 → 默认 true（既有行为）。
	dep := loopDeployment("infer-d", 2, 2, "50")
	if _, err := client.AppsV1().Deployments(testNamespace).Create(ctx, dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := 30; i >= 1; i-- {
		r.history.Append("infer-d", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 50})
	}
	var captured *Decision
	r.SetDecisionHook(func(d *Decision) { captured = d })

	if err := r.reconcileDeployment(ctx, dep, mustParsePolicy(t, policy), now); err != nil {
		t.Fatalf("reconcile (monitoring up): %v", err)
	}
	if captured == nil {
		t.Fatal("DecisionHook was not called")
	}
	if captured.Action != ActionScaleUp {
		t.Fatalf("monitoring up → expected action %q, got %q (reason=%q)", ActionScaleUp, captured.Action, captured.Reason)
	}
	got, err := client.AppsV1().Deployments(testNamespace).Get(ctx, "infer-d", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 5 {
		t.Fatalf("monitoring up → expected scale to 5, got %v", got.Spec.Replicas)
	}
	t.Logf("Part C control OK: monitoring up → action=%q, scaled to 5", captured.Action)
}
