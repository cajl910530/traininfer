package main

// 监控存活探针测试（生产接线验证）。
//
// 此前「metrics 不可达 → 冻结让渡」安全分支只能靠 Reconciler.SetMonitoringOK
// 的测试注入触发；生产 main.go 从未调用 SetMonitoringOK，故该分支在生产里休眠。
// 本测试断言「真正被接线的探针」自身行为正确（生产正是把 probe.isOK 注入
// SetMonitoringOK），即：
//
//   Part 1 — 探针自身：httptest 服务 /metrics（traininfer_gateway_requests_total）
//            在线 → isOK()=true；服务下线 → 超过 maxAge 后 isOK()=false。
//   Part 2 — 全接线 e2e：Reconciler.SetMonitoringOK(probe.isOK)（与生产完全一致的
//            接线），驱动 reconciler 主循环（reconcileAt → reconcileDeployment →
//            execute，走 fake clientset）：
//              探针 UP（/metrics 在线）→ 高负载 Deployment 被 scale-up（扩到 5）；
//              探针 DOWN（服务下线 + 超过 maxAge）→ 同样负载被 Freeze（冻结让渡），
//              replicas 保持 2、Silver 准入门禁冻结。
//
// 复用 internal/tidal load_signal_loop_test.go Part C 的 fake clientset 模式，
// 但这里通过「真实探针 + 导出的 Run」驱动，证明生产所接线的路径端到端成立。

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"traininfer.io/operator/internal/tidal"
)

// probeMetricsServer 启动一个模拟网关 /metrics 的 httptest 服务器：
// traininfer_gateway_requests_total 由一个（随抓取自增的）计数器提供，模拟流量
// 在流动。返回 server 本体（调用方在 Part 2 中 Close 它以模拟网关下线）。
func probeMetricsServer(t *testing.T) *httptest.Server {
	t.Helper()
	var counter int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		_ = atomic.AddInt64(&counter, 1) // 每次抓取 +1，模拟持续流量
		w.Header().Set("Content-Type", "text/plain; version=0.4; charset=utf-8")
		fmt.Fprintf(w, "# HELP traininfer_gateway_requests_total Total inference requests accepted by the gateway.\n")
		fmt.Fprintf(w, "# TYPE traininfer_gateway_requests_total counter\n")
		fmt.Fprintf(w, "traininfer_gateway_requests_total %d\n", atomic.LoadInt64(&counter))
	}))
	return srv
}

// waitFor 轮询 cond 直到为 true 或超时，返回 cond 最终结果（避免依赖固定 sleep
// 带来的 flake）。
func waitFor(t *testing.T, timeout time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// Part 1 — 探针自身状态迁移
//
// TestMonitoringProbeTransitions 验证：服务在线（且计数在流动）→ isOK()=true；
// 服务下线（连接被拒）且超过 maxAge 后 → isOK()=false（fail-closed）。
func TestMonitoringProbeTransitions(t *testing.T) {
	const maxAge = 200 * time.Millisecond

	srv := probeMetricsServer(t)
	probe := newMonitoringProbe(srv.URL, maxAge, 20*time.Millisecond, func(string, ...any) {})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	probe.run(ctx, 10*time.Millisecond)

	// 服务在线（抓取成功）→ 短轮询内 isOK() 应转 true。
	if !waitFor(t, 1500*time.Millisecond, func() bool { return probe.isOK() }) {
		t.Fatalf("probe up: isOK() = false, want true while server serves /metrics")
	}
	t.Logf("Part 1 OK: monitoring up (server serving /metrics) → isOK=true")

	// 下线服务（连接被拒）。此后抓取失败；isOK 在 lastSuccess 超过 maxAge 后转 false。
	srv.Close()
	if !waitFor(t, 2000*time.Millisecond, func() bool { return !probe.isOK() }) {
		t.Fatalf("probe down: isOK() = true, want false after server down + maxAge elapsed")
	}
	t.Logf("Part 1 OK: monitoring down (server closed, maxAge elapsed) → isOK=false")
}

// Part 2 — 全接线 e2e：Reconciler.SetMonitoringOK(probe.isOK)
//
// TestMonitoringProbeWiredEndToEnd 把真实探针接进 Reconciler（与生产 main.go 完全
// 相同的接线：SetMonitoringOK(probe.isOK)），驱动 reconciler 主循环（导出的 Run →
// reconcileAt → reconcileDeployment → execute，走 fake clientset）：
//   - 探针 UP（/metrics 在线）→ 高负载（注解 rps=50）Deployment 被 scale-up（扩到 5）；
//   - 探针 DOWN（服务下线 + 超过 maxAge）→ 同样负载被 Freeze（冻结让渡），
//     replicas 保持 2、Silver 准入门禁冻结。
//
// 说明：reconcileDeployment 内部每轮 Append 一个「当前注解 RPS」采样，故首轮
// reconcile 即以 rps=50 求值——监控可用时触发 scale-up，监控不可用时触发 freeze，
// 正好证明生产所接线的分支端到端成立。
func TestMonitoringProbeWiredEndToEnd(t *testing.T) {
	const maxAge = 200 * time.Millisecond
	const ns = "default"

	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}

	// ---- 探针（两场景共用；场景 A 在线、场景 B 下线）----
	srv := probeMetricsServer(t)
	defer srv.Close()
	probe := newMonitoringProbe(srv.URL, maxAge, 20*time.Millisecond, func(string, ...any) {})
	pctx, pcancel := context.WithCancel(context.Background())
	defer pcancel()
	probe.run(pctx, 10*time.Millisecond)

	build := func(depName string) (*tidal.Reconciler, *k8sfake.Clientset) {
		objs := []runtime.Object{
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: tidal.PolicyConfigMapName, Namespace: ns},
				Data:       policy,
			},
			&apps.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:            depName,
					Namespace:       ns,
					ResourceVersion: "1",
					Annotations:     map[string]string{tidal.LoadRPSAnnotation: "50"},
				},
				Spec:   apps.DeploymentSpec{Replicas: int32Ptr(2)},
				Status: apps.DeploymentStatus{Replicas: 2, ReadyReplicas: 2},
			},
		}
		client := k8sfake.NewSimpleClientset(objs...)
		ctl := tidal.New(0.30, 0.75, 15*time.Minute, 1*time.Second, 15)
		r := tidal.NewReconciler(client, ns, ctl)
		// 关键：注入真实探针（生产同款接线），而非直接 false/true。
		r.SetMonitoringOK(probe.isOK)
		return r, client
	}

	// ---- 场景 A：探针 UP → scale-up 到 5 ----
	if !waitFor(t, 1500*time.Millisecond, func() bool { return probe.isOK() }) {
		t.Fatalf("probe did not come up before wiring the reconciler")
	}

	r1, c1 := build("infer-wired-up")
	var captured *tidal.Decision
	r1.SetDecisionHook(func(d *tidal.Decision) { captured = d })
	runCtx, runCancel := context.WithCancel(context.Background())
	defer runCancel()
	go func() { _ = r1.Run(runCtx, 30*time.Millisecond) }()
	scaled := waitFor(t, 3000*time.Millisecond, func() bool {
		got, err := c1.AppsV1().Deployments(ns).Get(context.Background(), "infer-wired-up", metav1.GetOptions{})
		return err == nil && got.Spec.Replicas != nil && *got.Spec.Replicas == 5
	})
	if !scaled {
		t.Fatalf("probe up → expected scale-up to 5; last decision=%+v", captured)
	}
	if captured != nil && captured.Action != tidal.ActionScaleUp {
		t.Fatalf("probe up → expected ActionScaleUp, got %q (reason=%q)", captured.Action, captured.Reason)
	}
	gotA, _ := c1.AppsV1().Deployments(ns).Get(context.Background(), "infer-wired-up", metav1.GetOptions{})
	if gotA.Spec.Replicas == nil || *gotA.Spec.Replicas != 5 {
		t.Fatalf("probe up → expected scale to 5, got %v", gotA.Spec.Replicas)
	}
	t.Logf("Part 2 OK: probe UP → action=%q, scaled to %d", captured.Action, *gotA.Spec.Replicas)

	// ---- 场景 B：探针 DOWN → Freeze（冻结让渡）----
	srv.Close() // 下线服务
	if !waitFor(t, 2000*time.Millisecond, func() bool { return !probe.isOK() }) {
		t.Fatalf("probe did not go down after server closed + maxAge elapsed")
	}

	r2, c2 := build("infer-wired-down")
	var capturedB *tidal.Decision
	r2.SetDecisionHook(func(d *tidal.Decision) { capturedB = d })
	runCtx2, runCancel2 := context.WithCancel(context.Background())
	defer runCancel2()
	go func() { _ = r2.Run(runCtx2, 30*time.Millisecond) }()
	frozen := waitFor(t, 3000*time.Millisecond, func() bool {
		cm, err := c2.CoreV1().ConfigMaps(ns).Get(context.Background(), tidal.FreezeConfigMapName, metav1.GetOptions{})
		return err == nil && cm.Data["status"] == "frozen"
	})
	if !frozen {
		t.Fatalf("probe down → expected freeze gate frozen; last decision=%+v", capturedB)
	}
	if capturedB != nil && (capturedB.Action != tidal.ActionFreeze || !capturedB.FreezeSilver) {
		t.Fatalf("probe down → expected ActionFreeze+FreezeSilver, got action=%q freezeSilver=%v",
			capturedB.Action, capturedB.FreezeSilver)
	}
	gotB, _ := c2.AppsV1().Deployments(ns).Get(context.Background(), "infer-wired-down", metav1.GetOptions{})
	if gotB.Spec.Replicas == nil || *gotB.Spec.Replicas != 2 {
		t.Fatalf("probe down → replicas must stay 2 (no scale-up), got %v", gotB.Spec.Replicas)
	}
	cm, _ := c2.CoreV1().ConfigMaps(ns).Get(context.Background(), tidal.FreezeConfigMapName, metav1.GetOptions{})
	t.Logf("Part 2 OK: probe DOWN → action=%q, replicas unchanged (2), freeze gate=%q",
		capturedB.Action, cm.Data["status"])
}

// int32Ptr 返回指向给定 int32 的指针（测试辅助）。
func int32Ptr(v int32) *int32 { return &v }
