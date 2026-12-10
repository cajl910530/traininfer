package tidal

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const testNamespace = "default"

// newTestReconciler 构造带 fake client 的 Reconciler，注入 policy ConfigMap。
func newTestReconciler(t *testing.T, policyData map[string]string) (*Reconciler, *k8sfake.Clientset) {
	t.Helper()
	objs := []runtime.Object{}
	if policyData != nil {
		objs = append(objs, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: PolicyConfigMapName, Namespace: testNamespace},
			Data:       policyData,
		})
	}
	client := k8sfake.NewSimpleClientset(objs...)
	// 使用 controller 默认水位（0.30/0.75），但设置短冷却便于测试。
	ctl := New(0.30, 0.75, 15*time.Minute, 1*time.Second, 15)
	r := NewReconciler(client, testNamespace, ctl)
	r.logf = func(msg string, kv ...any) {
		t.Logf("log: %s %v", msg, kv)
	}
	return r, client
}

// newTestDeployment 构造带潮汐注解的测试 Deployment。
func newTestDeployment(name string, replicas, readyReplicas int, rps string) *apps.Deployment {
	r := int32(replicas)
	rr := int32(readyReplicas)
	return &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       testNamespace,
			ResourceVersion: "1",
			Annotations:     map[string]string{LoadRPSAnnotation: rps},
		},
		Spec: apps.DeploymentSpec{Replicas: &r},
		Status: apps.DeploymentStatus{
			Replicas:      r,
			ReadyReplicas: rr,
		},
	}
}

// TestReconcileScaleUp 高负载 → scale_up → Deployment replicas 增加。
func TestReconcileScaleUp(t *testing.T) {
	// rpsPerReplica=10, 2 replicas → readyCap=20.
	// 高负载 rps=50 > highWM(0.75)*20=15 → scale_up.
	// need = ceil(50/10) - 2 = 5 - 2 = 3 → target = 2+3 = 5.
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	r, client := newTestReconciler(t, policy)

	dep := newTestDeployment("infer-svc", 2, 2, "50")
	_, err := client.AppsV1().Deployments(testNamespace).Create(context.Background(), dep, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// 手动注入高负载采样到历史窗口（模拟持续高负载）。
	now := time.Now()
	for i := 30; i >= 1; i-- {
		r.history.Append("infer-svc", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 50})
	}

	err = r.reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	got, err := client.AppsV1().Deployments(testNamespace).Get(context.Background(), "infer-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil {
		t.Fatal("spec.replicas is nil")
	}
	// 预期从 2 扩到 5。
	if *got.Spec.Replicas != 5 {
		t.Errorf("expected replicas 5 after scale-up, got %d", *got.Spec.Replicas)
	}
}

// TestReconcileScaleDown 低负载完整窗口 → scale_down → Deployment replicas 减 1。
func TestReconcileScaleDown(t *testing.T) {
	// rpsPerReplica=10, 4 replicas → readyCap=40.
	// 低负载 rps=5 < lowWM(0.30)*40=12 → scale_down (if window complete + spare > 0).
	// minReady=1, resident=0 → spare = 4-1-0 = 3 > 0.
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	r, client := newTestReconciler(t, policy)

	dep := newTestDeployment("infer-svc", 4, 4, "5")
	_, err := client.AppsV1().Deployments(testNamespace).Create(context.Background(), dep, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// 注入完整低负载窗口（>= 0.9*15m = 13.5m，用 16 分钟跨度）。
	now := time.Now()
	for i := 16; i >= 1; i-- {
		r.history.Append("infer-svc", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 5})
	}

	err = r.reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	got, err := client.AppsV1().Deployments(testNamespace).Get(context.Background(), "infer-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil {
		t.Fatal("spec.replicas is nil")
	}
	// 预期从 4 缩到 3。
	if *got.Spec.Replicas != 3 {
		t.Errorf("expected replicas 3 after scale-down, got %d", *got.Spec.Replicas)
	}
}

// TestReconcileNoAction 中等负载 → 不变。
func TestReconcileNoAction(t *testing.T) {
	// rpsPerReplica=10, 2 replicas → readyCap=20.
	// 中等负载 rps=10: 10 < highWM*20=15 (不扩), 10 > lowWM*20=6 (不缩).
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	r, client := newTestReconciler(t, policy)

	dep := newTestDeployment("infer-svc", 2, 2, "10")
	_, err := client.AppsV1().Deployments(testNamespace).Create(context.Background(), dep, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// 注入中等负载采样。
	now := time.Now()
	for i := 16; i >= 1; i-- {
		r.history.Append("infer-svc", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 10})
	}

	err = r.reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	got, err := client.AppsV1().Deployments(testNamespace).Get(context.Background(), "infer-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil {
		t.Fatal("spec.replicas is nil")
	}
	if *got.Spec.Replicas != 2 {
		t.Errorf("expected replicas 2 (no action), got %d", *got.Spec.Replicas)
	}
}

// TestReconcileOptimisticLock 模拟 resourceVersion 冲突 → 重试成功。
func TestReconcileOptimisticLock(t *testing.T) {
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	r, client := newTestReconciler(t, policy)

	dep := newTestDeployment("infer-svc", 2, 2, "50")
	_, err := client.AppsV1().Deployments(testNamespace).Create(context.Background(), dep, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// 注入高负载采样。
	now := time.Now()
	for i := 30; i >= 1; i-- {
		r.history.Append("infer-svc", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 50})
	}

	// 设置 reactor：第一次 Update 返回 conflict，第二次成功。
	var mu sync.Mutex
	updateCount := 0
	depGR := schema.GroupResource{Group: "apps", Resource: "deployments"}
	client.PrependReactor("update", "deployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		updateCount++
		if updateCount == 1 {
			return true, nil, apierrors.NewConflict(depGR, "infer-svc", fmt.Errorf("simulated conflict"))
		}
		return false, nil, nil
	})

	err = r.reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile (should retry on conflict): %v", err)
	}

	mu.Lock()
	count := updateCount
	mu.Unlock()
	if count < 2 {
		t.Errorf("expected at least 2 update attempts (1 conflict + 1 success), got %d", count)
	}

	got, err := client.AppsV1().Deployments(testNamespace).Get(context.Background(), "infer-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil {
		t.Fatal("spec.replicas is nil")
	}
	if *got.Spec.Replicas != 5 {
		t.Errorf("expected replicas 5 after retry, got %d", *got.Spec.Replicas)
	}
}

// TestReconcileFreeze 监控缺失 → freeze → ConfigMap 更新。
func TestReconcileFreeze(t *testing.T) {
	// 使用 MonitoringOK=false 触发 freeze。
	// 通过注入一个特殊逻辑：手动设置 controller 的 Record 为 nil（默认），
	// 然后直接测试 setFreezeGate。
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	r, client := newTestReconciler(t, policy)

	// 直接测试 freeze 门禁。
	err := r.setFreezeGate(context.Background(), true)
	if err != nil {
		t.Fatalf("setFreezeGate: %v", err)
	}

	cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(context.Background(), FreezeConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get freeze configmap: %v", err)
	}
	if cm.Data["status"] != "frozen" {
		t.Errorf("expected status=frozen, got %q", cm.Data["status"])
	}
	if cm.Data["frozenAt"] == "" {
		t.Error("expected frozenAt to be set")
	}

	// 幂等：再次 freeze 不应报错。
	err = r.setFreezeGate(context.Background(), true)
	if err != nil {
		t.Fatalf("setFreezeGate (idempotent): %v", err)
	}

	// 解冻。
	err = r.setFreezeGate(context.Background(), false)
	if err != nil {
		t.Fatalf("setFreezeGate (unfreeze): %v", err)
	}
	cm, err = client.CoreV1().ConfigMaps(testNamespace).Get(context.Background(), FreezeConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if cm.Data["status"] != "open" {
		t.Errorf("expected status=open after unfreeze, got %q", cm.Data["status"])
	}
}

// TestReconcileIdempotent 重启后不重复 scale（当前 replicas 已达目标）。
func TestReconcileIdempotent(t *testing.T) {
	// 场景：上一次 reconcile 已将 replicas 扩到 12。
	// 重启后再次 reconcile，当前 12 replicas 已满足 100 RPS 需求 → 不重复扩。
	// need = ceil(100/10) - 12 = 0 → Evaluate 不产生 scale-up → 幂等。
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	r, client := newTestReconciler(t, policy)

	// 已扩到 12 replicas（模拟上次 reconcile 后的状态）。
	dep := newTestDeployment("infer-svc", 12, 12, "100")
	_, err := client.AppsV1().Deployments(testNamespace).Create(context.Background(), dep, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// 注入高负载采样（100 RPS）。
	now := time.Now()
	for i := 30; i >= 1; i-- {
		r.history.Append("infer-svc", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 100})
	}

	// reconcile：12 replicas → need = ceil(100/10)-12 = 0 → 不扩（幂等）。
	err = r.reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	got, err := client.AppsV1().Deployments(testNamespace).Get(context.Background(), "infer-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil {
		t.Fatal("spec.replicas is nil")
	}
	// 应该保持 12，不再扩。
	if *got.Spec.Replicas != 12 {
		t.Errorf("expected replicas 12 (idempotent, no re-scale), got %d", *got.Spec.Replicas)
	}
}

// TestReconcileSkipsNonTidalDeployment 无潮汐注解的 Deployment 被跳过。
func TestReconcileSkipsNonTidalDeployment(t *testing.T) {
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	}
	r, client := newTestReconciler(t, policy)

	// 无潮汐注解的 Deployment。
	replicas := int32(2)
	dep := &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "non-tidal-svc",
			Namespace:       testNamespace,
			ResourceVersion: "1",
		},
		Spec: apps.DeploymentSpec{Replicas: &replicas},
		Status: apps.DeploymentStatus{
			Replicas:      replicas,
			ReadyReplicas: replicas,
		},
	}
	_, err := client.AppsV1().Deployments(testNamespace).Create(context.Background(), dep, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	err = r.reconcile(context.Background())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	got, err := client.AppsV1().Deployments(testNamespace).Get(context.Background(), "non-tidal-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if *got.Spec.Replicas != 2 {
		t.Errorf("non-tidal deployment should be unchanged, got %d", *got.Spec.Replicas)
	}
}

// TestExecuteScaleUpWritesFreezeGate 回归：过载扩容必须同时冻结 Silver 准入。
//
// Evaluate 的 handleOverload 在**所有**过载分支上置 FreezeSilver=true，语义是
// 「高水位 → 冻结让渡」。但 execute 此前只在 ActionFreeze 分支消费该标志，
// scale-up 路径直接丢弃它：决策日志写着 freezeSilver=true，ConfigMap 却从未
// 被创建，门禁形同虚设。kind e2e 实测复现（controller 决策 scale-up 且
// freezeSilver=true，traininfer-tidal-admission 始终不存在）。
//
// 本测试直接驱动 execute，因此不依赖水位调参即可稳定复现该路径。
func TestExecuteScaleUpWritesFreezeGate(t *testing.T) {
	r, client := newTestReconciler(t, map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	})
	dep := newTestDeployment("tidal-svc", 2, 2, "20")
	if _, err := client.AppsV1().Deployments(testNamespace).Create(
		context.Background(), dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	dec := &Decision{Action: ActionScaleUp, Replicas: 1, FreezeSilver: true}
	if err := r.execute(context.Background(), dep, dec, 20, 10); err != nil {
		t.Fatalf("execute: %v", err)
	}

	cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(
		context.Background(), FreezeConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("freeze gate ConfigMap was not written on scale-up: %v", err)
	}
	if cm.Data["status"] != "frozen" {
		t.Errorf("expected status=frozen, got %q", cm.Data["status"])
	}
	if cm.Data["frozenAt"] == "" {
		t.Error("expected frozenAt to be set")
	}
}

// TestExecuteScaleUpWithoutFreezeGate 反向用例：FreezeSilver=false 时不得
// 创建门禁——否则「扩容即冻结」会污染所有不要求让渡的部署。
func TestExecuteScaleUpWithoutFreezeGate(t *testing.T) {
	r, client := newTestReconciler(t, map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
	})
	dep := newTestDeployment("tidal-svc", 2, 2, "20")
	if _, err := client.AppsV1().Deployments(testNamespace).Create(
		context.Background(), dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	dec := &Decision{Action: ActionScaleUp, Replicas: 1, FreezeSilver: false}
	if err := r.execute(context.Background(), dep, dec, 20, 10); err != nil {
		t.Fatalf("execute: %v", err)
	}

	_, err := client.CoreV1().ConfigMaps(testNamespace).Get(
		context.Background(), FreezeConfigMapName, metav1.GetOptions{})
	if err == nil {
		t.Error("freeze gate must NOT be created when FreezeSilver is false")
	}
}

// TestPolicyOverridesControllerDefaults 回归：策略 ConfigMap 的水位/窗口/冷却
// 必须真正生效。
//
// readPolicy 解析了 highWM / lowWM / lowWindowSec / cooldownSec，但此前只有
// rpsPerReplica 与 minReady 被消费，其余四项解析后直接丢弃——实际生效的永远
// 是 main.go 里 tidal.New(...) 的硬编码默认值。于是策略里的低水位窗口静默失效：
// 把 lowWindowSec 调小毫无作用，缩容仍要求采样覆盖 LowWindow*9/10（默认
// 15m*0.9=13.5m），任何短观测都被判 "low watermark but window incomplete"。
//
// 本测试直接断言覆盖后的字段值，不依赖时序，因此稳定。
func TestPolicyOverridesControllerDefaults(t *testing.T) {
	r, client := newTestReconciler(t, map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.60",
		"lowWM":         "0.20",
		"lowWindowSec":  "30",
		"cooldownSec":   "5",
	})

	policy, err := r.readPolicy(context.Background())
	if err != nil {
		t.Fatalf("readPolicy: %v", err)
	}
	// 确认解析层拿到了值（否则后面的覆盖无从谈起）。
	if policy.HighWM != 0.60 || policy.LowWM != 0.20 {
		t.Fatalf("policy watermarks not parsed: high=%v low=%v", policy.HighWM, policy.LowWM)
	}
	if policy.LowWindowSec != 30 || policy.CooldownSec != 5 {
		t.Fatalf("policy window/cooldown not parsed: lowWindowSec=%v cooldownSec=%v",
			policy.LowWindowSec, policy.CooldownSec)
	}

	// 施加覆盖：走 reconcileDeployment 的真实路径（而非直接调 helper），
	// 否则测试只验证 helper 自身，接错线也发现不了。
	dep := newTestDeployment("tidal-svc", 2, 2, "1")
	if _, err := client.AppsV1().Deployments(testNamespace).Create(
		context.Background(), dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileDeployment(context.Background(), dep, policy, time.Now()); err != nil {
		t.Fatalf("reconcileDeployment: %v", err)
	}

	if r.controller.HighWM != 0.60 {
		t.Errorf("HighWM not applied: got %v want 0.60", r.controller.HighWM)
	}
	if r.controller.LowWM != 0.20 {
		t.Errorf("LowWM not applied: got %v want 0.20", r.controller.LowWM)
	}
	if r.controller.LowWindow != 30*time.Second {
		t.Errorf("LowWindow not applied: got %v want 30s", r.controller.LowWindow)
	}
	if r.controller.Cooldown != 5*time.Second {
		t.Errorf("Cooldown not applied: got %v want 5s", r.controller.Cooldown)
	}

	// 未配置的项不得被清零值（留空 = 沿用构造默认）。
	_ = client
	r2, _ := newTestReconciler(t, map[string]string{"rpsPerReplica": "10"})
	p2, err := r2.readPolicy(context.Background())
	if err != nil {
		t.Fatalf("readPolicy (empty): %v", err)
	}
	applyPolicyToController(r2.controller, p2)
	if r2.controller.LowWindow != 15*time.Minute {
		t.Errorf("unconfigured LowWindow must keep default: got %v want 15m",
			r2.controller.LowWindow)
	}
}

// TestReconcileScaleDownUsesPolicyWindow 回归：策略里的 lowWindowSec 必须真正
// 决定缩容窗口，短窗口下缩容要能在秒级完成。
//
// 这是 kind e2e 缩容断言超时的直接根因。windowComplete 要求
//
//	span >= LowWindow * 9/10
//
// 而 LowWindow 此前恒为构造默认 15m（策略值被解析后丢弃），即需要 13.5 分钟
// 的采样跨度；120 秒的 e2e 窗口内永远不满足，控制器只能正确地判
// "low watermark but window incomplete: hold"。
//
// 已有的 TestReconcileScaleDown 不设置 lowWindowSec，靠注入 16 分钟跨度的采样
// 去满足 15m 默认窗口——它验证的是默认值路径，恰好绕开了本缺陷。本测试用
// 策略给出的 20s 窗口 + 秒级采样，既覆盖 applyPolicyToController 的接线，也
// 复现 e2e 的真实时间尺度。
func TestReconcileScaleDownUsesPolicyWindow(t *testing.T) {
	// 与 kind e2e 的 policy 一致：rpsPerReplica=10, 3 replicas → readyCap=30。
	// 低负载 rps=1 < lowWM(0.30)*30=9 → 低水位。
	// minReady=1, resident=0 → spare = 3-1-0 = 2 > 0。
	policy := map[string]string{
		"rpsPerReplica": "10",
		"minReady":      "1",
		"highWM":        "0.75",
		"lowWM":         "0.30",
		"lowWindowSec":  "20",
		"cooldownSec":   "1",
	}
	r, client := newTestReconciler(t, policy)

	dep := newTestDeployment("infer-svc", 3, 3, "1")
	if _, err := client.AppsV1().Deployments(testNamespace).Create(
		context.Background(), dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	// 注入覆盖 20s 窗口的采样（span 需 >= 0.9*20s = 18s）。用 10 个每 2 秒
	// 的采样（跨度 18s），正是 e2e 里 writer 的采样节奏（WRITER_INTERVAL_S=2）。
	now := time.Now()
	for i := 9; i >= 0; i-- {
		r.history.Append("infer-svc",
			LoadSample{At: now.Add(-time.Duration(i) * 2 * time.Second), EquivRPS: 1})
	}

	if err := r.reconcile(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	got, err := client.AppsV1().Deployments(testNamespace).Get(
		context.Background(), "infer-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Replicas == nil {
		t.Fatal("spec.replicas is nil")
	}
	// 策略窗口已生效 → 3 缩到 2。若 lowWindowSec 仍被丢弃（LowWindow=15m），
	// 这里会停在 3，因为 18s 的跨度远不满足 13.5m。
	if *got.Spec.Replicas != 2 {
		t.Errorf("expected replicas 2 after policy-window scale-down, got %d "+
			"(lowWindowSec likely not applied to LowWindow)", *got.Spec.Replicas)
	}
}

// TestPolicyValidationRejectsBadWatermarks 回归：非法水位不得进入 controller。
//
// applyPolicyToController 让策略水位第一次真正生效，于是两类此前「解析后丢弃、
// 无害」的配置变成了「真的生效、有害」：
//
//   - 倒置 lowWM >= highWM：Evaluate 的 overloaded / underloaded 可能同时成立，
//     同一输入给出互相矛盾的决策（扩缩振荡）。
//   - 越界 highWM=5.0：latestRPS > 5*readyCap 恒假 → 永不扩容，容量静默卡死。
//
// tidal-decision 一直拒绝这两种输入，reconciler 这条路径此前没有。本测试锁定
// 「非法即整份不覆盖、保留构造默认」的行为。
func TestPolicyValidationRejectsBadWatermarks(t *testing.T) {
	cases := []struct {
		name   string
		policy Policy
	}{
		{"inverted low>high", Policy{HighWM: 0.20, LowWM: 0.90}},
		{"equal watermarks", Policy{HighWM: 0.75, LowWM: 0.75}},
		{"high out of range", Policy{HighWM: 5.0, LowWM: 0.30}},
		{"low out of range", Policy{HighWM: 0.75, LowWM: 1.5}},
		{"negative low", Policy{HighWM: 0.75, LowWM: -0.1}},
		{"negative lowWindow", Policy{HighWM: 0.75, LowWM: 0.30, LowWindowSec: -5}},
		{"negative cooldown", Policy{HighWM: 0.75, LowWM: 0.30, CooldownSec: -5}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newTestReconciler(t, nil)
			beforeHigh, beforeLow := r.controller.HighWM, r.controller.LowWM
			beforeWin, beforeCool := r.controller.LowWindow, r.controller.Cooldown

			applyPolicyToController(r.controller, &tc.policy)

			// 非法输入 → 四个字段全部保持构造默认（不得部分生效）。
			if r.controller.HighWM != beforeHigh {
				t.Errorf("HighWM must stay default on invalid policy: got %v want %v",
					r.controller.HighWM, beforeHigh)
			}
			if r.controller.LowWM != beforeLow {
				t.Errorf("LowWM must stay default on invalid policy: got %v want %v",
					r.controller.LowWM, beforeLow)
			}
			if r.controller.LowWindow != beforeWin {
				t.Errorf("LowWindow must stay default on invalid policy: got %v want %v",
					r.controller.LowWindow, beforeWin)
			}
			if r.controller.Cooldown != beforeCool {
				t.Errorf("Cooldown must stay default on invalid policy: got %v want %v",
					r.controller.Cooldown, beforeCool)
			}
		})
	}

	// 正向对照：合法策略必须仍然生效（否则上面的断言可能只是「全都不覆盖」）。
	t.Run("valid policy still applies", func(t *testing.T) {
		r, _ := newTestReconciler(t, nil)
		p := &Policy{HighWM: 0.60, LowWM: 0.20, LowWindowSec: 30, CooldownSec: 5}
		applyPolicyToController(r.controller, p)
		if r.controller.HighWM != 0.60 || r.controller.LowWM != 0.20 {
			t.Errorf("valid watermarks not applied: high=%v low=%v",
				r.controller.HighWM, r.controller.LowWM)
		}
		if r.controller.LowWindow != 30*time.Second || r.controller.Cooldown != 5*time.Second {
			t.Errorf("valid window/cooldown not applied: lowWindow=%v cooldown=%v",
				r.controller.LowWindow, r.controller.Cooldown)
		}
	})
}

// TestReadPolicyReportsParseErrors 回归：ConfigMap 里的非法数值必须报错，
// 而不是静默变成 0 再回退默认。
//
// 此前 ParseFloat/Atoi 的 error 被丢弃："highWM": "abc" 得到 0，经
// 「<=0 视为未配置」回退到默认，运维改了配置却毫无反应且没有任何日志。
func TestReadPolicyReportsParseErrors(t *testing.T) {
	r, _ := newTestReconciler(t, map[string]string{
		"rpsPerReplica": "10",
		"highWM":        "abc", // 非法
		"lowWM":         "0.30",
	})
	_, err := r.readPolicy(context.Background())
	if err == nil {
		t.Fatal("expected error for unparseable highWM, got nil")
	}
	if !strings.Contains(err.Error(), "highWM=abc") {
		t.Errorf("error should name the offending key=value, got: %v", err)
	}

	// 合法配置不得报错（避免把正常路径也变成错误）。
	r2, _ := newTestReconciler(t, map[string]string{
		"rpsPerReplica": "10", "minReady": "1",
		"highWM": "0.75", "lowWM": "0.30",
		"lowWindowSec": "20", "cooldownSec": "1",
	})
	if _, err := r2.readPolicy(context.Background()); err != nil {
		t.Errorf("valid policy must not error: %v", err)
	}
}
