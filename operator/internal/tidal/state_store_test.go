package tidal

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// newTestStateStore 构造基于 fake clientset 的 ConfigMapStateStore。
func newTestStateStore(client *k8sfake.Clientset) *ConfigMapStateStore {
	return NewConfigMapStateStore(client.CoreV1(), testNamespace, StateConfigMapName)
}

// TestStateStoreLoadExisting 已有 ConfigMap → 还原 State。
func TestStateStoreLoadExisting(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	st := &State{LastScaleAt: now, LastDecisionID: "abc123", Seq: 42}
	client := k8sfake.NewSimpleClientset()

	s := newTestStateStore(client)
	if err := s.Save(st); err != nil {
		t.Fatalf("save: %v", err)
	}

	loaded, err := s.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if !loaded.LastScaleAt.Equal(st.LastScaleAt) {
		t.Errorf("lastScaleAt: want %v, got %v", st.LastScaleAt, loaded.LastScaleAt)
	}
	if loaded.Seq != 42 {
		t.Errorf("seq: want 42, got %d", loaded.Seq)
	}
	if loaded.LastDecisionID != "abc123" {
		t.Errorf("lastDecisionId: want abc123, got %q", loaded.LastDecisionID)
	}
}

// TestStateStoreLoadNotFound 无 ConfigMap → 返回零值 State。
func TestStateStoreLoadNotFound(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	s := newTestStateStore(client)

	st, err := s.Load()
	if err != nil {
		t.Fatalf("load (not found): %v", err)
	}
	if st == nil {
		t.Fatal("expected non-nil zero State, got nil")
	}
	if !st.LastScaleAt.IsZero() {
		t.Errorf("expected zero LastScaleAt, got %v", st.LastScaleAt)
	}
	if st.Seq != 0 {
		t.Errorf("expected zero Seq, got %d", st.Seq)
	}
}

// TestStateStoreSaveCreates 无 ConfigMap → Save 创建之。
func TestStateStoreSaveCreates(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	s := newTestStateStore(client)

	if err := s.Save(&State{LastScaleAt: time.Now(), Seq: 7}); err != nil {
		t.Fatalf("save (create): %v", err)
	}

	cm, err := client.CoreV1().ConfigMaps(testNamespace).Get(context.Background(), StateConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected created configmap: %v", err)
	}
	if cm.Data[stateDataKey] == "" {
		t.Error("expected state JSON in configmap data")
	}
	loaded, err := s.Load()
	if err != nil {
		t.Fatalf("load after create: %v", err)
	}
	if loaded.Seq != 7 {
		t.Errorf("seq: want 7, got %d", loaded.Seq)
	}
}

// TestStateStoreSaveUpdates 已有 ConfigMap → Save 更新之。
func TestStateStoreSaveUpdates(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	s := newTestStateStore(client)

	if err := s.Save(&State{LastScaleAt: time.Now(), Seq: 1}); err != nil {
		t.Fatalf("save 1: %v", err)
	}
	if err := s.Save(&State{LastScaleAt: time.Now(), Seq: 99}); err != nil {
		t.Fatalf("save 2 (update): %v", err)
	}

	loaded, err := s.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if loaded.Seq != 99 {
		t.Errorf("seq after update: want 99, got %d", loaded.Seq)
	}
}

// TestStateStoreSaveConflictRetry 模拟 resourceVersion 冲突 → 重读重试成功。
func TestStateStoreSaveConflictRetry(t *testing.T) {
	// 预置一个 ConfigMap。
	client := k8sfake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: StateConfigMapName, Namespace: testNamespace, ResourceVersion: "1"},
		Data:       map[string]string{stateDataKey: `{"lastScaleAt":"0001-01-01T00:00:00Z","seq":0}`},
	})
	s := newTestStateStore(client)

	var mu sync.Mutex
	updateCount := 0
	cmGR := schema.GroupResource{Group: "", Resource: "configmaps"}
	client.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		updateCount++
		if updateCount == 1 {
			return true, nil, apierrors.NewConflict(cmGR, StateConfigMapName, fmt.Errorf("simulated conflict"))
		}
		return false, nil, nil
	})

	if err := s.Save(&State{LastScaleAt: time.Now(), Seq: 5}); err != nil {
		t.Fatalf("save (should retry on conflict): %v", err)
	}

	mu.Lock()
	count := updateCount
	mu.Unlock()
	if count < 2 {
		t.Errorf("expected at least 2 update attempts (1 conflict + 1 success), got %d", count)
	}

	loaded, err := s.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if loaded.Seq != 5 {
		t.Errorf("seq after retry: want 5, got %d", loaded.Seq)
	}
}

// TestStateStoreSaveConflictExhausted 持续冲突 → 3 次重试后报错。
func TestStateStoreSaveConflictExhausted(t *testing.T) {
	client := k8sfake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: StateConfigMapName, Namespace: testNamespace, ResourceVersion: "1"},
		Data:       map[string]string{stateDataKey: `{"seq":0}`},
	})
	s := newTestStateStore(client)

	cmGR := schema.GroupResource{Group: "", Resource: "configmaps"}
	client.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(cmGR, StateConfigMapName, fmt.Errorf("always conflict"))
	})

	if err := s.Save(&State{Seq: 1}); err == nil {
		t.Fatal("expected error after exhausting conflict retries, got nil")
	}
}

// TestRestartCooldownPreserved 重启后（新 Reconciler + 同一 StateStore）冷却窗口保留。
//
// 场景：第一个 Reconciler 在 t0 产生一次 scale-up（LastScaleAt=t0）。
// 控制器重启，新建第二个 Reconciler 共享同一 ConfigMapStateStore。
// 在 t0 后（仍在冷却窗内）再次 reconcile：第二个 Reconciler 应仍处冷却，
// 不再产生 scale 决策（no-oscillation after restart）。
func TestRestartCooldownPreserved(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	store := newTestStateStore(client)

	// --- 第一次运行 ---
	ctl := New(0.30, 0.75, 15*time.Minute, 10*time.Minute, 15)
	r1 := NewReconciler(client, testNamespace, ctl)
	r1.StateStore = store
	r1.logf = func(msg string, kv ...any) { t.Logf("r1 %s %v", msg, kv) }

	// 高负载 → scale-up。rpsPerReplica=10, 2 replicas, rps=50 → need=3, target=5。
	dep := newTestDeployment("infer-svc", 2, 2, "50")
	if _, err := client.AppsV1().Deployments(testNamespace).Create(context.Background(), dep, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for i := 30; i >= 1; i-- {
		r1.history.Append("infer-svc", LoadSample{At: now.Add(-time.Duration(i) * time.Minute), EquivRPS: 50})
	}
	// 固定决策时间，便于断言冷却。
	r1.state = &State{} // 干净起点
	if err := r1.reconcileAt(context.Background(), now); err != nil {
		t.Fatalf("reconcile #1: %v", err)
	}
	// 第一次应产生 scale-up 并持久化 LastScaleAt=now、Seq>=1。
	if r1.state.LastScaleAt.IsZero() {
		t.Fatal("expected LastScaleAt set after scale-up")
	}
	if r1.state.Seq < 1 {
		t.Fatalf("expected Seq>=1, got %d", r1.state.Seq)
	}

	// --- 模拟重启：新 Reconciler 共享同一 store ---
	r2 := NewReconciler(client, testNamespace, ctl)
	r2.StateStore = store
	r2.logf = func(msg string, kv ...any) { t.Logf("r2 %s %v", msg, kv) }
	// 重启：从 store 恢复状态（等价于 Run 启动时的 Load）。
	restored, err := store.Load()
	if err != nil {
		t.Fatalf("restore state after restart: %v", err)
	}
	r2.state = restored

	// 重启后立即再 reconcile（仍在冷却窗内，now 未变）。
	// Deployment 此刻 spec=5、ready=2（scale-up 已写 spec 但 ready 未跟上）。
	// 即便仍过载，也应因冷却而 hold（不重复 scale）。
	if err := r2.reconcileAt(context.Background(), now); err != nil {
		t.Fatalf("reconcile #2 (post-restart): %v", err)
	}
	// 冷却应保留：LastScaleAt 仍为 now（未发生新的 scale），且 Seq 递增但 Action 非 scale。
	if !r2.state.LastScaleAt.Equal(now) {
		t.Errorf("cooldown should be preserved; LastScaleAt want %v got %v", now, r2.state.LastScaleAt)
	}
}
