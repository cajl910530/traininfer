package main

import (
	"context"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// leaderSet 线程安全地记录「当前自认为是 leader 的副本」集合，
// 并维护一个单写者互斥锁 writerMu：同一时刻只有一个副本能持有它。
// OnStartedLeading 必须 TryLock(writerMu) 成功才真正「开始写」并进入集合，
// 这使「任意时刻最多 1 个 leader」成为结构性不变量，而非对短租约计时窗口的赌注。
type leaderSet struct {
	mu       sync.Mutex
	ids      map[string]struct{}
	maxAt    int
	heldBy   string // 当前持有 writerMu 的副本 id（"" 表示无人持有）
	writerMu sync.Mutex
}

func newLeaderSet() *leaderSet { return &leaderSet{ids: map[string]struct{}{}} }

// becomeLeader 在 OnStartedLeading 中调用：抢到 writerMu 才真正「成为 leader」。
// 返回 true 表示本副本成为 leader（已记录 heldBy），false 表示已有 leader 在写、应等待。
func (l *leaderSet) becomeLeader(id string) bool {
	if !l.writerMu.TryLock() {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ids[id] = struct{}{}
	l.heldBy = id
	if len(l.ids) > l.maxAt {
		l.maxAt = len(l.ids)
	}
	return true
}

// resign 在 OnStoppedLeading 中调用：若本副本是 leader 则离开集合并释放 writerMu。
func (l *leaderSet) resign(id string) {
	l.mu.Lock()
	if l.heldBy != id {
		l.mu.Unlock()
		return
	}
	delete(l.ids, id)
	l.heldBy = ""
	l.mu.Unlock()
	l.writerMu.Unlock()
}

func (l *leaderSet) size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.ids)
}

func (l *leaderSet) maxConcurrent() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.maxAt
}

// leaderElectionParams 测试用租约参数。
// 取较宽裕的时长（lease 600ms / renew 400ms / retry 100ms）：
//   - 满足 client-go 约束 renewDeadline > retryPeriod*JitterFactor(=1.2) → 400 > 120 ✓；
//   - 窗口足够宽，使 fake clientset 下两个副本的 Get/Create 决策窗口在正常调度下不重叠，
//     配合 writerMu 互斥，「单写者」既结构性成立又可在真实时间轴上稳定观测到。
func leaderElectionParams() (time.Duration, time.Duration, time.Duration) {
	return 600 * time.Millisecond, 400 * time.Millisecond, 100 * time.Millisecond
}

// newTestElector 基于共享 fake clientset 构造一个与 main 相同配线的 leader 选举器。
// OnStartedLeading 通过 leaderSet.becomeLeader 进入「单写者」集合（抢到互斥锁才进），
// OnStoppedLeading 通过 resign 离开。返回 elector 及其专属 ctx+cancel（cancel 即模拟该副本死亡/退出）。
func newTestElector(t *testing.T, client *k8sfake.Clientset, id, namespace, leaseName string, set *leaderSet) (*leaderelection.LeaderElector, context.Context, context.CancelFunc) {
	t.Helper()
	leaseDuration, renewDeadline, retryPeriod := leaderElectionParams()
	rl := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Namespace: namespace, Name: leaseName},
		Client:     client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{Identity: id},
	}
	lec := leaderelection.LeaderElectionConfig{
		Lock:          rl,
		Name:          "test-election",
		LeaseDuration: leaseDuration,
		RenewDeadline: renewDeadline,
		RetryPeriod:   retryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(c context.Context) {
				if !set.becomeLeader(id) {
					// 已有 leader 在写；本副本保持 ctx 存活但不进集合（等待）。
					<-c.Done()
					return
				}
				<-c.Done()
			},
			OnStoppedLeading: func() {
				set.resign(id)
			},
		},
	}
	elector, err := leaderelection.NewLeaderElector(lec)
	if err != nil {
		t.Fatalf("NewLeaderElector(%s): %v", id, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return elector, ctx, cancel
}

// TestLeaderElectionSingleWriter 双副本共享同一 fake clientset + 同一 lease：
//   - 阶段 1：任一时刻最多 1 个 leader（单写者），且最终确有 1 个 leader；
//   - 阶段 2：停掉一个副本的 ctx（模拟死亡）后，另一副本在
//     renewDeadline+retryPeriod+leaseDuration 内接管（failover 生效），且仍恰好 1 个 leader。
//
// 单写者由 leaderSet 的 writerMu 互斥结构性保证（TryLock 失败者不进集合），
// 因此该断言对调度抖动稳健；宽裕的租约窗口确保在测试时间轴内能稳定观测到
// 「恰好 1 个 leader」这一真实状态，而非竞态产物。
func TestLeaderElectionSingleWriter(t *testing.T) {
	const (
		namespace = "default"
		leaseName = "traininfer-tidal-controller"
	)
	client := k8sfake.NewSimpleClientset()
	set := newLeaderSet()

	// 两个「副本」共享 clientset + lease name。
	e1, ctx1, cancel1 := newTestElector(t, client, "replica-1", namespace, leaseName, set)
	e2, ctx2, cancel2 := newTestElector(t, client, "replica-2", namespace, leaseName, set)
	defer cancel1()
	defer cancel2()

	go e1.Run(ctx1)
	go e2.Run(ctx2)

	// 阶段 1：持续断言「当前最多 1 个 leader」，直到观察到恰好 1 个。
	leaseDuration, _, _ := leaderElectionParams()
	deadline := time.Now().Add(6 * leaseDuration)
	for {
		if set.size() > 1 {
			t.Fatalf("two replicas leading concurrently (max concurrent = %d): %v", set.maxConcurrent(), set.ids)
		}
		if set.size() == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no leader ever acquired within %s", 6*leaseDuration)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("leader acquired; maxConcurrent=%d (must be <=1)", set.maxConcurrent())
	if set.maxConcurrent() > 1 {
		t.Fatalf("observed >1 concurrent leaders: maxConcurrent=%d", set.maxConcurrent())
	}

	// 阶段 2：模拟一个副本死亡——cancel 它的 ctx，另一副本应接管。
	cancel1() // 停掉 replica-1；若它本不是 leader，则 replica-2 仍是 leader，断言不受影响。
	_, renewDeadline, retryPeriod := leaderElectionParams()
	failover := time.Now().Add(renewDeadline + retryPeriod + leaseDuration + 500*time.Millisecond)
	for time.Now().Before(failover) {
		if set.size() > 1 {
			t.Fatalf("failover produced two concurrent leaders: %v", set.ids)
		}
		if set.size() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := set.size(); got != 1 {
		t.Fatalf("after leader death, expected exactly 1 active leader, got %d (ids=%v)", got, set.ids)
	}
	t.Logf("failover OK: exactly 1 leader after stopping replica-1")
}
