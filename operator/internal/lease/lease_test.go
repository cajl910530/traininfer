package lease

import (
	"testing"
	"time"
)

func newTestManager() (*Manager, *time.Time) {
	base := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	now := &base
	m := New(30*time.Second, func() time.Time { return *now })
	return m, now
}

func TestAcquireRenewRelease(t *testing.T) {
	m, now := newTestManager()
	if err := m.TryAcquire("ctrl-a"); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if m.Holder() != "ctrl-a" {
		t.Fatalf("holder = %q", m.Holder())
	}
	// 他人不可抢占。
	if err := m.TryAcquire("ctrl-b"); err == nil {
		t.Fatal("second holder must be rejected")
	}
	// 续约。
	*now = (*now).Add(20 * time.Second)
	if err := m.Renew("ctrl-a"); err != nil {
		t.Fatalf("renew: %v", err)
	}
	if err := m.Renew("ctrl-b"); err == nil {
		t.Fatal("non-holder renew must fail")
	}
	// 主动释放进入回收流程。
	if err := m.Release("ctrl-a"); err != nil {
		t.Fatalf("release: %v", err)
	}
	if !m.Reclaiming() {
		t.Fatal("release must start reclamation")
	}
	if err := m.TryAcquire("ctrl-b"); err == nil {
		t.Fatal("acquire during reclamation must fail")
	}
	// 回收完成（旧进程退出 + 设备回收观察）后才可易主。
	m.CompleteReclamation()
	if err := m.TryAcquire("ctrl-b"); err != nil {
		t.Fatalf("acquire after reclamation: %v", err)
	}
}

func TestExpiryTriggersReclamationNotTakeover(t *testing.T) {
	m, now := newTestManager()
	if err := m.TryAcquire("ctrl-a"); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	// 租约到期：只触发回收流程，不允许直接易主。
	*now = (*now).Add(31 * time.Second)
	m.Tick()
	if !m.Reclaiming() {
		t.Fatal("expired lease must enter reclamation")
	}
	if err := m.TryAcquire("ctrl-b"); err == nil {
		t.Fatal("expired lease must not hand over directly")
	}
	m.CompleteReclamation()
	if err := m.TryAcquire("ctrl-b"); err != nil {
		t.Fatalf("acquire after reclamation: %v", err)
	}
}

func TestExpiredAcquireAttemptAlsoReclaims(t *testing.T) {
	m, now := newTestManager()
	if err := m.TryAcquire("ctrl-a"); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	*now = (*now).Add(60 * time.Second)
	if err := m.TryAcquire("ctrl-b"); err == nil {
		t.Fatal("expired lease must not hand over directly")
	}
	if !m.Reclaiming() {
		t.Fatal("expiry must be observable via reclamation state")
	}
}

func TestAuditEvents(t *testing.T) {
	m, _ := newTestManager()
	_ = m.TryAcquire("ctrl-a")
	_ = m.Release("ctrl-a")
	m.CompleteReclamation()
	_ = m.TryAcquire("ctrl-b")
	evs := m.Events()
	if len(evs) < 4 {
		t.Fatalf("expected audit events, got %v", evs)
	}
}
