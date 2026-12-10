// Package lease 实现控制器 leader 租约。
//
// 规格依据（规格 v1.2 第 4.1 节）：
//   - Controller 持有 leader lease 后读取 CRD 并推进活动操作；
//   - 租约到期只触发回收流程：必须经过旧进程退出与设备回收观察，
//     才允许新持有者使用设备（LLD 5.1 第 6 条）。
package lease

import (
	"fmt"
	"sync"
	"time"
)

// Manager 进程内租约管理器（M2 单机控制器；M3+ 换 etcd/Lease 对象）。
type Manager struct {
	mu     sync.Mutex
	holder string
	grace  time.Time
	ttl    time.Duration
	now    func() time.Time
	// reclaim 记录到期后尚未完成的回收观察。
	reclaiming bool
	events     []string
}

// New 创建租约管理器。now 注入便于测试。
func New(ttl time.Duration, now func() time.Time) *Manager {
	if now == nil {
		now = time.Now
	}
	return &Manager{ttl: ttl, now: now}
}

// TryAcquire 尝试获取租约。
// 租约被他人持有时拒绝；处于回收流程中时拒绝（须先完成回收观察）。
func (m *Manager) TryAcquire(holder string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if m.reclaiming {
		return fmt.Errorf("lease in reclamation: old holder must exit and device reclaimed first")
	}
	if m.holder != "" {
		if now.After(m.grace) {
			// 到期只触发回收流程，不允许直接易主。
			m.reclaiming = true
			m.record(fmt.Sprintf("lease expired for %s, reclamation started", m.holder))
			return fmt.Errorf("lease expired for %q; reclamation in progress", m.holder)
		}
		return fmt.Errorf("lease held by %q until %s", m.holder, m.grace.Format(time.RFC3339))
	}
	m.holder = holder
	m.grace = now.Add(m.ttl)
	m.record(fmt.Sprintf("acquired by %s", holder))
	return nil
}

// Renew 续约（仅持有者可调用）。
func (m *Manager) Renew(holder string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.holder != holder {
		return fmt.Errorf("not the lease holder")
	}
	m.grace = m.now().Add(m.ttl)
	m.record(fmt.Sprintf("renewed by %s", holder))
	return nil
}

// Release 主动释放（取消/优雅退出）。
func (m *Manager) Release(holder string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.holder != holder {
		return fmt.Errorf("not the lease holder")
	}
	m.holder = ""
	m.reclaiming = true
	m.record("released, reclamation started")
	return nil
}

// Tick 推进时钟并处理到期：到期进入回收流程（而非直接易主）。
func (m *Manager) Tick() {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	if m.holder != "" && now.After(m.grace) && !m.reclaiming {
		m.reclaiming = true
		m.record(fmt.Sprintf("lease expired for %s, reclamation started", m.holder))
	}
}

// CompleteReclamation 旧进程退出与设备回收观察完成后调用，
// 允许新持有者获取设备。
func (m *Manager) CompleteReclamation() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.reclaiming {
		m.holder = ""
		m.reclaiming = false
		m.record("reclamation complete, device available")
	}
}

// Holder 当前持有者（无则空串）。
func (m *Manager) Holder() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.holder
}

// Reclaiming 是否处于回收流程。
func (m *Manager) Reclaiming() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.reclaiming
}

// Events 审计事件（人工冻结与离线抢占开关需有审计事件，规格 8 节）。
func (m *Manager) Events() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, len(m.events))
	copy(out, m.events)
	return out
}

func (m *Manager) record(e string) {
	m.events = append(m.events, m.now().Format(time.RFC3339Nano)+" "+e)
}
