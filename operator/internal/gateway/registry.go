// Package gateway 实现 L4 推理节点池路由：多 vLLM 节点注册、
// 按 model/capability/health/SLA 路由、探活状态机、故障切换。
package gateway

import (
	"fmt"
	"sort"
	"sync"
	"time"

	v1 "traininfer.io/operator/api/v1"
)

// Registry 节点注册表：CRUD + 内存索引，并发安全。
type Registry struct {
	mu    sync.RWMutex
	nodes map[string]*v1.InferenceNode // id → node
	order []string                     // 注册顺序（稳定遍历）
}

// NewRegistry 创建空注册表。
func NewRegistry() *Registry {
	return &Registry{nodes: make(map[string]*v1.InferenceNode)}
}

// Register 注册节点。若 ID 已存在则更新（保留运行时状态 status/failCount）。
func (r *Registry) Register(node *v1.InferenceNode) error {
	if err := node.Validate(); err != nil {
		return fmt.Errorf("invalid node %q: %w", node.ID, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.nodes[node.ID]; ok {
		// 更新：保留运行时状态
		node.Status = existing.Status
		node.FailCount = existing.FailCount
		node.SuccessCount = existing.SuccessCount
		node.LastProbe = existing.LastProbe
	} else {
		node.Status = v1.NodeReady
		r.order = append(r.order, node.ID)
	}
	r.nodes[node.ID] = node
	return nil
}

// Remove 摘除节点。
func (r *Registry) Remove(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.nodes[id]; !ok {
		return false
	}
	delete(r.nodes, id)
	for i, oid := range r.order {
		if oid == id {
			r.order = append(r.order[:i], r.order[i+1:]...)
			break
		}
	}
	return true
}

// Get 按 ID 获取节点（只读快照）。
func (r *Registry) Get(id string) (*v1.InferenceNode, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n, ok := r.nodes[id]
	if !ok {
		return nil, false
	}
	cp := *n
	return &cp, true
}

// List 返回所有节点快照（按注册顺序）。
func (r *Registry) List() []*v1.InferenceNode {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*v1.InferenceNode, 0, len(r.order))
	for _, id := range r.order {
		if n, ok := r.nodes[id]; ok {
			cp := *n
			out = append(out, &cp)
		}
	}
	return out
}

// UpdateStatus 更新节点运行时状态（探活 loop 调用）。
func (r *Registry) UpdateStatus(id string, status v1.NodeStatus, failCount, successCount int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n, ok := r.nodes[id]; ok {
		n.Status = status
		n.FailCount = failCount
		n.SuccessCount = successCount
		n.LastProbe = time.Now()
	}
}

// UpdateCapacity 更新节点容量（压测标定回填）。
func (r *Registry) UpdateCapacity(id string, capacity float64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n, ok := r.nodes[id]; ok {
		n.Capacity = capacity
		return true
	}
	return false
}

// Snapshot 返回用于路由的节点列表（按 ID 排序，稳定）。
func (r *Registry) Snapshot() []*v1.InferenceNode {
	nodes := r.List()
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	return nodes
}
