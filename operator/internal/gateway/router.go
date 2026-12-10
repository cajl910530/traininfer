package gateway

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	v1 "traininfer.io/operator/api/v1"
)

// Router 路由引擎：过滤 → 排序 → 加权轮询。并发安全。
type Router struct {
	mu      sync.Mutex
	weights map[string]float64 // nodeId → currentWeight (平滑加权轮询)
}

// NewRouter 创建路由器。
func NewRouter() *Router {
	return &Router{weights: make(map[string]float64)}
}

// Route 执行一次路由决策，返回选中的节点 + 审计信息。
// 算法：model 过滤 → 架构画像过滤（精度/算力/显存/算子）→ 健康过滤 → 排序 → 加权轮询。
func (r *Router) Route(nodes []*v1.InferenceNode, req *v1.RouteRequest) (*v1.RouteDecision, *v1.InferenceNode, error) {
	if err := req.Validate(); err != nil {
		return nil, nil, fmt.Errorf("route request: %w", err)
	}

	candidates := make([]*v1.InferenceNode, 0, len(nodes))
	filtered := make(map[string]string)

	for _, n := range nodes {
		// 1. model 过滤
		if n.ServedModel != req.Model {
			filtered[n.ID] = "model_mismatch"
			continue
		}
		// 2. 架构画像过滤（M1/M3：精度、算力、显存、算子能力位）
		if reason := matchCapability(n, req); reason != "" {
			filtered[n.ID] = reason
			continue
		}
		// 3. 健康过滤
		switch n.Status {
		case v1.NodeDown, v1.NodeDraining:
			filtered[n.ID] = "unhealthy"
			continue
		}
		candidates = append(candidates, n)
	}

	if len(candidates) == 0 {
		return &v1.RouteDecision{
			RequestID:   requestID(),
			Reason:      "no_candidates",
			FilteredOut: filtered,
			DecidedAt:   time.Now().UTC(),
		}, nil, fmt.Errorf("no eligible node for model %q", req.Model)
	}

	// 4. 排序（SLA + 架构偏好）
	r.sortCandidates(candidates, req)

	// 5. 加权轮询选择
	selected := r.pick(candidates)

	candidateIDs := make([]string, len(candidates))
	for i, c := range candidates {
		candidateIDs[i] = c.ID
	}

	reason := "capacity-weighted"
	if req.SLA == "low-latency" {
		reason = "sla-low-latency"
	} else if req.PreferArch != "" && len(candidates) > 1 {
		reason = "arch-preferred"
	}

	decision := &v1.RouteDecision{
		RequestID:   requestID(),
		SelectedID:  selected.ID,
		Reason:      reason,
		Candidates:  candidateIDs,
		FilteredOut: filtered,
		DecidedAt:   time.Now().UTC(),
	}
	return decision, selected, nil
}

// matchCapability 检查节点能力画像是否满足路由请求，返回过滤原因（空=通过）。
func matchCapability(n *v1.InferenceNode, req *v1.RouteRequest) string {
	c := &n.Capability
	// 旧字段兼容：RequireFP8
	if req.RequireFP8 && !c.FP8 {
		return "capability_mismatch:fp8"
	}
	// 精度要求
	if req.RequireDtype != "" && !c.SupportsDtype(req.RequireDtype) {
		return "dtype_mismatch:" + req.RequireDtype
	}
	// 算力等级
	if req.MinComputeLevel > 0 && c.ComputeLevel < req.MinComputeLevel {
		return "compute_level_too_low"
	}
	// 显存要求
	if req.MinMemoryGB > 0 && c.MemoryGB > 0 && c.MemoryGB < req.MinMemoryGB {
		return "memory_too_small"
	}
	// 算子能力位
	for _, op := range req.RequireOps {
		if !c.SupportsOp(op) {
			return "op_mismatch:" + op
		}
	}
	return ""
}

// sortCandidates 排序候选节点（插入排序，候选数通常 <10）。
// 排序键优先级：SLA/架构偏好 > computeLevel > capacity。
func (r *Router) sortCandidates(candidates []*v1.InferenceNode, req *v1.RouteRequest) {
	less := func(a, b *v1.InferenceNode) bool {
		// low-latency: computeLevel 降序优先
		if req.SLA == "low-latency" {
			if a.Capability.ComputeLevel != b.Capability.ComputeLevel {
				return a.Capability.ComputeLevel > b.Capability.ComputeLevel
			}
		}
		// 架构偏好：匹配 PreferArch 的优先
		if req.PreferArch != "" {
			aMatch := strings.EqualFold(a.Capability.Arch, req.PreferArch)
			bMatch := strings.EqualFold(b.Capability.Arch, req.PreferArch)
			if aMatch != bMatch {
				return aMatch
			}
		}
		// 次级：interconnect 更好的优先 (nvlink > hccs > pcie)
		if ia, ib := interconnectRank(a.Capability.Interconnect), interconnectRank(b.Capability.Interconnect); ia != ib {
			return ia > ib
		}
		// 再次：capacity 降序
		return a.Capacity > b.Capacity
	}
	for i := 1; i < len(candidates); i++ {
		for j := i; j > 0 && less(candidates[j], candidates[j-1]); j-- {
			candidates[j], candidates[j-1] = candidates[j-1], candidates[j]
		}
	}
}

// headerInt 解析 Header 中的整数值，失败返回 0。
func headerInt(s string) int {
	if s == "" {
		return 0
	}
	var v int
	if _, err := fmt.Sscanf(s, "%d", &v); err != nil {
		return 0
	}
	return v
}

func interconnectRank(s string) int {
	switch strings.ToLower(s) {
	case "nvlink", "nvlink4", "nvlink5":
		return 3
	case "hccs":
		return 2
	case "pcie", "xgmi":
		return 1
	default:
		return 0
	}
}

// pick 平滑加权轮询：所有候选 currentWeight += effectiveWeight，
// 选最大的，其 currentWeight -= totalWeight。
func (r *Router) pick(candidates []*v1.InferenceNode) *v1.InferenceNode {
	r.mu.Lock()
	defer r.mu.Unlock()

	var total float64
	for _, n := range candidates {
		w := n.EffectiveWeight()
		if w <= 0 {
			w = 0.01 // 保底：不让节点完全不被选（capacity=0 时仍可路由）
		}
		if _, ok := r.weights[n.ID]; !ok {
			r.weights[n.ID] = 0
		}
		r.weights[n.ID] += w
		total += w
	}

	var best *v1.InferenceNode
	var bestWeight float64 = math.MinInt64
	for _, n := range candidates {
		if w := r.weights[n.ID]; w > bestWeight {
			bestWeight = w
			best = n
		}
	}
	if best != nil {
		r.weights[best.ID] -= total
	}
	return best
}

// NewStatusAfterFailure 计算请求失败后的新状态（不修改节点，纯函数）。
func NewStatusAfterFailure(current v1.NodeStatus, failCount int) (v1.NodeStatus, int) {
	failCount++
	if failCount >= 3 {
		return v1.NodeDown, failCount
	}
	if current == v1.NodeReady {
		return v1.NodeDegraded, failCount
	}
	return current, failCount
}

// NewStatusAfterSuccess 计算请求成功后的新状态（不修改节点，纯函数）。
func NewStatusAfterSuccess(current v1.NodeStatus, successCount int) (v1.NodeStatus, int) {
	successCount++
	if current != v1.NodeReady {
		if successCount >= 2 {
			return v1.NodeReady, 0
		}
		return current, successCount
	}
	return v1.NodeReady, 0
}

func requestID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}
