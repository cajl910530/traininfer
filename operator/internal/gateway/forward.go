package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	v1 "traininfer.io/operator/api/v1"
)

// ForwardConfig 转发配置（超时分层）。
type ForwardConfig struct {
	ConnectTimeout   time.Duration // 连接建立超时，默认 5s
	FirstByteTimeout time.Duration // 首 byte 超时（TTFT），默认 30s
	TotalTimeout     time.Duration // 总请求超时，默认 120s
	MaxConcurrent    int           // 单节点最大并发，默认 64
	MaxFailovers     int           // 单次请求最多 failover 次数，默认 2
}

// DefaultForwardConfig 默认转发配置。
func DefaultForwardConfig() ForwardConfig {
	return ForwardConfig{
		ConnectTimeout:   5 * time.Second,
		FirstByteTimeout: 30 * time.Second,
		TotalTimeout:     120 * time.Second,
		MaxConcurrent:    64,
		MaxFailovers:     2,
	}
}

// Forwarder 请求转发器：路由 → 转发 → failover。
type Forwarder struct {
	registry  *Registry
	router    *Router
	config    ForwardConfig
	client    *http.Client
	decisions []v1.RouteDecision // 环形缓冲，最近 1000 条
	decMu     sync.Mutex
}

// NewForwarder 创建转发器。
func NewForwarder(registry *Registry, router *Router, config ForwardConfig) *Forwarder {
	transport := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
	}
	return &Forwarder{
		registry: registry,
		router:   router,
		config:   config,
		client: &http.Client{
			Transport: transport,
			// 不设 Client.Timeout — 用 context 分层控制
		},
	}
}

// Handle 处理一次 /v1/chat/completions 请求（或 /v1/completions）。
// 路由 → 转发 → 流式透传 → failover。
func (f *Forwarder) Handle(w http.ResponseWriter, r *http.Request) {
	// 1. 解析请求体获取 model
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20)) // 限 1MB
	if err != nil {
		http.Error(w, `{"error":"cannot read body"}`, http.StatusBadRequest)
		return
	}
	r.Body.Close()

	var reqBody struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	if err := json.Unmarshal(body, &reqBody); err != nil {
		http.Error(w, `{"error":"invalid json body"}`, http.StatusBadRequest)
		return
	}

	// 路由提示从 Header 读（不污染 OpenAI body）
	routeReq := &v1.RouteRequest{
		Model:      reqBody.Model,
		RequireFP8: r.Header.Get("X-TrainInfer-Require-FP8") == "true",
		SLA:        r.Header.Get("X-TrainInfer-SLA"),
		// M1/M3: 架构感知路由提示
		RequireDtype:    r.Header.Get("X-TrainInfer-Require-Dtype"),
		PreferArch:      r.Header.Get("X-TrainInfer-Prefer-Arch"),
		MinComputeLevel: headerInt(r.Header.Get("X-TrainInfer-Min-Compute")),
		MinMemoryGB:     headerInt(r.Header.Get("X-TrainInfer-Min-Memory-GB")),
	}
	if ops := r.Header.Get("X-TrainInfer-Require-Ops"); ops != "" {
		for _, op := range strings.Split(ops, ",") {
			if op = strings.TrimSpace(op); op != "" {
				routeReq.RequireOps = append(routeReq.RequireOps, op)
			}
		}
	}
	if routeReq.SLA == "" {
		routeReq.SLA = "default"
	}

	// 2. 路由决策
	nodes := f.registry.Snapshot()
	decision, selected, err := f.router.Route(nodes, routeReq)
	f.recordDecision(decision)
	if err != nil || selected == nil {
		msg := "no eligible inference node"
		if err != nil {
			msg = err.Error()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]string{"error": msg})
		return
	}

	// 3. 尝试转发 + failover
	w.Header().Set("X-TrainInfer-Node", selected.ID)
	if decision != nil {
		w.Header().Set("X-TrainInfer-Route", decision.RequestID)
	}

	f.forwardWithFailover(w, r, body, selected, decision)
}

func (f *Forwarder) forwardWithFailover(w http.ResponseWriter, r *http.Request, body []byte, selected *v1.InferenceNode, decision *v1.RouteDecision) {
	attempted := make(map[string]bool)
	current := selected

	for attempt := 0; attempt <= f.config.MaxFailovers; attempt++ {
		if current == nil {
			break
		}
		attempted[current.ID] = true

		err := f.forwardSingle(w, r, body, current)
		if err == nil {
			// 成功：更新节点状态
			f.updateNodeOnSuccess(current.ID)
			return
		}

		// 失败：标记 + 切下一个候选
		log.Printf("gateway: node %s failed: %v (attempt %d)", current.ID, err, attempt+1)
		f.updateNodeOnFailure(current.ID)

		// 找下一个候选
		next := f.nextCandidate(decision, attempted)
		if next == nil {
			break
		}
		current = next
		w.Header().Set("X-TrainInfer-Failover", "1")
	}

	// 所有候选都失败
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		json.NewEncoder(w).Encode(map[string]string{
			"error": "all inference nodes failed",
		})
	}
}

// forwardSingle 转发到单个节点。返回 error 表示可 failover。
func (f *Forwarder) forwardSingle(w http.ResponseWriter, r *http.Request, body []byte, node *v1.InferenceNode) error {
	// 构建转发请求
	targetURL := strings.TrimRight(node.Endpoint, "/") + r.URL.Path
	if r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}

	ctx, cancel := context.WithTimeout(r.Context(), f.config.TotalTimeout)
	defer cancel()

	// nolint:gosec // G704：目标 URL 来自 InferenceNode 注册表（集群管理员通过
	// POST/PUT /api/inference-nodes 注册），且 Registry.Register 已调用
	// InferenceNode.Validate 强制 endpoint 为 http/https origin。代理到已注册
	// 节点正是本网关的职责；非终端用户可控输入。
	fwdReq, err := http.NewRequestWithContext(ctx, r.Method, targetURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}

	// 透传关键 Header
	fwdReq.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	fwdReq.Header.Set("Accept", r.Header.Get("Accept"))
	if node.APIKey != "" {
		fwdReq.Header.Set("Authorization", "Bearer "+node.APIKey)
	} else if auth := r.Header.Get("Authorization"); auth != "" {
		// 透传客户端认证（无节点级 key 时）
		fwdReq.Header.Set("Authorization", auth)
	}

	// nolint:gosec // G704：fwdReq 目标为已注册节点 endpoint（见上方 NewRequestWithContext
	// 处说明），注册表在准入时已校验 http/https origin，非终端用户可控。
	resp, err := f.client.Do(fwdReq)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer resp.Body.Close()

	// 5xx → 可 failover
	if resp.StatusCode >= 500 {
		return fmt.Errorf("upstream %d", resp.StatusCode)
	}

	// 非流式：直接复制响应
	if !isStreamResponse(resp) {
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		io.Copy(w, resp.Body)
		return nil
	}

	// 流式 SSE 透传：逐 chunk flush
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	flusher, canFlush := w.(http.Flusher)
	buf := make([]byte, 4096)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			w.Write(buf[:n])
			if canFlush {
				flusher.Flush()
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			// 流中断 — 已发出 200，无法 failover，只能断开
			log.Printf("gateway: stream interrupted for node %s: %v", node.ID, readErr)
			break
		}
	}
	return nil
}

func isStreamResponse(resp *http.Response) bool {
	ct := resp.Header.Get("Content-Type")
	return strings.HasPrefix(ct, "text/event-stream")
}

func (f *Forwarder) nextCandidate(decision *v1.RouteDecision, attempted map[string]bool) *v1.InferenceNode {
	if decision == nil {
		return nil
	}
	for _, id := range decision.Candidates {
		if !attempted[id] {
			if node, ok := f.registry.Get(id); ok {
				return node
			}
		}
	}
	return nil
}

func (f *Forwarder) updateNodeOnSuccess(id string) {
	node, ok := f.registry.Get(id)
	if !ok {
		return
	}
	newStatus, newSuccess := NewStatusAfterSuccess(node.Status, node.SuccessCount)
	f.registry.UpdateStatus(id, newStatus, 0, newSuccess)
}

func (f *Forwarder) updateNodeOnFailure(id string) {
	node, ok := f.registry.Get(id)
	if !ok {
		return
	}
	newStatus, newFail := NewStatusAfterFailure(node.Status, node.FailCount)
	f.registry.UpdateStatus(id, newStatus, newFail, 0)
}

func (f *Forwarder) recordDecision(d *v1.RouteDecision) {
	if d == nil {
		return
	}
	f.decMu.Lock()
	defer f.decMu.Unlock()
	f.decisions = append(f.decisions, *d)
	if len(f.decisions) > 1000 {
		f.decisions = f.decisions[len(f.decisions)-1000:]
	}
}

// RecentDecisions 返回最近的路由决策（调试/审计用）。
func (f *Forwarder) RecentDecisions(limit int) []v1.RouteDecision {
	f.decMu.Lock()
	defer f.decMu.Unlock()
	if limit <= 0 || limit > len(f.decisions) {
		limit = len(f.decisions)
	}
	start := len(f.decisions) - limit
	out := make([]v1.RouteDecision, limit)
	copy(out, f.decisions[start:])
	return out
}
