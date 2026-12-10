package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	v1 "traininfer.io/operator/api/v1"
	"traininfer.io/operator/internal/compat"
	"traininfer.io/operator/internal/gateway"
	"traininfer.io/operator/internal/tidal"
)

type loadWindow struct {
	mu                            sync.Mutex
	requests, completed, rejected int
	inFlight                      int
	draining                      bool
	ttft                          []int
	samples                       []tidal.LoadSample
	lastFirstToken                *firstTokenObservation
	// requestsTotal 单调递增的总请求计数，供 /metrics 暴露 Prometheus 计数器。
	// 与 window 周期内累加、会被 sample() 清零的 requests 相互独立。
	requestsTotal int
}

type firstTokenObservation struct {
	RequestStartedAt time.Time `json:"requestStartedAt"`
	FirstTokenAt     time.Time `json:"firstTokenAt"`
	TTFTMs           int       `json:"ttftMs"`
}

func (m *loadWindow) sample(now time.Time, period time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	point := tidal.LoadSample{At: now.UTC(), EquivRPS: float64(m.requests) / period.Seconds(), InFlight: m.inFlight}
	if m.completed > 0 {
		point.RejectionRate = float64(m.rejected) / float64(m.completed)
	}
	if n := len(m.ttft); n > 0 {
		sort.Ints(m.ttft)
		point.TTFTP99MS = m.ttft[(99*n+99)/100-1]
	}
	m.samples = append(m.samples, point)
	cutoff := now.Add(-20 * time.Minute)
	for len(m.samples) > 0 && m.samples[0].At.Before(cutoff) {
		m.samples = m.samples[1:]
	}
	m.requests, m.completed, m.rejected, m.ttft = 0, 0, 0, nil
}

// nodeResponse 是节点的管理 API 响应 DTO：字段与 InferenceNode 一一对应，
// 但刻意不含 APIKey。节点密钥（用于转发时的 Authorization: Bearer）属于
// 敏感凭据，不应随 GET /api/inference-nodes 列表/详情返回给任何调用方
// （控制台/浏览器）。注册（POST/PUT）仍直接解码 InferenceNode（含 apiKey）
// 写入注册表，仅「读出」路径脱敏。
type nodeResponse struct {
	ID           string            `json:"id"`
	Endpoint     string            `json:"endpoint"`
	Vendor       string            `json:"vendor"`
	Model        string            `json:"model"`
	ServedModel  string            `json:"servedModel"`
	Capability   v1.Capability     `json:"capability"`
	Capacity     float64           `json:"capacity"`
	Status       v1.NodeStatus     `json:"status"`
	LastProbe    time.Time         `json:"lastProbe"`
	FailCount    int               `json:"failCount"`
	SuccessCount int               `json:"successCount"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

func newNodeResponse(n *v1.InferenceNode) nodeResponse {
	return nodeResponse{
		ID:           n.ID,
		Endpoint:     n.Endpoint,
		Vendor:       n.Vendor,
		Model:        n.Model,
		ServedModel:  n.ServedModel,
		Capability:   n.Capability,
		Capacity:     n.Capacity,
		Status:       n.Status,
		LastProbe:    n.LastProbe,
		FailCount:    n.FailCount,
		SuccessCount: n.SuccessCount,
		Metadata:     n.Metadata,
	}
}

func nodeResponses(nodes []*v1.InferenceNode) []nodeResponse {
	out := make([]nodeResponse, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, newNodeResponse(n))
	}
	return out
}

type startKey struct{}

type streamMonitor struct {
	io.ReadCloser
	pending []byte
	done    bool
	record  func()
	finish  func(bool)
}

func (m *streamMonitor) complete(rejected bool) {
	if !m.done {
		m.done, m.pending = true, nil
		m.finish(rejected)
	}
}

func (m *streamMonitor) Read(p []byte) (int, error) {
	n, err := m.ReadCloser.Read(p)
	if m.done {
		return n, err
	}
	m.pending = append(m.pending, p[:n]...)
	if err == io.EOF && len(m.pending) > 0 && m.pending[len(m.pending)-1] != '\n' {
		m.pending = append(m.pending, '\n')
	}
	for {
		index := bytes.IndexByte(m.pending, '\n')
		if index < 0 {
			if err != nil || len(m.pending) > 64<<10 {
				m.complete(true)
			}
			return n, err
		}
		line := m.pending[:index]
		m.pending = m.pending[index+1:]
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(line[5:])
		if bytes.Equal(payload, []byte("[DONE]")) {
			m.complete(false)
			return n, err
		}
		var event struct {
			Choices []struct{ Delta struct{ Content string } }
			Error   json.RawMessage
		}
		if json.Unmarshal(payload, &event) != nil {
			continue
		}
		if len(event.Error) > 0 && string(event.Error) != "null" {
			m.complete(true)
			return n, err
		}
		for _, choice := range event.Choices {
			if choice.Delta.Content != "" && m.record != nil {
				m.record()
				m.record = nil
				break
			}
		}
	}
}

func newGateway(target *url.URL, metrics *loadWindow) http.Handler {
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.FlushInterval = -1
	countResponse := func(rejected bool) {
		metrics.mu.Lock()
		metrics.completed++
		if rejected {
			metrics.rejected++
		}
		metrics.mu.Unlock()
	}
	proxy.ModifyResponse = func(response *http.Response) error {
		if response.StatusCode == 200 && strings.HasPrefix(response.Header.Get("Content-Type"), "text/event-stream") {
			start, ok := response.Request.Context().Value(startKey{}).(time.Time)
			if ok {
				response.Body = &streamMonitor{ReadCloser: response.Body, finish: func(rejected bool) {
					if response.Request.Context().Err() == nil {
						countResponse(rejected)
					}
				}, record: func() {
					now := time.Now()
					ttft := int(now.Sub(start).Milliseconds())
					metrics.mu.Lock()
					defer metrics.mu.Unlock()
					if len(metrics.ttft) < 65536 {
						metrics.ttft = append(metrics.ttft, ttft)
					}
					if metrics.lastFirstToken == nil || now.After(metrics.lastFirstToken.FirstTokenAt) {
						metrics.lastFirstToken = &firstTokenObservation{start.UTC(), now.UTC(), ttft}
					}
				}}
				return nil
			}
		}
		countResponse(response.StatusCode == 429 || response.StatusCode >= 500)
		return nil
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
		countResponse(true)
		http.Error(w, "inference upstream unavailable", http.StatusBadGateway)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		metrics.mu.Lock()
		draining := metrics.draining
		metrics.mu.Unlock()
		if draining {
			http.Error(w, "gateway draining", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		metrics.mu.Lock()
		metrics.requests++
		metrics.requestsTotal++
		metrics.inFlight++
		metrics.mu.Unlock()
		defer func() {
			metrics.mu.Lock()
			metrics.inFlight--
			metrics.mu.Unlock()
		}()
		proxy.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), startKey{}, time.Now())))
	})
	mux.HandleFunc("/metrics/load-window", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		metrics.mu.Lock()
		if metrics.draining {
			metrics.mu.Unlock()
			http.Error(w, "gateway draining", http.StatusServiceUnavailable)
			return
		}
		window := append([]tidal.LoadSample(nil), metrics.samples...)
		firstToken := metrics.lastFirstToken
		metrics.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"window": window, "lastFirstToken": firstToken})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		metrics.mu.Lock()
		total := metrics.requestsTotal
		metrics.mu.Unlock()
		// 手动渲染 Prometheus 文本格式，避免引入新依赖。
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		fmt.Fprintf(w, "# HELP traininfer_gateway_requests_total Total inference requests accepted by the gateway.\n")
		fmt.Fprintf(w, "# TYPE traininfer_gateway_requests_total counter\n")
		fmt.Fprintf(w, "traininfer_gateway_requests_total %d\n", total)
	})
	return mux
}

// corsMiddleware 添加 CORS 头，允许控制台页面跨端口访问网关 API。
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-TrainInfer-SLA, X-TrainInfer-Require-FP8, X-TrainInfer-Require-Dtype, X-TrainInfer-Prefer-Arch, X-TrainInfer-Min-Compute, X-TrainInfer-Min-Memory-GB, X-TrainInfer-Require-Ops")
		w.Header().Set("Access-Control-Expose-Headers", "X-TrainInfer-Node, X-TrainInfer-Route, X-TrainInfer-Failover")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// newMultiNodeGateway 创建多节点路由模式的 handler。
// 支持节点池路由 + 管理 API（注册/摘除/探活/路由预览/决策审计）。
// gatewayDeps 聚合多节点网关各 handler 所需的依赖，供拆分出的 handler 函数共享。
type gatewayDeps struct {
	registry  *gateway.Registry
	forwarder *gateway.Forwarder
	prober    *gateway.Prober
	metrics   *loadWindow
	compat    *compat.Matrix
}

func newMultiNodeGateway(registry *gateway.Registry, forwarder *gateway.Forwarder, prober *gateway.Prober, metrics *loadWindow) http.Handler {
	deps := &gatewayDeps{registry: registry, forwarder: forwarder, prober: prober, metrics: metrics, compat: compat.New()}
	mux := http.NewServeMux()

	// ---- 健康端点 ----
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/readyz", deps.handleReady)

	// ---- 统一推理入口（路由转发）----
	mux.HandleFunc("/v1/chat/completions", deps.handleInference)
	mux.HandleFunc("/v1/completions", deps.handleInference)

	// ---- 聚合 /v1/models（去重）----
	mux.HandleFunc("/v1/models", deps.handleModels)

	// ---- 管理 API：节点注册表 ----
	mux.HandleFunc("/api/inference-nodes", deps.handleNodeCollection)

	// 节点详情 / 更新 / 删除 / 探活
	mux.HandleFunc("/api/inference-nodes/", deps.handleNode)

	// ---- 路由预览（调试）----
	mux.HandleFunc("/api/route/preview", deps.handleRoutePreview)

	// ---- 路由决策审计 ----
	mux.HandleFunc("/api/route-decisions", deps.handleRouteDecisions)

	// ---- 算子兼容性矩阵（M2）----
	mux.HandleFunc("/api/compat/matrix", deps.handleCompatMatrix)

	// ---- 兼容性校验（部署前检查）----
	mux.HandleFunc("/api/compat/check", deps.handleCompatCheck)

	// ---- 指标 ----
	mux.HandleFunc("/metrics", deps.handleMetrics)

	return corsMiddleware(mux)
}

// handleReady 报告就绪状态：排水中或无 ready 节点时返回 503。
func (d *gatewayDeps) handleReady(w http.ResponseWriter, r *http.Request) {
	d.metrics.mu.Lock()
	draining := d.metrics.draining
	d.metrics.mu.Unlock()
	if draining {
		http.Error(w, "gateway draining", http.StatusServiceUnavailable)
		return
	}
	// 至少有一个 ready 节点才 ready
	for _, n := range d.registry.List() {
		if n.Status == v1.NodeReady {
			w.WriteHeader(http.StatusOK)
			return
		}
	}
	http.Error(w, "no ready inference nodes", http.StatusServiceUnavailable)
}

// handleInference 处理 /v1/chat/completions 与 /v1/completions：计数后转发。
func (d *gatewayDeps) handleInference(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	d.metrics.mu.Lock()
	d.metrics.requests++
	d.metrics.requestsTotal++
	d.metrics.inFlight++
	d.metrics.mu.Unlock()
	defer func() {
		d.metrics.mu.Lock()
		d.metrics.inFlight--
		d.metrics.mu.Unlock()
	}()
	d.forwarder.Handle(w, r)
}

// handleModels 聚合去重后的模型列表（排除 down/draining 节点）。
func (d *gatewayDeps) handleModels(w http.ResponseWriter, r *http.Request) {
	nodes := d.registry.List()
	seen := make(map[string]bool)
	models := make([]map[string]string, 0)
	for _, n := range nodes {
		if n.Status == v1.NodeDown || n.Status == v1.NodeDraining {
			continue
		}
		if !seen[n.ServedModel] {
			seen[n.ServedModel] = true
			models = append(models, map[string]string{
				"id":       n.ServedModel,
				"object":   "model",
				"owned_by": n.Vendor,
			})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": models})
}

// handleNodeCollection 处理节点注册表的列表（GET）与注册（POST）。
func (d *gatewayDeps) handleNodeCollection(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		nodes := d.registry.List()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"nodes": nodeResponses(nodes), "count": len(nodes)})
	case http.MethodPost:
		var node v1.InferenceNode
		if err := json.NewDecoder(r.Body).Decode(&node); err != nil {
			http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
			return
		}
		if err := d.registry.Register(&node); err != nil {
			http.Error(w, fmt.Sprintf(`{"error":"%s"}`, err.Error()), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]string{"status": "registered", "id": node.ID})
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleNode 处理单节点详情 / 更新 / 删除 / 探活（路径含 /api/inference-nodes/ 前缀）。
func (d *gatewayDeps) handleNode(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/inference-nodes/")
	if id == "" {
		http.Error(w, "node id required", http.StatusBadRequest)
		return
	}

	// 探活
	if strings.HasSuffix(id, "/probe") {
		nodeID := strings.TrimSuffix(id, "/probe")
		status, err := d.prober.ProbeOnce(nodeID)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			json.NewEncoder(w).Encode(map[string]any{"id": nodeID, "status": status, "healthy": false, "error": err.Error()})
		} else {
			json.NewEncoder(w).Encode(map[string]any{"id": nodeID, "status": status, "healthy": true})
		}
		return
	}

	switch r.Method {
	case http.MethodGet:
		node, ok := d.registry.Get(id)
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(newNodeResponse(node))
	case http.MethodPut:
		var node v1.InferenceNode
		if err := json.NewDecoder(r.Body).Decode(&node); err != nil {
			http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
			return
		}
		node.ID = id
		if err := d.registry.Register(&node); err != nil {
			http.Error(w, fmt.Sprintf(`{"error":"%s"}`, err.Error()), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "updated", "id": id})
	case http.MethodDelete:
		if d.registry.Remove(id) {
			json.NewEncoder(w).Encode(map[string]string{"status": "removed", "id": id})
		} else {
			http.Error(w, "not found", http.StatusNotFound)
		}
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleRoutePreview 路由预览（调试）：对给定请求返回路由决策与选中端点。
func (d *gatewayDeps) handleRoutePreview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req v1.RouteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}
	nodes := d.registry.Snapshot()
	decision, selected, err := gateway.NewRouter().Route(nodes, &req)
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		json.NewEncoder(w).Encode(map[string]any{"error": err.Error(), "decision": decision})
		return
	}
	json.NewEncoder(w).Encode(map[string]any{"decision": decision, "selectedEndpoint": selected.Endpoint})
}

// handleRouteDecisions 返回最近的路由决策（审计）。
func (d *gatewayDeps) handleRouteDecisions(w http.ResponseWriter, r *http.Request) {
	decisions := d.forwarder.RecentDecisions(100)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"decisions": decisions})
}

// handleCompatMatrix 返回算子兼容性矩阵。
func (d *gatewayDeps) handleCompatMatrix(w http.ResponseWriter, r *http.Request) {
	type vendorOut struct {
		Vendor  string         `json:"vendor"`
		Arch    string         `json:"arch"`
		Entries []compat.Entry `json:"entries"`
	}
	out := make([]vendorOut, 0)
	for _, v := range d.compat.Vendors() {
		if p, ok := d.compat.Get(v); ok {
			out = append(out, vendorOut{Vendor: p.Vendor, Arch: p.Arch, Entries: p.Entries})
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"vendors": out})
}

// handleCompatCheck 部署前兼容性校验。
func (d *gatewayDeps) handleCompatCheck(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Vendor string   `json:"vendor"`
		Dtypes []string `json:"dtypes"`
		Ops    []string `json:"ops"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid json"}`, http.StatusBadRequest)
		return
	}
	bad := d.compat.CheckRequest(req.Vendor, req.Dtypes, req.Ops)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"vendor":       req.Vendor,
		"compatible":   len(bad) == 0,
		"incompatible": bad,
	})
}

// handleMetrics 暴露 Prometheus 文本格式指标（请求计数 + 节点健康）。
func (d *gatewayDeps) handleMetrics(w http.ResponseWriter, r *http.Request) {
	d.metrics.mu.Lock()
	total := d.metrics.requestsTotal
	d.metrics.mu.Unlock()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "# HELP traininfer_gateway_requests_total Total inference requests.\n")
	fmt.Fprintf(w, "# TYPE traininfer_gateway_requests_total counter\n")
	fmt.Fprintf(w, "traininfer_gateway_requests_total %d\n", total)
	// 节点状态
	nodes := d.registry.List()
	fmt.Fprintf(w, "# HELP traininfer_node_up Node health status.\n")
	fmt.Fprintf(w, "# TYPE traininfer_node_up gauge\n")
	for _, n := range nodes {
		up := 0
		if n.Status == v1.NodeReady {
			up = 1
		}
		fmt.Fprintf(w, "traininfer_node_up{node=%q} %d\n", n.ID, up)
	}
}

// loadNodesFromFile 从 JSON 文件加载节点配置。
func loadNodesFromFile(path string) ([]v1.InferenceNode, error) {
	// nolint:gosec // G304：path 来自 --nodes 命令行 flag（运维/管理员配置的节点池文件），
	// 非终端用户输入；读取该受控配置文件是本函数的既定职责。
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read nodes file: %w", err)
	}
	var nodes []v1.InferenceNode
	if err := json.Unmarshal(data, &nodes); err != nil {
		return nil, fmt.Errorf("parse nodes file: %w", err)
	}
	return nodes, nil
}

func main() {
	upstream := flag.String("upstream", "", "single inference Service base URL (legacy mode)")
	nodesFile := flag.String("nodes", "", "JSON file with inference node pool (multi-node routing mode)")
	listen := flag.String("listen", "127.0.0.1:8090", "gateway listen address")
	probeInterval := flag.Duration("probe-interval", 10*time.Second, "node health probe interval")
	flag.Parse()

	metrics := &loadWindow{}
	go func() {
		previous := time.Now()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for now := range ticker.C {
			metrics.sample(now, now.Sub(previous))
			previous = now
		}
	}()

	var handler http.Handler

	if *nodesFile != "" {
		// ---- 多节点路由模式 ----
		nodes, err := loadNodesFromFile(*nodesFile)
		if err != nil {
			log.Fatal(err)
		}
		registry := gateway.NewRegistry()
		for i := range nodes {
			if err := registry.Register(&nodes[i]); err != nil {
				log.Fatalf("register node %s: %v", nodes[i].ID, err)
			}
			log.Printf("registered node %s (%s %s) → %s", nodes[i].ID, nodes[i].Vendor, nodes[i].Model, nodes[i].Endpoint)
		}
		router := gateway.NewRouter()
		forwarder := gateway.NewForwarder(registry, router, gateway.DefaultForwardConfig())
		prober := gateway.NewProber(registry, gateway.ProbeConfig{Interval: *probeInterval, Timeout: 3 * time.Second})
		prober.Start(context.Background())
		handler = newMultiNodeGateway(registry, forwarder, prober, metrics)
		fmt.Printf("inference gateway (multi-node, %d nodes) listening on %s\n", len(nodes), *listen)
	} else if *upstream != "" {
		// ---- 单节点兼容模式（原有行为）----
		target, err := url.Parse(*upstream)
		if err != nil || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") ||
			target.User != nil || target.RawQuery != "" || target.Path != "" {
			log.Fatal("--upstream must be an HTTP(S) origin")
		}
		handler = newGateway(target, metrics)
		fmt.Printf("inference gateway (single upstream) listening on %s\n", *listen)
	} else {
		log.Fatal("either --upstream or --nodes is required")
	}

	server := &http.Server{Addr: *listen, Handler: handler,
		ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}

	signalContext, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	case <-signalContext.Done():
		metrics.mu.Lock()
		metrics.draining = true
		metrics.mu.Unlock()
		// Continue serving while endpoint removal propagates.
		time.Sleep(3 * time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			log.Printf("gateway graceful shutdown: %v", err)
			server.Close()
		}
	}
}
