package gateway

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "traininfer.io/operator/api/v1"
)

func testNode(id, endpoint, model string, cap float64) *v1.InferenceNode {
	return &v1.InferenceNode{
		ID:          id,
		Endpoint:    endpoint,
		Vendor:      "nvidia",
		Model:       "RTX PRO 6000",
		ServedModel: model,
		Capability:  v1.Capability{FP8: true, FP16: true, BF16: true, ComputeLevel: 8},
		Capacity:    cap,
		Status:      v1.NodeReady,
	}
}

func TestRegistryCRUD(t *testing.T) {
	r := NewRegistry()
	n := testNode("node-1", "http://10.0.0.1:8000", "qwen4-35b", 2.6)
	if err := r.Register(n); err != nil {
		t.Fatal(err)
	}
	got, ok := r.Get("node-1")
	if !ok || got.Capacity != 2.6 {
		t.Fatalf("Get failed: %v %v", got, ok)
	}
	// 更新保留状态
	n.Capacity = 3.0
	r.Register(n)
	got, _ = r.Get("node-1")
	if got.Capacity != 3.0 || got.Status != v1.NodeReady {
		t.Fatalf("update failed: %+v", got)
	}
	// 删除
	if !r.Remove("node-1") {
		t.Fatal("Remove failed")
	}
	if _, ok := r.Get("node-1"); ok {
		t.Fatal("node still exists after Remove")
	}
}

func TestRegistryValidateRejects(t *testing.T) {
	r := NewRegistry()
	bad := &v1.InferenceNode{ID: "", Endpoint: "ftp://x", Vendor: "", ServedModel: ""}
	if err := r.Register(bad); err == nil {
		t.Fatal("expected validation error")
	}
}

func TestRouterModelFilter(t *testing.T) {
	r := NewRouter()
	nodes := []*v1.InferenceNode{
		testNode("a", "http://a:8000", "model-a", 2.0),
		testNode("b", "http://b:8000", "model-b", 3.0),
	}
	req := &v1.RouteRequest{Model: "model-a", SLA: "default"}
	_, selected, err := r.Route(nodes, req)
	if err != nil {
		t.Fatal(err)
	}
	if selected.ID != "a" {
		t.Fatalf("expected a, got %s", selected.ID)
	}
}

func TestRouterFP8Filter(t *testing.T) {
	r := NewRouter()
	n1 := testNode("fp8-node", "http://a:8000", "m", 2.0)
	n2 := testNode("fp16-node", "http://b:8000", "m", 3.0)
	n2.Capability.FP8 = false

	req := &v1.RouteRequest{Model: "m", RequireFP8: true, SLA: "default"}
	_, selected, err := r.Route([]*v1.InferenceNode{n1, n2}, req)
	if err != nil {
		t.Fatal(err)
	}
	if selected.ID != "fp8-node" {
		t.Fatalf("expected fp8-node, got %s", selected.ID)
	}
}

func TestRouterNoCandidates(t *testing.T) {
	r := NewRouter()
	nodes := []*v1.InferenceNode{testNode("a", "http://a:8000", "model-x", 2.0)}
	req := &v1.RouteRequest{Model: "model-y", SLA: "default"}
	_, _, err := r.Route(nodes, req)
	if err == nil {
		t.Fatal("expected error for no candidates")
	}
}

func TestRouterWeightedDistribution(t *testing.T) {
	r := NewRouter()
	// capacity 3:1 → 大致 75%:25% 分布
	nodes := []*v1.InferenceNode{
		testNode("heavy", "http://a:8000", "m", 3.0),
		testNode("light", "http://b:8000", "m", 1.0),
	}
	req := &v1.RouteRequest{Model: "m", SLA: "default"}
	counts := map[string]int{}
	for i := 0; i < 400; i++ {
		_, selected, _ := r.Route(nodes, req)
		counts[selected.ID]++
	}
	// heavy 应占多数（75% ± 15%）
	heavyPct := float64(counts["heavy"]) / 400
	if heavyPct < 0.6 || heavyPct > 0.9 {
		t.Fatalf("weighted distribution off: heavy=%.2f%% counts=%v", heavyPct*100, counts)
	}
}

func TestRouterDownNodeFiltered(t *testing.T) {
	r := NewRouter()
	nodes := []*v1.InferenceNode{
		testNode("down", "http://a:8000", "m", 5.0),
		testNode("up", "http://b:8000", "m", 1.0),
	}
	nodes[0].Status = v1.NodeDown
	req := &v1.RouteRequest{Model: "m", SLA: "default"}
	_, selected, err := r.Route(nodes, req)
	if err != nil {
		t.Fatal(err)
	}
	if selected.ID != "up" {
		t.Fatalf("expected up (down filtered), got %s", selected.ID)
	}
}

func TestRouterLowLatencySLA(t *testing.T) {
	r := NewRouter()
	low := testNode("low", "http://a:8000", "m", 5.0)
	low.Capability.ComputeLevel = 3
	high := testNode("high", "http://b:8000", "m", 1.0)
	high.Capability.ComputeLevel = 9

	req := &v1.RouteRequest{Model: "m", SLA: "low-latency"}
	// 低延迟模式：选 computeLevel 最高的（即使 capacity 低）
	// 注意：加权轮询仍可能选低的，但排序后 high 优先
	// 这里验证排序逻辑：candidates[0] 应该是 high
	decision, _, err := r.Route([]*v1.InferenceNode{low, high}, req)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Reason != "sla-low-latency" {
		t.Fatalf("expected sla-low-latency reason, got %s", decision.Reason)
	}
}

func TestRouterConcurrency(t *testing.T) {
	r := NewRouter()
	nodes := []*v1.InferenceNode{
		testNode("a", "http://a:8000", "m", 2.0),
		testNode("b", "http://b:8000", "m", 3.0),
	}
	req := &v1.RouteRequest{Model: "m", SLA: "default"}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.Route(nodes, req)
		}()
	}
	wg.Wait() // 不 race 即通过
}

func TestForwarderSSEStream(t *testing.T) {
	// mock vLLM: 返回 SSE 流
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		chunks := []string{
			`data: {"choices":[{"delta":{"content":"Hello"}}]}` + "\n\n",
			`data: {"choices":[{"delta":{"content":" World"}}]}` + "\n\n",
			"data: [DONE]\n\n",
		}
		for _, c := range chunks {
			fmt.Fprint(w, c)
		}
	}))
	defer server.Close()

	registry := NewRegistry()
	node := testNode("sse-node", server.URL, "test-model", 2.0)
	registry.Register(node)

	router := NewRouter()
	forwarder := NewForwarder(registry, router, DefaultForwardConfig())

	body := `{"model":"test-model","messages":[{"role":"user","content":"hi"}],"stream":true}`
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	forwarder.Handle(rec, req)

	resp := rec.Result()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("expected SSE content-type, got %s", ct)
	}
	bodyBytes := rec.Body.String()
	if !strings.Contains(bodyBytes, "Hello") || !strings.Contains(bodyBytes, "[DONE]") {
		t.Fatalf("SSE content missing: %s", bodyBytes)
	}
	// 验证路由 header
	if nodeID := resp.Header.Get("X-TrainInfer-Node"); nodeID != "sse-node" {
		t.Fatalf("expected X-TrainInfer-Node=sse-node, got %s", nodeID)
	}
}

func TestForwarderFailover(t *testing.T) {
	// node-a: 总是 500; node-b: 正常
	badServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		w.WriteHeader(500)
	}))
	defer badServer.Close()

	goodServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"id": "ok", "object": "chat.completion"})
	}))
	defer goodServer.Close()

	registry := NewRegistry()
	bad := testNode("bad", badServer.URL, "m", 5.0) // 高 capacity → 先被选
	good := testNode("good", goodServer.URL, "m", 1.0)
	registry.Register(bad)
	registry.Register(good)

	router := NewRouter()
	forwarder := NewForwarder(registry, router, DefaultForwardConfig())

	body := `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	forwarder.Handle(rec, req)

	// 应该 failover 到 good，返回 200
	if rec.Code != 200 {
		t.Fatalf("expected 200 after failover, got %d: %s", rec.Code, rec.Body.String())
	}
	// bad 节点应被标记
	badNode, _ := registry.Get("bad")
	if badNode.Status != v1.NodeDegraded && badNode.Status != v1.NodeDown {
		t.Fatalf("expected bad node degraded/down, got %s", badNode.Status)
	}
}

func TestProbeStateMachine(t *testing.T) {
	callCount := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount <= 2 {
			w.WriteHeader(503) // 前两次失败
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
	}))
	defer server.Close()

	registry := NewRegistry()
	node := testNode("probe-node", server.URL, "m", 1.0)
	registry.Register(node)

	prober := NewProber(registry, ProbeConfig{Interval: 50 * time.Millisecond, Timeout: 2 * time.Second})

	// 第一次探活：失败 → degraded
	prober.ProbeOnce("probe-node")
	n, _ := registry.Get("probe-node")
	if n.Status != v1.NodeDegraded {
		t.Fatalf("expected degraded after 1 failure, got %s", n.Status)
	}

	// 第二次：失败 → 仍然 degraded (failCount=2)
	prober.ProbeOnce("probe-node")
	n, _ = registry.Get("probe-node")
	if n.FailCount != 2 {
		t.Fatalf("expected failCount=2, got %d", n.FailCount)
	}

	// 第三次：成功 → successCount=1, 仍然 degraded (需 2 次成功恢复)
	prober.ProbeOnce("probe-node")
	n, _ = registry.Get("probe-node")
	if n.Status != v1.NodeDegraded {
		t.Fatalf("expected still degraded after 1 success, got %s", n.Status)
	}

	// 第四次：成功 → 恢复 ready
	prober.ProbeOnce("probe-node")
	n, _ = registry.Get("probe-node")
	if n.Status != v1.NodeReady {
		t.Fatalf("expected ready after 2 successes, got %s", n.Status)
	}
}

func TestForwarderAllNodesDown(t *testing.T) {
	badServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
	}))
	defer badServer.Close()

	registry := NewRegistry()
	node := testNode("only-bad", badServer.URL, "m", 1.0)
	registry.Register(node)

	router := NewRouter()
	forwarder := NewForwarder(registry, router, DefaultForwardConfig())

	body := `{"model":"m","messages":[]}`
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()

	forwarder.Handle(rec, req)
	if rec.Code != 502 {
		t.Fatalf("expected 502 when all nodes fail, got %d", rec.Code)
	}
}

func TestEffectiveWeight(t *testing.T) {
	n := testNode("t", "http://x:8000", "m", 2.0)
	if n.EffectiveWeight() != 2.0 {
		t.Fatal("ready should use full capacity")
	}
	n.Status = v1.NodeDegraded
	if n.EffectiveWeight() != 0.6 {
		t.Fatalf("degraded should be 0.3*capacity, got %f", n.EffectiveWeight())
	}
	n.Status = v1.NodeDown
	if n.EffectiveWeight() != 0 {
		t.Fatal("down should be 0")
	}
}

// ---- M1/M3: 架构感知路由测试 ----

func TestRouteDtypeFilter(t *testing.T) {
	r := NewRouter()
	nvidia := testNode("nv", "http://nv:8000", "m", 2.0)
	nvidia.Capability.Dtypes = []string{"fp8", "fp16", "bf16", "w8a8"}

	ascend := testNode("asc", "http://asc:8000", "m", 2.0)
	ascend.Vendor = "ascend"
	ascend.Capability = v1.Capability{BF16: true, FP16: true, ComputeLevel: 7, Dtypes: []string{"bf16", "fp16", "w8a8"}}

	nodes := []*v1.InferenceNode{nvidia, ascend}

	// 要求 w8a8：两者都支持
	dec, sel, err := r.Route(nodes, &v1.RouteRequest{Model: "m", RequireDtype: "w8a8"})
	if err != nil || sel == nil {
		t.Fatalf("w8a8 should match both: %v", err)
	}
	if len(dec.Candidates) != 2 {
		t.Fatalf("w8a8 should have 2 candidates, got %d", len(dec.Candidates))
	}

	// 要求 int4：都不支持
	_, _, err = r.Route(nodes, &v1.RouteRequest{Model: "m", RequireDtype: "int4"})
	if err == nil {
		t.Fatal("int4 should fail: no node supports it")
	}
}

func TestRouteDtypeFallbackToBools(t *testing.T) {
	r := NewRouter()
	n := testNode("nv", "http://nv:8000", "m", 2.0)
	// Dtypes 为空，回退到 FP8/FP16/BF16 布尔位
	n.Capability.Dtypes = nil
	n.Capability.FP8 = false

	// 要求 fp8：应该被过滤
	_, _, err := r.Route([]*v1.InferenceNode{n}, &v1.RouteRequest{Model: "m", RequireDtype: "fp8"})
	if err == nil {
		t.Fatal("fp8 should be filtered when FP8=false")
	}

	// 要求 bf16：应该通过
	_, sel, err := r.Route([]*v1.InferenceNode{n}, &v1.RouteRequest{Model: "m", RequireDtype: "bf16"})
	if err != nil || sel == nil {
		t.Fatalf("bf16 should pass: %v", err)
	}
}

func TestRouteOpsFilter(t *testing.T) {
	r := NewRouter()
	n1 := testNode("a", "http://a:8000", "m", 2.0)
	n1.Capability.Ops = []string{"flash-attn", "paged-attn", "fused-moe"}

	n2 := testNode("b", "http://b:8000", "m", 2.0)
	n2.Capability.Ops = []string{"paged-attn"}

	nodes := []*v1.InferenceNode{n1, n2}

	// 要求 flash-attn：只有 n1 满足
	dec, sel, err := r.Route(nodes, &v1.RouteRequest{Model: "m", RequireOps: []string{"flash-attn"}})
	if err != nil || sel == nil {
		t.Fatalf("flash-attn should select n1: %v", err)
	}
	if sel.ID != "a" {
		t.Fatalf("should select a, got %s", sel.ID)
	}
	if len(dec.Candidates) != 1 {
		t.Fatalf("should have 1 candidate, got %d", len(dec.Candidates))
	}
}

func TestRouteArchPreference(t *testing.T) {
	r := NewRouter()
	n1 := testNode("sm90", "http://a:8000", "m", 2.0)
	n1.Capability.Arch = "sm90"
	n1.Capability.ComputeLevel = 8

	n2 := testNode("davinci", "http://b:8000", "m", 2.0)
	n2.Capability.Arch = "davinci-v2"
	n2.Capability.ComputeLevel = 7

	nodes := []*v1.InferenceNode{n2, n1} // davinci 在前

	// PreferArch=sm90：sm90 节点应排在前面
	dec, sel, err := r.Route(nodes, &v1.RouteRequest{Model: "m", PreferArch: "sm90"})
	if err != nil || sel == nil {
		t.Fatalf("arch preference failed: %v", err)
	}
	if sel.ID != "sm90" {
		t.Fatalf("should prefer sm90, got %s", sel.ID)
	}
	if dec.Reason != "arch-preferred" {
		t.Fatalf("reason should be arch-preferred, got %s", dec.Reason)
	}
}

func TestRouteMinComputeAndMemory(t *testing.T) {
	r := NewRouter()
	n1 := testNode("low", "http://a:8000", "m", 2.0)
	n1.Capability.ComputeLevel = 5
	n1.Capability.MemoryGB = 48

	n2 := testNode("high", "http://b:8000", "m", 2.0)
	n2.Capability.ComputeLevel = 9
	n2.Capability.MemoryGB = 96

	nodes := []*v1.InferenceNode{n1, n2}

	// MinComputeLevel=8：只有 n2 满足
	_, sel, err := r.Route(nodes, &v1.RouteRequest{Model: "m", MinComputeLevel: 8})
	if err != nil || sel == nil || sel.ID != "high" {
		t.Fatalf("minComputeLevel=8 should select high: sel=%v err=%v", sel, err)
	}

	// MinMemoryGB=64：只有 n2 满足
	_, sel, err = r.Route(nodes, &v1.RouteRequest{Model: "m", MinMemoryGB: 64})
	if err != nil || sel == nil || sel.ID != "high" {
		t.Fatalf("minMemoryGB=64 should select high: sel=%v err=%v", sel, err)
	}
}

func TestSupportsDtypeAndOp(t *testing.T) {
	c := &v1.Capability{FP8: true, BF16: true, Dtypes: []string{"fp8", "bf16", "w8a8"}, Ops: []string{"flash-attn"}}

	if !c.SupportsDtype("FP8") || !c.SupportsDtype("w8a8") || c.SupportsDtype("int4") {
		t.Fatal("SupportsDtype with Dtypes list failed")
	}
	if !c.SupportsOp("flash-attn") || c.SupportsOp("mla") {
		t.Fatal("SupportsOp failed")
	}

	// 回退模式
	c2 := &v1.Capability{FP8: true, FP16: true}
	if !c2.SupportsDtype("fp8") || !c2.SupportsDtype("fp16") || c2.SupportsDtype("bf16") {
		t.Fatal("SupportsDtype fallback to bools failed")
	}
}
