package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"traininfer.io/operator/internal/tidal"
)

// capacityRecordJSON 返回一条合法容量记录的 JSON（recordedAt 可注入以控制时效）。
func capacityRecordJSON(recordedAt time.Time) []byte {
	payload := map[string]any{
		"schemaVersion":  1,
		"recordId":       "rec-001",
		"modelName":      "llama-3b",
		"modelRevision":  "rev-7",
		"pool":           "nvidia-a100",
		"gpusPerReplica": 2,
		"rpsPerReplica":  25.0,
		"succeeded":      980,
		"requests":       1000,
		"recordSource":   "benchmark",
		"status":         "active",
		"recordedAt":     recordedAt.UTC().Format(time.RFC3339),
	}
	b, _ := json.Marshal(payload)
	return b
}

// inputWithKey 构造一条携带 capacityKey 的决策输入（人工 RPSPerReplica=rps）。
func inputWithKey(rps float64) string {
	now := time.Now().UTC().Format(time.RFC3339)
	return `{"context":{"now":"` + now +
		`","readyReplicas":2,"rpsPerReplica":` + jsonNum(rps) +
		`,"monitoringOK":true,
		"window":[{"at":"` + now + `","equivRPS":45}],
		"capacityKey":{"model":"llama-3b","pool":"nvidia-a100","modelRevision":"rev-7","gpusPerReplica":2}}}`
}

// jsonNum 渲染一个 float 为 JSON 数字。
func jsonNum(f float64) string {
	b, _ := json.Marshal(f)
	return string(b)
}

func runWithLive(t *testing.T, input io.Reader, serverURL string) (tidal.EvalContext, error) {
	t.Helper()
	out, err := withLiveCapacity(input, serverURL, 14*24*time.Hour)
	if err != nil {
		return tidal.EvalContext{}, err
	}
	return runWithLiveCtx(t, out)
}

// runWithLiveCtx 解码 withLiveCapacity 的输出请求体，返回其 context。
func runWithLiveCtx(t *testing.T, out io.Reader) (tidal.EvalContext, error) {
	t.Helper()
	req, err := readRequest(out)
	if err != nil {
		return tidal.EvalContext{}, err
	}
	return req.Context, nil
}

func TestWithLiveCapacityHit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 校验查询串携带了匹配键。
		q := r.URL.Query()
		if q.Get("model") != "llama-3b" || q.Get("pool") != "nvidia-a100" ||
			q.Get("modelRevision") != "rev-7" || q.Get("gpusPerReplica") != "2" {
			t.Errorf("unexpected query: %v", r.URL.RawQuery)
		}
		w.Write(capacityRecordJSON(time.Now().UTC().Add(-time.Hour)))
	}))
	defer server.Close()

	ctx, err := runWithLive(t, strings.NewReader(inputWithKey(20)), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if ctx.RPSPerReplica != 25.0 {
		t.Fatalf("expected RPSPerReplica replaced by record value 25, got %v", ctx.RPSPerReplica)
	}
	if ctx.CapacityRecordID != "rec-001" {
		t.Fatalf("expected record id backfilled, got %q", ctx.CapacityRecordID)
	}
	if !ctx.MonitoringOK {
		t.Fatal("hit should keep monitoring enabled")
	}
	if ctx.CapacityReject != "" {
		t.Fatalf("hit should clear reject reason, got %q", ctx.CapacityReject)
	}
}

func TestWithLiveCapacityMiss(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"error":{"code":"NOT_FOUND","details":{"reasonCode":"no_matching_record"}}}`))
	}))
	defer server.Close()

	ctx, err := runWithLive(t, strings.NewReader(inputWithKey(20)), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if ctx.RPSPerReplica != 0 {
		t.Fatalf("miss must zero RPSPerReplica, got %v", ctx.RPSPerReplica)
	}
	if ctx.MonitoringOK {
		t.Fatal("miss must disable monitoring (fail-closed)")
	}
	if ctx.CapacityReject == "" {
		t.Fatal("miss must set a reject reason")
	}
}

func TestWithLiveCapacityExpired(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 记录已 20 天前（超过默认 14 天时效）。
		w.Write(capacityRecordJSON(time.Now().UTC().Add(-20 * 24 * time.Hour)))
	}))
	defer server.Close()

	ctx, err := runWithLive(t, strings.NewReader(inputWithKey(20)), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if ctx.RPSPerReplica != 0 {
		t.Fatalf("expired record must zero RPSPerReplica, got %v", ctx.RPSPerReplica)
	}
	if ctx.MonitoringOK {
		t.Fatal("expired record must disable monitoring (fail-closed)")
	}
	if !strings.Contains(ctx.CapacityReject, "expired") {
		t.Fatalf("expired should be reported, got %q", ctx.CapacityReject)
	}
	if ctx.CapacityRecordID != "rec-001" {
		t.Fatalf("expired path should still record the id for traceability, got %q", ctx.CapacityRecordID)
	}
}

func TestWithLiveCapacityNoKey(t *testing.T) {
	called := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.Write(capacityRecordJSON(time.Now().UTC()))
	}))
	defer server.Close()

	// 不含 capacityKey：原样返回，不发起 HTTP 请求，保留人工 RPSPerReplica。
	noKey := `{"context":{"now":"` + time.Now().UTC().Format(time.RFC3339) +
		`","readyReplicas":2,"rpsPerReplica":18,"monitoringOK":true}}`
	ctx, err := runWithLive(t, strings.NewReader(noKey), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if ctx.CapacityKey != nil {
		t.Fatalf("no-key input must not synthesize a key, got %+v", ctx.CapacityKey)
	}
	if ctx.RPSPerReplica != 18 {
		t.Fatalf("no-key input must preserve manual RPSPerReplica, got %v", ctx.RPSPerReplica)
	}
	if ctx.MonitoringOK != true {
		t.Fatal("no-key input must preserve monitoring state")
	}
	if called {
		t.Fatal("no-key input must not fetch from the capacity server")
	}
}

// 端到端：命中后决策器以记录口径驱动扩容；未命中则 freeze。
func TestWithLiveCapacityDrivesDecision(t *testing.T) {
	// 命中：RPSPerReplica=25，2 副本 -> 容量 50；负载 45 < 0.75*50=37.5 不超；
	// 但 45/25=1.8 向上取整=2 副本，无扩容；为触发扩容用更低容量口径验证。
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("model") == "llama-3b" {
			w.Write(capacityRecordJSON(time.Now().UTC())) // 命中
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	// 命中路径：用 1 副本 + 高负载触发扩容，reason 应含 cap= 追溯。
	hit := `{"context":{"now":"` + time.Now().UTC().Format(time.RFC3339) +
		`","readyReplicas":1,"rpsPerReplica":20,"monitoringOK":true,
		"window":[{"at":"` + time.Now().UTC().Format(time.RFC3339) + `","equivRPS":45}],
		"capacityKey":{"model":"llama-3b","pool":"nvidia-a100","modelRevision":"rev-7","gpusPerReplica":2}}}`
	out, err := withLiveCapacity(strings.NewReader(hit), server.URL, 14*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := evaluate(out, &buf); err != nil {
		t.Fatal(err)
	}
	var result response
	if err := json.Unmarshal(buf.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Decision.Action != tidal.ActionScaleUp {
		t.Fatalf("hit path: expected scale-up, got %+v", result.Decision)
	}
	if !strings.Contains(result.Decision.Reason, "cap=rec-001") {
		t.Fatalf("hit path: reason should trace the record id, got %q", result.Decision.Reason)
	}

	// 未命中路径：withLiveCapacity 必须 fail-closed（RPS=0 且禁用监控），
	// 决策器因此冻结。监控缺失分支优先于容量分支，reason 为 "monitoring missing"。
	miss := `{"context":{"now":"` + time.Now().UTC().Format(time.RFC3339) +
		`","readyReplicas":1,"rpsPerReplica":20,"monitoringOK":true,
		"window":[{"at":"` + time.Now().UTC().Format(time.RFC3339) + `","equivRPS":45}],
		"capacityKey":{"model":"no-such-model","pool":"nvidia-a100","modelRevision":"rev-7","gpusPerReplica":2}}}`
	out, err = withLiveCapacity(strings.NewReader(miss), server.URL, 14*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// 解码 out 断言 fail-closed，再重编码交 evaluate 验证冻结决策。
	missReq, err := readRequest(out)
	if err != nil {
		t.Fatal(err)
	}
	if missReq.Context.RPSPerReplica != 0 || missReq.Context.MonitoringOK {
		t.Fatalf("miss path: must fail-closed (rps=0, monitoring off), got rps=%v monitoring=%v",
			missReq.Context.RPSPerReplica, missReq.Context.MonitoringOK)
	}
	missBody, _ := json.Marshal(missReq)
	// 决策器据此 fail-closed：RPS=0 + monitoring 关闭 → 冻结（监控缺失分支）。
	buf.Reset()
	if err := evaluate(bytes.NewReader(missBody), &buf); err != nil {
		t.Fatal(err)
	}
	result = response{}
	if err := json.Unmarshal(buf.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Decision.Action != tidal.ActionFreeze || !result.Decision.FreezeSilver {
		t.Fatalf("miss path: expected freeze, got %+v", result.Decision)
	}

	// 容量-reason 分支（monitoring 正常但 RPS=0 且带 reject 原因）：直接驱动 Evaluate。
	ctl := tidal.New(0, 0, 0, 0, 0)
	freezeCtx := &tidal.EvalContext{
		Now: time.Now(), ReadyReplicas: 1, MonitoringOK: true,
		RPSPerReplica: 0, CapacityReject: "no_matching_record",
		Window: []tidal.LoadSample{{At: time.Now(), EquivRPS: 45}},
	}
	if dec := ctl.Evaluate(freezeCtx, &tidal.State{}); dec.Action != tidal.ActionFreeze || !strings.Contains(dec.Reason, "capacity record unavailable") {
		t.Fatalf("capacity-reason freeze expected, got %+v", dec)
	}
}
