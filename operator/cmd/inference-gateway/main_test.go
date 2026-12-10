package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestGatewayProxiesSSEAndMeasuresFirstContent(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	metrics := &loadWindow{}
	gateway := newGateway(target, metrics)
	recorder := httptest.NewRecorder()
	gateway.ServeHTTP(recorder, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader("{}")))
	if recorder.Code != 200 || !strings.Contains(recorder.Body.String(), "hello") || len(metrics.ttft) != 1 {
		t.Fatalf("proxy or TTFT measurement failed: %d %q %+v", recorder.Code, recorder.Body, metrics)
	}
	metrics.sample(time.Now(), time.Second)
	if len(metrics.samples) != 1 || metrics.samples[0].EquivRPS != 1 {
		t.Fatalf("expected window sample for one request: %+v", metrics.samples)
	}
	if metrics.samples[0].RejectionRate != 0 {
		t.Fatal("completed SSE stream must not count as a rejection")
	}
	recorder = httptest.NewRecorder()
	gateway.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics/load-window", nil))
	var evidence struct {
		LastFirstToken *firstTokenObservation
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &evidence); err != nil {
		t.Fatal(err)
	}
	observation := evidence.LastFirstToken
	if observation == nil || observation.RequestStartedAt.IsZero() ||
		observation.FirstTokenAt.Before(observation.RequestStartedAt) || observation.TTFTMs < 0 {
		t.Fatalf("expected an ordered first-token observation after sampling: %+v", observation)
	}
}

func TestGatewayCountsIncompleteAndErrorStreamsAsRejected(t *testing.T) {
	for name, tail := range map[string]string{
		"explicit error":     "data: {\"error\":{\"message\":\"engine stopped\"}}\n\ndata: [DONE]\n\n",
		"missing terminator": "",
	} {
		t.Run(name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"+tail)
			}))
			defer upstream.Close()
			target, _ := url.Parse(upstream.URL)
			metrics := &loadWindow{}
			response := httptest.NewRecorder()
			newGateway(target, metrics).ServeHTTP(response,
				httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}")))
			if response.Code != 200 || metrics.completed != 1 || metrics.rejected != 1 || len(metrics.ttft) != 1 {
				t.Fatalf("expected one rejection after content, got status=%d metrics=%+v", response.Code, metrics)
			}
			metrics.sample(time.Now(), time.Second)
			if metrics.samples[0].RejectionRate != 1 {
				t.Fatal("expected the load window to include the stream failure")
			}
		})
	}
}

func TestGatewaySamplesInflightAcrossLoadWindows(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	metrics := &loadWindow{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		newGateway(target, metrics).ServeHTTP(httptest.NewRecorder(),
			httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}")))
	}()
	<-started
	now := time.Now()
	metrics.sample(now, time.Second)
	metrics.sample(now.Add(time.Second), time.Second)
	close(release)
	<-done
	metrics.sample(now.Add(2*time.Second), time.Second)
	if metrics.samples[0].InFlight != 1 || metrics.samples[1].InFlight != 1 ||
		metrics.samples[1].EquivRPS != 0 || metrics.samples[2].InFlight != 0 {
		t.Fatalf("expected ongoing requests to survive sampling resets: %+v", metrics.samples)
	}
}

func TestGatewayHealthIsLocalAndDoesNotCountAsInference(t *testing.T) {
	target, _ := url.Parse("http://127.0.0.1:1")
	metrics := &loadWindow{}
	response := httptest.NewRecorder()
	newGateway(target, metrics).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if response.Code != http.StatusOK || metrics.requests != 0 {
		t.Fatalf("expected local health without traffic sample: status=%d requests=%d", response.Code, metrics.requests)
	}
}

// TestGatewayMetricsEndpoint 验证 /metrics 暴露单调递增的 Prometheus 计数器，
// 且计数不受 window 周期采样（sample 重置 requests）影响。
func TestGatewayMetricsEndpoint(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL)
	metrics := &loadWindow{}
	gateway := newGateway(target, metrics)

	// 初始计数器为 0。
	recorder := httptest.NewRecorder()
	gateway.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", recorder.Code)
	}
	if ct := recorder.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Fatalf("metrics content-type = %q, want text/plain", ct)
	}
	body := recorder.Body.String()
	if !strings.Contains(body, "# TYPE traininfer_gateway_requests_total counter") {
		t.Fatalf("metrics body missing counter TYPE line: %q", body)
	}
	if !strings.Contains(body, "traininfer_gateway_requests_total 0") {
		t.Fatalf("metrics body should start at 0, got: %q", body)
	}

	// 发两个请求，计数器应单调递增到 2。
	for i := 0; i < 2; i++ {
		recorder = httptest.NewRecorder()
		gateway.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}")))
		if recorder.Code != http.StatusOK {
			t.Fatalf("request %d status = %d, want 200", i, recorder.Code)
		}
	}
	if metrics.requestsTotal != 2 {
		t.Fatalf("requestsTotal = %d, want 2", metrics.requestsTotal)
	}

	// sample() 会重置周期内的 requests，但不应影响 requestsTotal。
	metrics.sample(time.Now(), time.Second)
	if metrics.requestsTotal != 2 {
		t.Fatalf("requestsTotal after sample = %d, want 2 (must be monotonic)", metrics.requestsTotal)
	}

	recorder = httptest.NewRecorder()
	gateway.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(recorder.Body.String(), "traininfer_gateway_requests_total 2") {
		t.Fatalf("metrics body should report 2 after two requests, got: %q", recorder.Body.String())
	}

	// HEAD 请求应返回 200 且不写 body。
	recorder = httptest.NewRecorder()
	gateway.ServeHTTP(recorder, httptest.NewRequest(http.MethodHead, "/metrics", nil))
	if recorder.Code != http.StatusOK || recorder.Body.Len() != 0 {
		t.Fatalf("HEAD metrics = status %d body %d bytes, want 200 with empty body", recorder.Code, recorder.Body.Len())
	}

	// 非 GET/HEAD 方法应 405。
	recorder = httptest.NewRecorder()
	gateway.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST metrics status = %d, want 405", recorder.Code)
	}
}

func TestDrainingGatewayIsLiveButNotReady(t *testing.T) {
	target, _ := url.Parse("http://127.0.0.1:1")
	gateway := newGateway(target, &loadWindow{draining: true})
	for path, want := range map[string]int{
		"/healthz": http.StatusOK, "/readyz": http.StatusServiceUnavailable,
		"/metrics/load-window": http.StatusServiceUnavailable,
	} {
		response := httptest.NewRecorder()
		gateway.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
		if response.Code != want {
			t.Fatalf("%s returned %d, want %d", path, response.Code, want)
		}
	}
}
