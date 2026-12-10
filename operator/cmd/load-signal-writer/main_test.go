package main

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"traininfer.io/operator/internal/tidal"
)

// nearEqual 比较两个 float 是否近似相等。
func nearEqual(a, b, tol float64) bool {
	return math.Abs(a-b) <= tol
}

// TestObserveComputesRate 验证纯 RPS 计算：rps = (当前 - 基线) / 间隔秒数。
func TestObserveComputesRate(t *testing.T) {
	base := time.Now()

	st := &counterState{}

	// 首个采样：无基线，不产生 RPS。
	if _, ok := st.observe(100, base); ok {
		t.Fatal("first observation must not produce an RPS")
	}
	if st.inner.Value != 100 || !st.inner.Observed.Equal(base) || !st.inner.Seen {
		t.Fatalf("baseline not stored: %+v", st)
	}

	// 第二个采样：+50 请求 / 10 秒 = 5 RPS。
	rps, ok := st.observe(150, base.Add(10*time.Second))
	if !ok {
		t.Fatal("second observation must produce an RPS")
	}
	if !nearEqual(rps, 5.0, 1e-9) {
		t.Fatalf("rps = %v, want 5.0", rps)
	}

	// 第三个采样：+20 请求 / 20 秒 = 1 RPS。
	rps, ok = st.observe(170, base.Add(30*time.Second))
	if !ok {
		t.Fatal("third observation must produce an RPS")
	}
	if !nearEqual(rps, 1.0, 1e-9) {
		t.Fatalf("rps = %v, want 1.0", rps)
	}
}

// TestObserveCounterReset 计数器重置（新值 < 旧值）时丢弃本次采样，用新值作基线。
func TestObserveCounterReset(t *testing.T) {
	base := time.Now()
	st := &counterState{}
	st.observe(1000, base)

	// 进程重启，计数器回到 10：应判为重置，不产生 RPS，并以 10 为新基线。
	rps, ok := st.observe(10, base.Add(5*time.Second))
	if ok {
		t.Fatalf("counter reset must not produce an RPS, got %v", rps)
	}
	if st.inner.Value != 10 {
		t.Fatalf("baseline not reset to new value: got %v, want 10", st.inner.Value)
	}

	// 重置后恢复正常采样：+40 / 10s = 4 RPS。
	rps, ok = st.observe(50, base.Add(15*time.Second))
	if !ok {
		t.Fatal("observation after reset must produce an RPS")
	}
	if !nearEqual(rps, 4.0, 1e-9) {
		t.Fatalf("rps after reset = %v, want 4.0", rps)
	}
}

// TestObserveZeroElapsed 同一时刻重复采样（间隔为 0）不产生 RPS，保留原基线。
func TestObserveZeroElapsed(t *testing.T) {
	base := time.Now()
	st := &counterState{}
	st.observe(100, base)
	if rps, ok := st.observe(120, base); ok || rps != 0 {
		t.Fatalf("zero-elapsed observation must be ignored, got rps=%v ok=%v", rps, ok)
	}
	if st.inner.Value != 100 {
		t.Fatalf("baseline must be preserved on zero-elapsed, got %v", st.inner.Value)
	}
}

// TestParseCounter 验证从 Prometheus 文本格式解析计数器（无标签 / 带标签 / 跳过 HELP/TYPE）。
func TestParseCounter(t *testing.T) {
	body := `# HELP traininfer_gateway_requests_total Total inference requests accepted by the gateway.
# TYPE traininfer_gateway_requests_total counter
traininfer_gateway_requests_total 42
# HELP other_metric Some other counter.
# TYPE other_metric counter
other_metric 7
http_requests_total{code="200"} 99
http_requests_total{code="500"} 3
`
	cases := []struct {
		name string
		want float64
		ok   bool
	}{
		{name: "plain counter", want: 42, ok: true},
		{name: "other metric", want: 7, ok: true},
		{name: "labeled first series", want: 99, ok: true},
		{name: "missing metric", want: 0, ok: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got float64
			var found bool
			switch tc.name {
			case "plain counter":
				got, found = parseCounter(body, "traininfer_gateway_requests_total")
			case "other metric":
				got, found = parseCounter(body, "other_metric")
			case "labeled first series":
				got, found = parseCounter(body, "http_requests_total")
			default:
				got, found = parseCounter(body, "does_not_exist")
			}
			if found != tc.ok {
				t.Fatalf("found = %v, want %v", found, tc.ok)
			}
			if tc.ok && !nearEqual(got, tc.want, 1e-9) {
				t.Fatalf("value = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestParseCounterFloat 验证浮点计数值解析（计数器值不一定是整数）。
func TestParseCounterFloat(t *testing.T) {
	body := "traininfer_gateway_requests_total 123.45\n"
	v, ok := parseCounter(body, "traininfer_gateway_requests_total")
	if !ok || !nearEqual(v, 123.45, 1e-9) {
		t.Fatalf("value = %v ok=%v, want 123.45", v, ok)
	}
}

// TestFetchCounter 验证抓取端点并解析（含错误码 / 缺失指标）。
func TestFetchCounter(t *testing.T) {
	t.Run("ok", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, "# TYPE traininfer_gateway_requests_total counter\ntraininfer_gateway_requests_total 7\n")
		}))
		defer srv.Close()
		v, err := fetchCounter(&http.Client{}, srv.URL, metricName)
		if err != nil || v != 7 {
			t.Fatalf("fetch = %v %v, want 7 nil", v, err)
		}
	})
	t.Run("non-200", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "nope", http.StatusServiceUnavailable)
		}))
		defer srv.Close()
		if _, err := fetchCounter(&http.Client{}, srv.URL, metricName); err == nil {
			t.Fatal("expected error on non-200")
		}
	})
	t.Run("metric missing", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, "other_metric 1\n")
		}))
		defer srv.Close()
		if _, err := fetchCounter(&http.Client{}, srv.URL, metricName); err == nil {
			t.Fatal("expected error when metric is missing")
		}
	})
}

// newTestDeployment 构造一个目标 Deployment。
func newTestDeployment(name string) *apps.Deployment {
	r := int32(2)
	return &apps.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", ResourceVersion: "1"},
		Spec:       apps.DeploymentSpec{Replicas: &r},
	}
}

// TestAnnotateWritesRPS 验证把 RPS 写入 Deployment 注解（含幂等跳过）。
func TestAnnotateWritesRPS(t *testing.T) {
	dep := newTestDeployment("inference-gateway")
	client := k8sfake.NewSimpleClientset(dep)
	logf := func(msg string, kv ...any) { t.Logf("log: %s %v", msg, kv) }

	if err := annotate(client, "default", "inference-gateway", 42.5, logf); err != nil {
		t.Fatalf("annotate: %v", err)
	}
	got, err := client.AppsV1().Deployments("default").Get(context.Background(), "inference-gateway", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if v := got.Annotations[tidal.LoadRPSAnnotation]; v != "42.5" {
		t.Fatalf("annotation = %q, want %q", v, "42.5")
	}

	// 幂等：相同值再次 annotate 不应报错，且注解不变。
	if err := annotate(client, "default", "inference-gateway", 42.5, logf); err != nil {
		t.Fatalf("idempotent annotate: %v", err)
	}
	got, _ = client.AppsV1().Deployments("default").Get(context.Background(), "inference-gateway", metav1.GetOptions{})
	if v := got.Annotations[tidal.LoadRPSAnnotation]; v != "42.5" {
		t.Fatalf("annotation after idempotent write = %q, want %q", v, "42.5")
	}

	// 不同值应更新注解。
	if err := annotate(client, "default", "inference-gateway", 0, logf); err != nil {
		t.Fatalf("annotate 0: %v", err)
	}
	got, _ = client.AppsV1().Deployments("default").Get(context.Background(), "inference-gateway", metav1.GetOptions{})
	if v := got.Annotations[tidal.LoadRPSAnnotation]; v != "0" {
		t.Fatalf("annotation = %q, want %q", v, "0")
	}
}

// TestAnnotateMissingDeployment 目标 Deployment 不存在时返回错误（由调用方告警并下轮重试）。
func TestAnnotateMissingDeployment(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	if err := annotate(client, "default", "ghost", 5.0, func(string, ...any) {}); err == nil {
		t.Fatal("expected error when deployment is missing")
	}
}

// TestRunOnceEndToEnd 用真实 HTTP 计数器 + fake clientset 跑完整一轮：
// 首采样建基线（不写），二采样计算 RPS 并写注解。
func TestRunOnceEndToEnd(t *testing.T) {
	var counter int64 = 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "# TYPE traininfer_gateway_requests_total counter\ntraininfer_gateway_requests_total %d\n", counter)
	}))
	defer srv.Close()

	dep := newTestDeployment("inference-gateway")
	client := k8sfake.NewSimpleClientset(dep)
	logf := func(msg string, kv ...any) {}

	state := &counterState{}
	base := time.Now()
	httpClient := &http.Client{}

	// 第 1 轮：计数器=0，建基线，不写。
	counter = 0
	if _, wrote, err := runOnce(httpClient, srv.URL, client, "default", "inference-gateway", state, base, false, logf); err != nil || wrote {
		t.Fatalf("round1: wrote=%v err=%v, want no write", wrote, err)
	}

	// 第 2 轮：计数器=100，间隔 10s → RPS=10，写注解 "10"。
	counter = 100
	rps, wrote, err := runOnce(httpClient, srv.URL, client, "default", "inference-gateway", state, base.Add(10*time.Second), false, logf)
	if err != nil || !wrote {
		t.Fatalf("round2: wrote=%v err=%v, want write", wrote, err)
	}
	if !nearEqual(rps, 10.0, 1e-9) {
		t.Fatalf("round2 rps = %v, want 10", rps)
	}
	got, _ := client.AppsV1().Deployments("default").Get(context.Background(), "inference-gateway", metav1.GetOptions{})
	if v := got.Annotations[tidal.LoadRPSAnnotation]; v != "10" {
		t.Fatalf("annotation = %q, want %q", v, "10")
	}
}

// TestRunOnceDryRun dry-run 模式只 log 不写注解。
func TestRunOnceDryRun(t *testing.T) {
	counter := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "traininfer_gateway_requests_total %d\n", counter)
	}))
	defer srv.Close()

	dep := newTestDeployment("inference-gateway")
	client := k8sfake.NewSimpleClientset(dep)
	logf := func(msg string, kv ...any) {}

	state := &counterState{}
	base := time.Now()
	httpClient := &http.Client{}

	counter = 0
	runOnce(httpClient, srv.URL, client, "default", "inference-gateway", state, base, true, logf)

	counter = 50
	_, wrote, err := runOnce(httpClient, srv.URL, client, "default", "inference-gateway", state, base.Add(5*time.Second), true, logf)
	if err != nil || wrote {
		t.Fatalf("dry-run: wrote=%v err=%v, want no write", wrote, err)
	}
	got, _ := client.AppsV1().Deployments("default").Get(context.Background(), "inference-gateway", metav1.GetOptions{})
	if _, exists := got.Annotations[tidal.LoadRPSAnnotation]; exists {
		t.Fatal("dry-run must not write the annotation")
	}
}

// TestRunOnceFetchError 抓取失败时返回错误且不写注解（调用方告警重试）。
func TestRunOnceFetchError(t *testing.T) {
	// 指向一个已关闭的服务器 → 抓取失败。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	srvURL := srv.URL
	srv.Close()

	dep := newTestDeployment("inference-gateway")
	client := k8sfake.NewSimpleClientset(dep)
	state := &counterState{}
	if _, wrote, err := runOnce(&http.Client{}, srvURL, client, "default", "inference-gateway", state, time.Now(), false, func(string, ...any) {}); err == nil || wrote {
		t.Fatalf("expected fetch error, wrote=%v", wrote)
	}
	got, _ := client.AppsV1().Deployments("default").Get(context.Background(), "inference-gateway", metav1.GetOptions{})
	if _, exists := got.Annotations[tidal.LoadRPSAnnotation]; exists {
		t.Fatal("must not annotate on fetch error")
	}
}

// TestFormatFloatValue 验证注解值用最短十进制表示（整数不带小数点）。
// annotate 内部即用 strconv.FormatFloat(rps, 'f', -1, 64) 生成该值。
func TestFormatFloatValue(t *testing.T) {
	cases := map[float64]string{
		42.5: "42.5",
		10:   "10",
		0:    "0",
		100:  "100",
	}
	for in, want := range cases {
		if got := strconv.FormatFloat(in, 'f', -1, 64); got != want {
			t.Errorf("FormatFloat(%v) = %q, want %q", in, got, want)
		}
	}
}
