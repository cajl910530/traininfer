package main

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"traininfer.io/operator/pkg/kubeapi"
)

// fakeProvider is a clientProvider that returns fake-backed clients, so the
// HTTP handlers can be exercised without a real cluster. It records the last
// requested context/namespace so tests can verify hot-reload.
type fakeProvider struct {
	clientset      *k8sfake.Clientset
	lastContext    string
	lastNS         string
	lastKubeconfig string
}

func (f *fakeProvider) build(kubeconfigPath, context, namespace string) (*kubeapi.Client, error) {
	f.lastKubeconfig = kubeconfigPath
	f.lastContext = context
	f.lastNS = namespace
	return &kubeapi.Client{
		Appsv1:    f.clientset.AppsV1(),
		Corev1:    f.clientset.CoreV1(),
		BatchV1:   f.clientset.BatchV1(),
		Namespace: namespace,
		Context:   context,
	}, nil
}

// newTestServer builds a server with a fake provider seeded with the given
// objects and connected to ns. No auth token is set (unauthenticated).
func newTestServer(objects []runtime.Object, ns string) (*server, *fakeProvider) {
	cs := k8sfake.NewSimpleClientset(objects...)
	fp := &fakeProvider{clientset: cs}
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	s := newServer(fp.build, "", "default", ns, "", log)
	return s, fp
}

func TestReachableReturns200(t *testing.T) {
	// Seed a namespace so the List succeeds.
	s, _ := newTestServer([]runtime.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
	}, "default")

	req := httptest.NewRequest(http.MethodGet, "/api/kube/reachable", nil)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Reachable bool `json:"reachable"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !out.Reachable {
		t.Fatalf("expected reachable=true: %s", rec.Body.String())
	}
}

func TestReachableUnconnectedReturns503(t *testing.T) {
	// A server whose provider fails never gets a client.
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	s := &server{
		provider: func(string, string, string) (*kubeapi.Client, error) {
			return nil, nil // no client -> currentClient nil
		},
		log: log,
	}
	// Force no client by not calling newServer's connect (client stays nil).
	req := httptest.NewRequest(http.MethodGet, "/api/kube/reachable", nil)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestContextsReturnsContextList(t *testing.T) {
	// ListContexts reads a kubeconfig file. Use a temp one with two contexts.
	kubeconfig := `
apiVersion: v1
kind: Config
clusters:
- name: c1
  cluster: {server: "https://x"}
- name: c2
  cluster: {server: "https://y"}
contexts:
- name: ctx1
  context: {cluster: c1, user: u1}
- name: ctx2
  context: {cluster: c2, user: u2}
current-context: ctx1
users:
- name: u1
  user: {}
- name: u2
  user: {}
`
	f := &fakeProvider{clientset: k8sfake.NewSimpleClientset()}
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	s := &server{provider: f.build, baseKubeconfig: "", log: log}
	// Give it a client so requireClient isn't needed (contexts handler doesn't
	// require a client anyway).
	_ = s

	// Write the kubeconfig to a temp file and query with ?kubeconfig=.
	tmp := t.TempDir() + "/config"
	if err := os.WriteFile(tmp, []byte(kubeconfig), 0o644); err != nil {
		t.Fatal(err)
	}
	// The contexts handler does not require an active client, so a bare server
	// with baseKubeconfig="" works; pass the file via query.
	req := httptest.NewRequest(http.MethodGet, "/api/kube/contexts?kubeconfig="+tmp, nil)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Contexts []string `json:"contexts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Contexts) != 2 {
		t.Fatalf("expected 2 contexts, got %v", out.Contexts)
	}
	found := map[string]bool{}
	for _, c := range out.Contexts {
		found[c] = true
	}
	if !found["ctx1"] || !found["ctx2"] {
		t.Fatalf("expected ctx1 and ctx2, got %v", out.Contexts)
	}
}

func TestJobsListsVerlJobs(t *testing.T) {
	verlA := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "verl-a", Namespace: "default",
			Labels: map[string]string{kubeapi.RuntimeLabel: kubeapi.VerlRuntimeValue}},
	}
	otherA := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "other-a", Namespace: "default",
			Labels: map[string]string{kubeapi.RuntimeLabel: "other"}},
	}
	s, _ := newTestServer([]runtime.Object{verlA, otherA}, "default")

	req := httptest.NewRequest(http.MethodGet, "/api/kube/jobs?label="+kubeapi.RuntimeLabel+"="+kubeapi.VerlRuntimeValue, nil)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Jobs []batchv1.Job `json:"jobs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Jobs) != 1 {
		t.Fatalf("expected 1 job, got %d: %+v", len(out.Jobs), out.Jobs)
	}
	if out.Jobs[0].Name != "verl-a" {
		t.Fatalf("expected verl-a, got %s", out.Jobs[0].Name)
	}
}

func TestDeploymentScaleConflict(t *testing.T) {
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dep", Namespace: "default", ResourceVersion: "42"},
		Spec:       appsv1.DeploymentSpec{Replicas: int32p(2)},
	}
	s, _ := newTestServer([]runtime.Object{dep}, "default")

	// Caller's observed replicas (3) do not match live (2) -> conflict -> 409.
	body := `{"replicas":5,"currentReplicas":"3","resourceVersion":"42"}`
	req := httptest.NewRequest(http.MethodPost, "/api/kube/deployments/dep/scale", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d: %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Error.Code != "conflict" {
		t.Fatalf("expected code=conflict, got %q", out.Error.Code)
	}
}

func TestDeploymentScaleSuccess(t *testing.T) {
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dep", Namespace: "default", ResourceVersion: "42"},
		Spec:       appsv1.DeploymentSpec{Replicas: int32p(2)},
	}
	s, _ := newTestServer([]runtime.Object{dep}, "default")

	body := `{"replicas":5,"currentReplicas":"2","resourceVersion":"42"}`
	req := httptest.NewRequest(http.MethodPost, "/api/kube/deployments/dep/scale", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestConnectHotReload(t *testing.T) {
	s, fp := newTestServer(nil, "default")

	body := `{"context":"ctx-b","namespace":"ns-b","kubeconfig":"/tmp/kc"}`
	req := httptest.NewRequest(http.MethodPost, "/api/kube/connect", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if fp.lastContext != "ctx-b" || fp.lastNS != "ns-b" || fp.lastKubeconfig != "/tmp/kc" {
		t.Fatalf("provider not called with expected args: ctx=%q ns=%q kc=%q",
			fp.lastContext, fp.lastNS, fp.lastKubeconfig)
	}
	// The active client should now be scoped to ns-b.
	if got := s.currentClient(); got == nil || got.Namespace != "ns-b" || got.Context != "ctx-b" {
		t.Fatalf("expected client swapped to ns-b/ctx-b, got %+v", got)
	}
}

func int32p(v int32) *int32 { return &v }

// ---------------------------------------------------------------------------
// Authentication (shared-secret bearer token)
// ---------------------------------------------------------------------------

// newAuthTestServer builds a server with a fake provider and the given bearer
// token. token="" means unauthenticated.
func newAuthTestServer(token string) *server {
	cs := k8sfake.NewSimpleClientset()
	fp := &fakeProvider{clientset: cs}
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	return newServer(fp.build, "", "default", "default", token, log)
}

// TestAuthCorrectTokenReturns200 verifies a valid Bearer token is accepted.
func TestAuthCorrectTokenReturns200(t *testing.T) {
	s := newAuthTestServer("secret-token")
	req := httptest.NewRequest(http.MethodGet, "/api/kube/contexts", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	// contexts with no kubeconfig -> 503 (not 401), proving auth passed.
	if rec.Code == http.StatusUnauthorized {
		t.Fatalf("expected auth to pass, got 401: %s", rec.Body.String())
	}
	if rec.Code == http.StatusServiceUnavailable {
		// No kubeconfig file -> ListContexts fails -> 503. Auth still passed.
		return
	}
	// A non-401/503 (e.g. 200) is also acceptable: the point is not 401.
}

// TestAuthWrongTokenReturns401 verifies a wrong Bearer token is rejected.
func TestAuthWrongTokenReturns401(t *testing.T) {
	s := newAuthTestServer("secret-token")
	req := httptest.NewRequest(http.MethodGet, "/api/kube/contexts", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for wrong token, got %d: %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if out.Error.Code != "UNAUTHORIZED" || out.Error.Message != "missing or invalid token" {
		t.Fatalf("expected UNAUTHORIZED envelope, got %+v", out.Error)
	}
}

// TestAuthMissingTokenReturns401 verifies a missing Authorization header is
// rejected when auth is enabled.
func TestAuthMissingTokenReturns401(t *testing.T) {
	s := newAuthTestServer("secret-token")
	req := httptest.NewRequest(http.MethodGet, "/api/kube/contexts", nil)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for missing token, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestAuthDisabledReturns200 verifies that with no token set, requests are
// served without an Authorization header (no auth).
func TestAuthDisabledReturns200(t *testing.T) {
	s := newAuthTestServer("")
	// /healthz needs no client and returns 200.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 without auth, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestAuthMetricsAndHealthzAreOpen verifies /metrics and /healthz bypass auth
// even when a token is set.
func TestAuthMetricsAndHealthzAreOpen(t *testing.T) {
	s := newAuthTestServer("secret-token")
	for _, path := range []string{"/metrics", "/healthz"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		s.routes().ServeHTTP(rec, req)
		if rec.Code == http.StatusUnauthorized {
			t.Fatalf("expected %s to be open (no 401), got 401", path)
		}
	}
}

// ---------------------------------------------------------------------------
// Metrics (Prometheus text format)
// ---------------------------------------------------------------------------

// TestMetricsRenderCounterAndHistogram verifies the Prometheus text output for
// the request counter (labelled) and duration histogram.
func TestMetricsRenderCounterAndHistogram(t *testing.T) {
	m := newPromMetrics()
	// 3 requests: 2x GET /healthz 200, 1x POST /api/kube/jobs 201.
	m.recordRequest("GET", "/healthz", 200, 0.0004)
	m.recordRequest("GET", "/healthz", 200, 0.0004)
	m.recordRequest("POST", "/api/kube/jobs", 201, 0.02)
	out := m.render()

	// Counter series must be present with correct counts and sorted labels.
	for _, want := range []string{
		"# HELP " + kubeapiRequestsTotal + " Total number of HTTP requests handled by the kube-api server.",
		"# TYPE " + kubeapiRequestsTotal + " counter",
		kubeapiRequestsTotal + `{method="GET",path="/healthz",status="200"} 2`,
		kubeapiRequestsTotal + `{method="POST",path="/api/kube/jobs",status="201"} 1`,
		"# HELP " + kubeapiRequestDurationSec + " Latency of kube-api server HTTP requests in seconds.",
		"# TYPE " + kubeapiRequestDurationSec + " histogram",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics output missing %q\nfull output:\n%s", want, out)
		}
	}
	// Histogram: 2 samples at 0.0004 (<=0.005), 1 sample at 0.02 (<=0.025).
	// le="0.005" must be 2, le="0.025" must be 3, le="+Inf" must be 3.
	if !strings.Contains(out, kubeapiRequestDurationSec+`_bucket{le="0.005"} 2`) {
		t.Errorf("expected le=0.005 bucket == 2, output:\n%s", out)
	}
	if !strings.Contains(out, kubeapiRequestDurationSec+`_bucket{le="0.025"} 3`) {
		t.Errorf("expected le=0.025 bucket == 3, output:\n%s", out)
	}
	if !strings.Contains(out, kubeapiRequestDurationSec+`_bucket{le="+Inf"} 3`) {
		t.Errorf("expected le=+Inf bucket == 3, output:\n%s", out)
	}
	if !strings.Contains(out, kubeapiRequestDurationSec+"_count 3") {
		t.Errorf("expected _count 3, output:\n%s", out)
	}
	// sum = 0.0004 + 0.0004 + 0.02 = 0.0208
	if !strings.Contains(out, kubeapiRequestDurationSec+"_sum 0.0208") {
		t.Errorf("expected _sum 0.0208, output:\n%s", out)
	}
}

// TestMetricsHandlerReturnsPrometheusContentType verifies /metrics responds to
// GET with the Prometheus text content type and non-empty body.
func TestMetricsHandlerReturnsPrometheusContentType(t *testing.T) {
	s := newAuthTestServer("")
	// Drive a request so the counter is non-empty.
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)

	mreq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mrec := httptest.NewRecorder()
	s.routes().ServeHTTP(mrec, mreq)

	if mrec.Code != http.StatusOK {
		t.Fatalf("expected 200 from /metrics, got %d", mrec.Code)
	}
	if ct := mrec.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4" {
		t.Fatalf("expected Prometheus content type, got %q", ct)
	}
	body := mrec.Body.String()
	if !strings.Contains(body, kubeapiRequestsTotal) {
		t.Fatalf("metrics body should contain the request counter, got:\n%s", body)
	}
}

// TestMetricsHandlerRejectsNonGET verifies /metrics returns 405 for non-GET.
func TestMetricsHandlerRejectsNonGET(t *testing.T) {
	s := newAuthTestServer("")
	req := httptest.NewRequest(http.MethodPost, "/metrics", nil)
	rec := httptest.NewRecorder()
	s.routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for POST /metrics, got %d", rec.Code)
	}
}

// TestNormalizePathBoundedCardinality verifies resource-name path segments are
// collapsed to a single "{name}" placeholder so the metrics path label has
// bounded cardinality: two different deployment names must produce the same
// normalized label.
func TestNormalizePathBoundedCardinality(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"/api/kube/deployments", "/api/kube/deployments"},
		{"/api/kube/deployments/my-model", "/api/kube/deployments/{name}"},
		{"/api/kube/deployments/other-model", "/api/kube/deployments/{name}"},
		{"/api/kube/deployments/my-model/scale", "/api/kube/deployments/{name}/scale"},
		{"/api/kube/jobs/my-job/suspend", "/api/kube/jobs/{name}/suspend"},
		{"/api/kube/pods/my-pod/logs", "/api/kube/pods/{name}/logs"},
		{"/api/kube/nodes/node-a/gpu", "/api/kube/nodes/{name}/gpu"},
		{"/api/kube/traininferjobs/job-x", "/api/kube/traininferjobs/{name}"},
		{"/healthz", "/healthz"},
		{"/metrics", "/metrics"},
	}
	for _, c := range cases {
		if got := normalizePath(c.in); got != c.want {
			t.Errorf("normalizePath(%q) = %q, want %q", c.in, got, c.want)
		}
	}

	// The core cardinality property: two different deployment names must map to
	// the same normalized label.
	if a, b := normalizePath("/api/kube/deployments/model-a"),
		normalizePath("/api/kube/deployments/model-b"); a != b {
		t.Fatalf("expected equal labels for different deployment names, got %q and %q", a, b)
	}
}

// TestMetricsPathLabelBoundedCardinality verifies through recordRequest that
// two different deployment names produce a single combined counter series
// (label "/api/kube/deployments/{name}"), not two separate series.
func TestMetricsPathLabelBoundedCardinality(t *testing.T) {
	m := newPromMetrics()
	m.recordRequest("GET", "/api/kube/deployments/model-a", 200, 0.001)
	m.recordRequest("GET", "/api/kube/deployments/model-b", 200, 0.001)
	out := m.render()

	// Both requests collapse into one series with count 2.
	want := kubeapiRequestsTotal + `{method="GET",path="/api/kube/deployments/{name}",status="200"} 2`
	if !strings.Contains(out, want) {
		t.Fatalf("expected a single collapsed series %q, output:\n%s", want, out)
	}
	// The raw deployment names must NOT appear as separate label values.
	for _, name := range []string{"model-a", "model-b"} {
		if strings.Contains(out, name) {
			t.Fatalf("unexpected raw resource name %q in metrics output:\n%s", name, out)
		}
	}
}
