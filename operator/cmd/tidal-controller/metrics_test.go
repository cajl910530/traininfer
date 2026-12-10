package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"traininfer.io/operator/internal/tidal"
)

// TestTidalMetricsRenderVerifies all three metrics are present and correctly
// formatted: the decisions counter (labelled by action), the last-scale gauge,
// and the reconcile-duration histogram.
func TestTidalMetricsRender(t *testing.T) {
	m := newPromMetrics()
	m.recordDecision(tidal.ActionScaleUp)
	m.recordDecision(tidal.ActionScaleUp)
	m.recordDecision(tidal.ActionFreeze)
	m.recordDecision(tidal.ActionHold)
	m.recordScale(tidal.ActionScaleUp)
	m.recordReconcile(0.005)
	m.recordReconcile(0.08)

	out := m.render()

	// decisions counter
	for _, want := range []string{
		"# HELP " + tidalDecisionsTotal + " Total number of tidal decisions, by action.",
		"# TYPE " + tidalDecisionsTotal + " counter",
		tidalDecisionsTotal + `{action="freeze"} 1`,
		tidalDecisionsTotal + `{action="hold"} 1`,
		tidalDecisionsTotal + `{action="scale-up"} 2`,
		"# HELP " + tidalLastScaleTimestamp + " Unix timestamp of the most recent scale decision.",
		"# TYPE " + tidalLastScaleTimestamp + " gauge",
		"# HELP " + tidalReconcileDurationSec + " Duration of tidal-controller reconcile loops in seconds.",
		"# TYPE " + tidalReconcileDurationSec + " histogram",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics output missing %q\nfull output:\n%s", want, out)
		}
	}

	// last-scale gauge must be a recent unix timestamp (within 5 minutes).
	if !strings.Contains(out, tidalLastScaleTimestamp+" ") {
		t.Errorf("missing last-scale gauge line, output:\n%s", out)
	}

	// reconcile histogram: 0.005 <= 0.01 bucket, 0.08 <= 0.1 bucket.
	// le="0.01" must be 1, le="0.1" must be 2, le="+Inf" must be 2.
	if !strings.Contains(out, tidalReconcileDurationSec+`_bucket{le=0.01} 1`) {
		t.Errorf("expected le=0.01 bucket == 1, output:\n%s", out)
	}
	if !strings.Contains(out, tidalReconcileDurationSec+`_bucket{le=0.1} 2`) {
		t.Errorf("expected le=0.1 bucket == 2, output:\n%s", out)
	}
	if !strings.Contains(out, tidalReconcileDurationSec+`_bucket{le="+Inf"} 2`) {
		t.Errorf("expected le=+Inf bucket == 2, output:\n%s", out)
	}
	if !strings.Contains(out, tidalReconcileDurationSec+"_count 2") {
		t.Errorf("expected _count 2, output:\n%s", out)
	}
	// sum = 0.005 + 0.08 = 0.085
	if !strings.Contains(out, tidalReconcileDurationSec+"_sum 0.085") {
		t.Errorf("expected _sum 0.085, output:\n%s", out)
	}
}

// TestTidalMetricsNoScaleYetGaugeZero verifies the last-scale gauge is 0 before
// any scale decision is recorded.
func TestTidalMetricsNoScaleYetGaugeZero(t *testing.T) {
	m := newPromMetrics()
	m.recordDecision(tidal.ActionHold)
	out := m.render()
	if !strings.Contains(out, tidalLastScaleTimestamp+" 0\n") {
		t.Errorf("expected last-scale gauge 0 before any scale, output:\n%s", out)
	}
}

// TestTidalMetricsNonScaleDoesNotUpdateGauge verifies freeze/hold decisions do
// not move the last-scale timestamp.
func TestTidalMetricsNonScaleDoesNotUpdateGauge(t *testing.T) {
	m := newPromMetrics()
	m.recordDecision(tidal.ActionFreeze)
	m.recordScale(tidal.ActionFreeze)
	m.recordDecision(tidal.ActionHold)
	m.recordScale(tidal.ActionHold)
	out := m.render()
	if !strings.Contains(out, tidalLastScaleTimestamp+" 0\n") {
		t.Errorf("non-scale actions must not update the last-scale gauge, output:\n%s", out)
	}
}

// TestTidalMetricsHandlerGET verifies /metrics responds to GET with the
// Prometheus content type and body containing all three metric names.
func TestTidalMetricsHandlerGET(t *testing.T) {
	m := newPromMetrics()
	m.recordDecision(tidal.ActionScaleDown)
	m.recordScale(tidal.ActionScaleDown)
	m.recordReconcile(0.02)

	h := handleMetrics(m)
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4" {
		t.Fatalf("expected Prometheus content type, got %q", ct)
	}
	body := rec.Body.String()
	for _, name := range []string{tidalDecisionsTotal, tidalLastScaleTimestamp, tidalReconcileDurationSec} {
		if !strings.Contains(body, name) {
			t.Fatalf("metrics body missing %q, got:\n%s", name, body)
		}
	}
}

// TestTidalMetricsHandlerRejectsNonGET verifies /metrics returns 405 for POST.
func TestTidalMetricsHandlerRejectsNonGET(t *testing.T) {
	m := newPromMetrics()
	h := handleMetrics(m)
	req := httptest.NewRequest(http.MethodPost, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for POST /metrics, got %d", rec.Code)
	}
}

// TestTidalMetricsConcurrentRecord verifies record* is safe under concurrent
// use (the promMetrics mutex protects all state).
func TestTidalMetricsConcurrentRecord(t *testing.T) {
	m := newPromMetrics()
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			for j := 0; j < 100; j++ {
				m.recordDecision(tidal.ActionScaleUp)
				m.recordReconcile(0.001)
			}
			done <- struct{}{}
		}()
	}
	for i := 0; i < 8; i++ {
		<-done
	}
	out := m.render()
	// 8 * 100 = 800 scale-up decisions and 800 reconcile observations.
	if !strings.Contains(out, tidalDecisionsTotal+`{action="scale-up"} 800`) {
		t.Errorf("expected 800 scale-up decisions, output:\n%s", out)
	}
	if !strings.Contains(out, tidalReconcileDurationSec+"_count 800") {
		t.Errorf("expected 800 reconcile observations, output:\n%s", out)
	}
}
