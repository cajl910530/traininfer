package main

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"traininfer.io/operator/internal/tidal"
)

// promMetrics is a minimal, dependency-free Prometheus text-format renderer for
// the tidal-controller. It tracks a labelled decisions counter, a gauge for the
// last scale timestamp, and a reconcile-duration histogram. The wire format is
// produced by hand (no third-party client library).
type promMetrics struct {
	mu               sync.Mutex
	decisions        map[string]int64 // action -> count
	lastScaleUnix    int64            // seconds since epoch, 0 = never scaled
	stateSaveErrors  int64            // count of decision-state persistence failures
	reconcileBuckets []int64          // per-bucket counts (last = +Inf)
	reconcileSum     float64
	reconcileCount   int64
}

// tidal metric names and bucket bounds.
const (
	tidalDecisionsTotal       = "traininfer_tidal_decisions_total"
	tidalLastScaleTimestamp   = "traininfer_tidal_last_scale_timestamp_seconds"
	tidalStateSaveErrorsTotal = "traininfer_tidal_state_save_errors_total"
	tidalReconcileDurationSec = "traininfer_tidal_reconcile_duration_seconds"
)

// reconcileBuckets are the upper bounds (seconds) for the reconcile duration
// histogram; the +Inf bucket is implicit.
var reconcileBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

func newPromMetrics() *promMetrics {
	return &promMetrics{
		decisions:        make(map[string]int64),
		reconcileBuckets: make([]int64, len(reconcileBuckets)+1),
	}
}

// recordDecision increments the decisions counter for the given action.
func (m *promMetrics) recordDecision(action string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.decisions[action]++
}

// recordScale records that a scale decision was executed at time t (updates the
// last-scale gauge). Only scale-up / scale-down actions count as "scale".
func (m *promMetrics) recordScale(action string) {
	if action != tidal.ActionScaleUp && action != tidal.ActionScaleDown {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastScaleUnix = time.Now().Unix()
}

// recordReconcile observes a reconcile duration.
func (m *promMetrics) recordReconcile(duration float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	placed := false
	for i, ub := range reconcileBuckets {
		if duration <= ub {
			m.reconcileBuckets[i]++
			placed = true
			break
		}
	}
	if !placed {
		m.reconcileBuckets[len(reconcileBuckets)]++
	}
	m.reconcileSum += duration
	m.reconcileCount++
}

// recordStateSaveError increments the state-save-error counter. Persistence
// failure means the cooldown window was not written to the StateStore; on the
// next restart the cooldown resets, risking tidal oscillation.
func (m *promMetrics) recordStateSaveError() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stateSaveErrors++
}

// render emits the Prometheus text format, deterministically (sorted actions).
func (m *promMetrics) render() string {
	m.mu.Lock()
	defer m.mu.Unlock()

	var b strings.Builder

	// decisions counter (labelled by action)
	fmt.Fprintf(&b, "# HELP %s Total number of tidal decisions, by action.\n", tidalDecisionsTotal)
	fmt.Fprintf(&b, "# TYPE %s counter\n", tidalDecisionsTotal)
	actions := make([]string, 0, len(m.decisions))
	for a := range m.decisions {
		actions = append(actions, a)
	}
	sort.Strings(actions)
	for _, a := range actions {
		fmt.Fprintf(&b, "%s{action=%q} %d\n", tidalDecisionsTotal, a, m.decisions[a])
	}

	// last scale timestamp gauge
	fmt.Fprintf(&b, "# HELP %s Unix timestamp of the most recent scale decision.\n", tidalLastScaleTimestamp)
	fmt.Fprintf(&b, "# TYPE %s gauge\n", tidalLastScaleTimestamp)
	fmt.Fprintf(&b, "%s %d\n", tidalLastScaleTimestamp, m.lastScaleUnix)

	// state save errors counter
	fmt.Fprintf(&b, "# HELP %s Total number of decision-state persistence failures.\n", tidalStateSaveErrorsTotal)
	fmt.Fprintf(&b, "# TYPE %s counter\n", tidalStateSaveErrorsTotal)
	fmt.Fprintf(&b, "%s %d\n", tidalStateSaveErrorsTotal, m.stateSaveErrors)

	// reconcile duration histogram
	fmt.Fprintf(&b, "# HELP %s Duration of tidal-controller reconcile loops in seconds.\n", tidalReconcileDurationSec)
	fmt.Fprintf(&b, "# TYPE %s histogram\n", tidalReconcileDurationSec)
	var cum int64
	for i, ub := range reconcileBuckets {
		cum += m.reconcileBuckets[i]
		fmt.Fprintf(&b, "%s_bucket{le=%s} %d\n", tidalReconcileDurationSec, formatLe(ub), cum)
	}
	cum += m.reconcileBuckets[len(reconcileBuckets)]
	fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n", tidalReconcileDurationSec, cum)
	fmt.Fprintf(&b, "%s_sum %s\n", tidalReconcileDurationSec, formatFloat(m.reconcileSum))
	fmt.Fprintf(&b, "%s_count %d\n", tidalReconcileDurationSec, m.reconcileCount)

	return b.String()
}

// formatLe renders an upper-bound value as the le label text.
func formatLe(ub float64) string {
	if ub == float64(int64(ub)) {
		return strconv.FormatInt(int64(ub), 10)
	}
	return strconv.FormatFloat(ub, 'f', -1, 64)
}

// formatFloat renders a float without unnecessary trailing zeros.
func formatFloat(f float64) string {
	if f == float64(int64(f)) && f < 1e15 && f > -1e15 {
		return strconv.FormatInt(int64(f), 10)
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

// handleMetrics serves the /metrics endpoint: GET only, Prometheus text format.
func handleMetrics(m *promMetrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, m.render())
	})
}
