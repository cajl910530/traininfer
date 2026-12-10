package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// promMetrics is a minimal, dependency-free Prometheus text-format renderer.
//
// It tracks a labelled counter and an unlabelled histogram in a
// mutex-protected struct and renders them using the Prometheus text exposition
// format (https://prometheus.io/docs/instrumenting/exposition_formats/#text-format).
// No third-party client library is used: the wire format is produced by hand so
// the operator has no new Go dependencies.
type promMetrics struct {
	mu         sync.Mutex
	counters   map[string]int64 // joined label key -> count (kubeapi_requests_total)
	histCounts []int64          // per-bucket counts, index 0..len(buckets) (last = +Inf)
	histSum    float64
	histCount  int64
}

// kubeapi metric names and bucket bounds.
const (
	kubeapiRequestsTotal      = "traininfer_kubeapi_requests_total"
	kubeapiRequestDurationSec = "traininfer_kubeapi_request_duration_seconds"
)

// durationBuckets are the upper bounds (seconds) for the request duration
// histogram; the +Inf bucket is implicit.
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// requestLabelKeys is the fixed label order for the request counter.
var requestLabelKeys = []string{"method", "path", "status"}

// knownPathSegments are the static path segments of the kube-api routes. A
// path segment that is NOT in this set is a resource name (e.g. a deployment,
// job, or pod name) and is normalized to "{name}" so the metrics path label
// has bounded cardinality (one series per route, not per resource).
var knownPathSegments = map[string]struct{}{
	"api": {}, "kube": {},
	// static route endpoints
	"healthz": {}, "metrics": {},
	"connect": {}, "reachable": {}, "contexts": {},
	// resource collection names
	"jobs": {}, "pods": {}, "deployments": {}, "services": {},
	"configmaps": {}, "nodes": {}, "pvcs": {}, "replicasets": {},
	"traininferjobs": {},
	// static sub-resource actions
	"logs": {}, "suspend": {}, "scale": {}, "gpu": {},
}

// normalizePath replaces resource-name path segments with the "{name}"
// placeholder so the metrics path label has bounded cardinality. E.g.
// "/api/kube/deployments/my-model/scale" -> "/api/kube/deployments/{name}/scale".
// Static segments (api, kube, deployments, scale, ...) are preserved.
func normalizePath(p string) string {
	segments := strings.Split(p, "/")
	for i, seg := range segments {
		if seg == "" {
			continue // leading/empty segment (the path starts with "/")
		}
		if _, ok := knownPathSegments[seg]; !ok {
			segments[i] = "{name}"
		}
	}
	return strings.Join(segments, "/")
}

func newPromMetrics() *promMetrics {
	return &promMetrics{
		counters:   make(map[string]int64),
		histCounts: make([]int64, len(durationBuckets)+1),
	}
}

// recordRequest increments the request counter for (method, path, status) and
// observes the request duration on the histogram. The path is normalized
// (see normalizePath) before use so it stays a low-cardinality route label.
func (m *promMetrics) recordRequest(method, path string, status int, duration float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := joinLabelValues(requestLabelKeys, []string{method, normalizePath(path), strconv.Itoa(status)})
	m.counters[key]++
	// Each observation increments exactly the smallest bucket that fits it (the
	// +Inf bucket is the last element). Cumulative counts are derived at render.
	placed := false
	for i, ub := range durationBuckets {
		if duration <= ub {
			m.histCounts[i]++
			placed = true
			break
		}
	}
	if !placed {
		m.histCounts[len(durationBuckets)]++ // +Inf bucket
	}
	m.histSum += duration
	m.histCount++
}

// joinLabelValues returns a canonical "k1=v1;k2=v2" string for a series key.
// labelKeys and labelVals must be the same length and in a fixed order.
func joinLabelValues(labelKeys, labelVals []string) string {
	parts := make([]string, len(labelKeys))
	for i, k := range labelKeys {
		parts[i] = k + "=" + labelVals[i]
	}
	return strings.Join(parts, ";")
}

// render emits the Prometheus text format. Output is deterministic (sorted by
// label set) so tests can compare exact strings.
func (m *promMetrics) render() string {
	m.mu.Lock()
	defer m.mu.Unlock()

	var b strings.Builder

	// counter
	fmt.Fprintf(&b, "# HELP %s Total number of HTTP requests handled by the kube-api server.\n", kubeapiRequestsTotal)
	fmt.Fprintf(&b, "# TYPE %s counter\n", kubeapiRequestsTotal)
	keys := make([]string, 0, len(m.counters))
	for k := range m.counters {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(&b, "%s%s %d\n", kubeapiRequestsTotal, formatLabels(k), m.counters[k])
	}

	// histogram
	fmt.Fprintf(&b, "# HELP %s Latency of kube-api server HTTP requests in seconds.\n", kubeapiRequestDurationSec)
	fmt.Fprintf(&b, "# TYPE %s histogram\n", kubeapiRequestDurationSec)
	var cum int64
	for i, ub := range durationBuckets {
		cum += m.histCounts[i]
		fmt.Fprintf(&b, "%s_bucket{le=\"%s\"} %d\n", kubeapiRequestDurationSec, formatLe(ub), cum)
	}
	cum += m.histCounts[len(durationBuckets)]
	fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n", kubeapiRequestDurationSec, cum)
	fmt.Fprintf(&b, "%s_sum %s\n", kubeapiRequestDurationSec, formatFloat(m.histSum))
	fmt.Fprintf(&b, "%s_count %d\n", kubeapiRequestDurationSec, m.histCount)

	return b.String()
}

// formatLabels renders a stored "k=v;k=v" series key into the Prometheus
// "{k=\"v\",k=\"v\"}" form.
func formatLabels(joined string) string {
	if joined == "" {
		return ""
	}
	var parts []string
	for _, kv := range strings.Split(joined, ";") {
		eq := strings.IndexByte(kv, '=')
		k := kv[:eq]
		v := kv[eq+1:]
		parts = append(parts, k+"=\""+v+"\"")
	}
	return "{" + strings.Join(parts, ",") + "}"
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
