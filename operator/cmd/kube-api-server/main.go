// Command kube-api-server is a small sidecar the traininfer console calls over
// HTTP to perform Kubernetes operations natively (via client-go) instead of
// shelling out to kubectl. It exposes context switching, namespace-scoped
// operations and CRD (TrainInferJob) operations.
//
// The HTTP layer is intentionally thin: all Kubernetes operations live in
// pkg/kubeapi. The server keeps the active *kubeapi.Client behind a mutex so a
// POST /api/kube/connect can hot-swap the context/namespace without restart.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"traininfer.io/operator/pkg/kubeapi"
)

// clientProvider builds a kubeapi.Client for a given kubeconfig/context/namespace.
// Production passes kubeapi.NewClientFromKubeconfig; tests inject a fake-backed
// provider.
type clientProvider func(kubeconfigPath, context, namespace string) (*kubeapi.Client, error)

// server holds the HTTP server state. The current client is guarded by mu so a
// connect request can swap it atomically while other handlers read it.
type server struct {
	mu       sync.RWMutex
	client   *kubeapi.Client
	provider clientProvider
	// baseKubeconfig is the default kubeconfig path used when a connect request
	// does not override it. It may be empty (in-cluster / default locations).
	baseKubeconfig string
	log            *slog.Logger
	// authToken is the shared-secret bearer token. Empty disables authentication
	// (the server then logs a startup warning). See requireAuth.
	authToken string
	// metrics records request counters and durations for /metrics.
	metrics *promMetrics
}

// newServer constructs a server and connects it to the initial
// kubeconfig/context/namespace. If the initial connection fails the server
// still starts (handlers will return 503) so the console can retry /connect.
// If authToken is empty the server runs without authentication and logs a
// WARNING; see the caller's startup log.
func newServer(provider clientProvider, baseKubeconfig, context, namespace, authToken string, log *slog.Logger) *server {
	s := &server{provider: provider, baseKubeconfig: baseKubeconfig, log: log,
		authToken: authToken, metrics: newPromMetrics()}
	if c, err := provider(baseKubeconfig, context, namespace); err == nil {
		s.client = c
		log.Info("connected", "context", context, "namespace", namespace)
	} else {
		log.Warn("initial connect failed; awaiting /api/kube/connect", "error", err.Error())
	}
	return s
}

// connect swaps the active client to a new context/namespace.
func (s *server) connect(kubeconfigPath, context, namespace string) (*kubeapi.Client, error) {
	if kubeconfigPath == "" {
		kubeconfigPath = s.baseKubeconfig
	}
	c, err := s.provider(kubeconfigPath, context, namespace)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.client = c
	s.mu.Unlock()
	s.log.Info("connected", "context", context, "namespace", namespace)
	return c, nil
}

// currentClient returns the current client.
func (s *server) currentClient() *kubeapi.Client {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.client
}

func (s *server) requireClient(w http.ResponseWriter) (*kubeapi.Client, bool) {
	c := s.currentClient()
	if c == nil {
		writeError(w, http.StatusServiceUnavailable, "not_connected", "no active cluster connection; call /api/kube/connect")
		return nil, false
	}
	return c, true
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError emits the standard error envelope:
//
//	{"error": {"code": "...", "message": "..."}}
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func methodNotAllowed(w http.ResponseWriter, allowed ...string) {
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
}

// statusRecorder captures the response status code for metrics recording while
// delegating all other behaviour to the wrapped ResponseWriter.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == http.StatusOK {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

// secureEqual is a constant-time comparison of two bearer token strings, so a
// timing side-channel does not leak how many leading characters matched.
func secureEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	var mismatch byte
	for i := 0; i < len(a); i++ {
		mismatch |= a[i] ^ b[i]
	}
	return mismatch == 0
}

// statusFromError maps a kubeapi/client-go error to an HTTP status code.
func statusFromError(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case apierrors.IsNotFound(err):
		return http.StatusNotFound
	case apierrors.IsConflict(err):
		return http.StatusConflict
	case apierrors.IsBadRequest(err):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

// codeForError derives a short machine-readable code for an error.
func codeForError(status int) string {
	switch status {
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict:
		return "conflict"
	case http.StatusMethodNotAllowed:
		return "method_not_allowed"
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusServiceUnavailable:
		return "service_unavailable"
	default:
		return "internal_error"
	}
}

// handle runs a handler that may return an error, translating it into the
// standard error envelope with an appropriate status code.
func (s *server) handle(w http.ResponseWriter, r *http.Request, fn func() error) {
	if err := fn(); err != nil {
		status := statusFromError(err)
		s.log.Error("request failed", "path", r.URL.Path, "error", err.Error())
		writeError(w, status, codeForError(status), err.Error())
		return
	}
}

// ---------------------------------------------------------------------------
// Route setup
// ---------------------------------------------------------------------------

// requireAuth wraps next so that, when a shared-secret token is configured,
// every request must present "Authorization: Bearer <token>". /metrics and
// /healthz are open (they expose no cluster operations and are needed for
// scraping / liveness). When no token is set, the middleware is a no-op.
// On failure it returns 401 with the standard error envelope.
func (s *server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.authToken == "" {
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/metrics" || r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		header := r.Header.Get("Authorization")
		if !strings.HasPrefix(header, "Bearer ") ||
			!secureEqual(strings.TrimPrefix(header, "Bearer "), s.authToken) {
			writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", "missing or invalid token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// metricsMiddleware records request count (labelled) and duration for every
// request served by next, then forwards to next. It wraps the inner mux so the
// recorded path is the concrete route path.
func (s *server) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		if s.metrics != nil {
			s.metrics.recordRequest(r.Method, r.URL.Path, rec.status,
				float64(time.Since(start).Nanoseconds())/1e9)
		}
	})
}

// routes returns the fully-wrapped handler: metrics (outermost, sees final
// status) → auth → mux. /metrics and /healthz are registered on the mux but
// bypass auth inside requireAuth.
func (s *server) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/api/kube/connect", s.handleConnect)
	mux.HandleFunc("/api/kube/reachable", s.handleReachable)
	mux.HandleFunc("/api/kube/contexts", s.handleContexts)
	mux.HandleFunc("/api/kube/jobs", s.handleJobs)
	mux.HandleFunc("/api/kube/jobs/", s.handleJobByName)
	mux.HandleFunc("/api/kube/pods", s.handlePods)
	mux.HandleFunc("/api/kube/pods/", s.handlePodByName)
	mux.HandleFunc("/api/kube/deployments", s.handleDeployments)
	mux.HandleFunc("/api/kube/deployments/", s.handleDeploymentByName)
	mux.HandleFunc("/api/kube/services", s.handleServices)
	mux.HandleFunc("/api/kube/services/", s.handleServiceByName)
	mux.HandleFunc("/api/kube/configmaps/", s.handleConfigMap)
	mux.HandleFunc("/api/kube/nodes/", s.handleNode)
	mux.HandleFunc("/api/kube/pvcs", s.handlePVCs)
	mux.HandleFunc("/api/kube/replicasets", s.handleReplicaSets)
	mux.HandleFunc("/api/kube/traininferjobs", s.handleTrainInferJobs)
	mux.HandleFunc("/api/kube/traininferjobs/", s.handleTrainInferJobByName)

	return s.metricsMiddleware(s.requireAuth(mux))
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

func (s *server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		methodNotAllowed(w, http.MethodGet, http.MethodHead)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// handleMetrics: GET -> Prometheus text-format metrics. Other methods -> 405.
func (s *server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	w.WriteHeader(http.StatusOK)
	if s.metrics != nil {
		_, _ = io.WriteString(w, s.metrics.render())
	}
}

// handleConnect: POST {"context","namespace","kubeconfig"} -> swap client.
func (s *server) handleConnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		methodNotAllowed(w, http.MethodPost)
		return
	}
	var body struct {
		Context    string `json:"context"`
		Namespace  string `json:"namespace"`
		Kubeconfig string `json:"kubeconfig"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body: "+err.Error())
		return
	}
	if _, err := s.connect(body.Kubeconfig, body.Context, body.Namespace); err != nil {
		s.log.Error("connect failed", "error", err.Error())
		writeError(w, http.StatusServiceUnavailable, "connect_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"connected": true,
		"context":   body.Context,
		"namespace": body.Namespace,
	})
}

// handleReachable: GET -> {"reachable": true} or 503.
func (s *server) handleReachable(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	if err := c.CheckReachable(); err != nil {
		s.log.Error("cluster unreachable", "error", err.Error())
		writeError(w, http.StatusServiceUnavailable, "unreachable", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"reachable": true})
}

// handleContexts: GET -> {"contexts": [...]} from the kubeconfig.
func (s *server) handleContexts(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	path := r.URL.Query().Get("kubeconfig")
	if path == "" {
		path = s.baseKubeconfig
	}
	contexts, err := kubeapi.ListContexts(path)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "list_contexts_failed", err.Error())
		return
	}
	if contexts == nil {
		contexts = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"contexts": contexts})
}

// handleJobs: GET list (optional ?label=) / POST create from JSON manifest.
func (s *server) handleJobs(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	switch r.Method {
	case http.MethodGet:
		label := r.URL.Query().Get("label")
		jobs, err := c.ListJobsByLabel(label)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		if jobs == nil {
			jobs = []batchv1.Job{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
	case http.MethodPost:
		job, err := c.CreateJob(r.Body)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"job": job})
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

// handleJobByName: /api/kube/jobs/{name} and subpaths.
func (s *server) handleJobByName(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/api/kube/jobs/")
	parts := strings.Split(rest, "/")
	name := parts[0]
	if name == "" {
		writeError(w, http.StatusNotFound, "not_found", "job name required")
		return
	}

	switch {
	case len(parts) == 1 && r.Method == http.MethodGet:
		job, err := c.GetJob(name)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"job": job})
	case len(parts) == 2 && parts[1] == "logs" && r.Method == http.MethodGet:
		container := r.URL.Query().Get("container")
		tail := int64(200)
		if t := r.URL.Query().Get("tail"); t != "" {
			var err error
			if tail, err = parseInt64(t); err != nil {
				writeError(w, http.StatusBadRequest, "bad_request", "invalid tail: "+err.Error())
				return
			}
		}
		// The path segment is the pod name to fetch logs for.
		logs, err := c.GetPodLogs(name, container, tail)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		// nolint:gosec // G705：响应 Content-Type 为 text/plain（非 HTML），浏览器不会
		// 将其解析为文档/执行脚本，pod 日志按纯文本返回给控制台，无 XSS 面。
		_, _ = io.WriteString(w, logs)
	case len(parts) == 2 && parts[1] == "suspend" && r.Method == http.MethodPost:
		if err := c.SuspendJob(name); err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"suspended": true, "job": name})
	case len(parts) == 1 && r.Method == http.MethodDelete:
		if err := c.DeleteJob(name); err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "name": name})
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost, http.MethodDelete)
	}
}

// handlePods: GET list with ?label= or ?controller-uid= / POST create / DELETE (?label=).
func (s *server) handlePods(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	switch r.Method {
	case http.MethodGet:
		var pods any
		var err error
		ns := r.URL.Query().Get("namespace")
		label := r.URL.Query().Get("label")
		uid := r.URL.Query().Get("controller-uid")
		if uid != "" {
			pods, err = c.GetPodsByControllerUID(uid)
		} else if ns != "" && ns != c.Namespace {
			// Namespace override: clone the client with the requested namespace
			// so listing does not leak into another namespace.
			other := *c
			other.Namespace = ns
			pods, err = other.ListPodsByLabel(label)
		} else {
			pods, err = c.ListPodsByLabel(label)
		}
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"pods": pods})
	case http.MethodPost:
		pod, err := c.CreatePod(r.Body)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"pod": pod})
	case http.MethodDelete:
		label := r.URL.Query().Get("label")
		if label == "" {
			writeError(w, http.StatusBadRequest, "bad_request", "label required for delete")
			return
		}
		if err := c.DeletePodsByLabel(label); err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "label": label})
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost, http.MethodDelete)
	}
}

// handlePodByName: /api/kube/pods/{name} (GET/DELETE) and /api/kube/pods/{name}/logs.
func (s *server) handlePodByName(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/api/kube/pods/")
	parts := strings.Split(rest, "/")
	name := parts[0]
	if name == "" {
		writeError(w, http.StatusNotFound, "not_found", "pod name required")
		return
	}
	// /api/kube/pods/{name} — GET status or DELETE.
	if len(parts) == 1 {
		switch r.Method {
		case http.MethodGet:
			pod, err := c.GetPod(name)
			if err != nil {
				s.handle(w, r, func() error { return err })
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"pod": pod})
		case http.MethodDelete:
			if err := c.DeletePod(name); err != nil {
				s.handle(w, r, func() error { return err })
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "name": name})
		default:
			methodNotAllowed(w, http.MethodGet, http.MethodDelete)
		}
		return
	}
	if len(parts) < 2 || parts[1] != "logs" {
		writeError(w, http.StatusNotFound, "not_found", "expected /api/kube/pods/{name} or /api/kube/pods/{name}/logs")
		return
	}
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	container := r.URL.Query().Get("container")
	tail := int64(200)
	if t := r.URL.Query().Get("tail"); t != "" {
		var err error
		if tail, err = parseInt64(t); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid tail: "+err.Error())
			return
		}
	}
	logs, err := c.GetPodLogs(name, container, tail)
	if err != nil {
		s.handle(w, r, func() error { return err })
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	// nolint:gosec // G705：响应 Content-Type 为 text/plain（非 HTML），浏览器不会
	// 将其解析为文档/执行脚本，pod 日志按纯文本返回给控制台，无 XSS 面。
	_, _ = io.WriteString(w, logs)
}

// handleDeployments: GET list (?label=) / POST create / DELETE (?label=).
func (s *server) handleDeployments(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	switch r.Method {
	case http.MethodGet:
		label := r.URL.Query().Get("label")
		deps, err := c.ListDeploymentsByLabel(label)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deployments": deps})
	case http.MethodPost:
		dep, err := c.CreateDeployment(r.Body)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"deployment": dep})
	case http.MethodDelete:
		label := r.URL.Query().Get("label")
		if label == "" {
			writeError(w, http.StatusBadRequest, "bad_request", "label query param required for delete")
			return
		}
		if err := c.DeleteDeploymentsByLabel(label); err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "label": label})
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost, http.MethodDelete)
	}
}

// handleDeploymentByName: /api/kube/deployments/{name}[/scale].
func (s *server) handleDeploymentByName(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/api/kube/deployments/")
	parts := strings.Split(rest, "/")
	name := parts[0]
	if name == "" {
		writeError(w, http.StatusNotFound, "not_found", "deployment name required")
		return
	}
	switch {
	case len(parts) == 1 && r.Method == http.MethodGet:
		dep, err := c.GetDeployment(name)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deployment": dep})
	case len(parts) == 2 && parts[1] == "scale" && r.Method == http.MethodPost:
		var body struct {
			Replicas        int32  `json:"replicas"`
			CurrentReplicas string `json:"currentReplicas"`
			ResourceVersion string `json:"resourceVersion"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON body: "+err.Error())
			return
		}
		if err := c.ScaleDeployment(name, body.CurrentReplicas, body.ResourceVersion, body.Replicas); err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"scaled": true, "name": name, "replicas": body.Replicas})
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

// handleServices: GET list / POST create.
func (s *server) handleServices(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	switch r.Method {
	case http.MethodGet:
		svcs, err := c.ListServices()
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"services": svcs})
	case http.MethodPost:
		svc, err := c.CreateService(r.Body)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"service": svc})
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

// handleServiceByName: /api/kube/services/{name}.
func (s *server) handleServiceByName(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/kube/services/")
	if name == "" {
		writeError(w, http.StatusNotFound, "not_found", "service name required")
		return
	}
	svc, err := c.GetService(name, true)
	if err != nil {
		s.handle(w, r, func() error { return err })
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"service": svc})
}

// handleConfigMap: /api/kube/configmaps/{name}.
func (s *server) handleConfigMap(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/kube/configmaps/")
	if name == "" {
		writeError(w, http.StatusNotFound, "not_found", "configmap name required")
		return
	}
	cm, err := c.GetConfigMap(name, true)
	if err != nil {
		s.handle(w, r, func() error { return err })
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"configMap": cm})
}

// handleNode: /api/kube/nodes/{name} and /api/kube/nodes/{name}/gpu.
func (s *server) handleNode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/api/kube/nodes/")
	parts := strings.Split(rest, "/")
	name := parts[0]
	if name == "" {
		writeError(w, http.StatusNotFound, "not_found", "node name required")
		return
	}
	switch {
	case len(parts) == 1:
		node, err := c.GetNode(name)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"node": node})
	case len(parts) == 2 && parts[1] == "gpu":
		info, err := c.GetNodeGPUInfo(name)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"gpu": info})
	default:
		writeError(w, http.StatusNotFound, "not_found", "unknown node subpath")
	}
}

// handlePVCs: GET /api/kube/pvcs?names=a,b.
func (s *server) handlePVCs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	namesParam := r.URL.Query().Get("names")
	if namesParam == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "names query param required")
		return
	}
	names := splitCSV(namesParam)
	pvcs, err := c.GetPVCs(names)
	if err != nil {
		s.handle(w, r, func() error { return err })
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"pvcs": pvcs})
}

// handleReplicaSets: GET /api/kube/replicasets?label=.
func (s *server) handleReplicaSets(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	label := r.URL.Query().Get("label")
	list, err := c.ListReplicaSetsByLabel(label)
	if err != nil {
		s.handle(w, r, func() error { return err })
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"replicaSets": list})
}

// handleTrainInferJobs: GET list / POST create.
func (s *server) handleTrainInferJobs(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	switch r.Method {
	case http.MethodGet:
		jobs, err := c.ListTrainInferJobs()
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"trainInferJobs": jobs})
	case http.MethodPost:
		job, err := c.CreateTrainInferJob(r.Body)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusCreated, map[string]any{"trainInferJob": job})
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

// handleTrainInferJobByName: /api/kube/traininferjobs/{name}.
func (s *server) handleTrainInferJobByName(w http.ResponseWriter, r *http.Request) {
	c, ok := s.requireClient(w)
	if !ok {
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/kube/traininferjobs/")
	if name == "" {
		writeError(w, http.StatusNotFound, "not_found", "traininferjob name required")
		return
	}
	switch r.Method {
	case http.MethodGet:
		job, err := c.GetTrainInferJob(name)
		if err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"trainInferJob": job})
	case http.MethodDelete:
		if err := c.DeleteTrainInferJob(name); err != nil {
			s.handle(w, r, func() error { return err })
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "name": name})
	default:
		methodNotAllowed(w, http.MethodGet, http.MethodDelete)
	}
}

// ---------------------------------------------------------------------------
// Small utilities
// ---------------------------------------------------------------------------

func parseInt64(s string) (int64, error) {
	var v int64
	if _, err := fmt.Sscanf(s, "%d", &v); err != nil {
		return 0, err
	}
	return v, nil
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

func main() {
	port := flag.Int("port", 8090, "HTTP listen port")
	kubeconfig := flag.String("kubeconfig", "", "path to kubeconfig (empty = in-cluster or default)")
	kubeContext := flag.String("context", "default", "Kubernetes context")
	namespace := flag.String("namespace", "default", "Kubernetes namespace")
	dataDir := flag.String("data-dir", "", "directory for storing cluster config (optional)")
	authToken := flag.String("auth-token", "", "shared-secret bearer token for authentication (empty = read KUBE_API_TOKEN env, or run unauthenticated)")
	flag.Parse()

	// JSON logging to stderr, one object per line.
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// Token resolution: explicit flag wins, then KUBE_API_TOKEN env, then empty
	// (unauthenticated, with a warning).
	token := *authToken
	if token == "" {
		token = os.Getenv("KUBE_API_TOKEN")
	}
	if token == "" {
		log.Warn("kube-api-server running without authentication. Set --auth-token for production.")
	}

	if *dataDir != "" {
		// 0o750：本地集群配置数据目录，无需全局可读（进程以非 root 运行）。
		if err := os.MkdirAll(*dataDir, 0o750); err != nil {
			log.Error("create data-dir failed", "error", err.Error())
		}
	}

	s := newServer(kubeapi.NewClientFromKubeconfig, *kubeconfig, *kubeContext, *namespace, token, log)

	httpServer := &http.Server{
		Addr:              fmt.Sprintf(":%d", *port),
		Handler:           s.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	log.Info("kube-api-server starting", "port", *port, "context", *kubeContext, "namespace", *namespace)

	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("listen failed", "error", err.Error())
			os.Exit(1)
		}
	}()

	// Graceful shutdown on SIGTERM/SIGINT.
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-sigCtx.Done()
	log.Info("shutting down", "reason", sigCtx.Err().Error())

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", "error", err.Error())
		_ = httpServer.Close()
	}
	log.Info("kube-api-server stopped")
}
