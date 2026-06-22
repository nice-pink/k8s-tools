// Package metrics registers and exposes Prometheus metrics and serves
// /metrics, /healthz, and /readyz on a single net/http listener.
package metrics

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metric name constants (must match the spec exactly).
const (
	nsPrefix = "deploy_observer"
)

var (
	RolloutDetectedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: nsPrefix,
		Name:      "rollout_detected_total",
		Help:      "New revisions detected.",
	}, []string{"kind", "namespace", "name"})

	HealthWaitDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: nsPrefix,
		Name:      "health_wait_duration_seconds",
		Help:      "Wait time to healthy.",
		Buckets:   []float64{10, 30, 60, 120, 300, 600, 900},
	}, []string{"kind", "namespace", "name", "result"})

	ScriptSuccessTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: nsPrefix,
		Name:      "script_success_total",
		Help:      "Script exit 0.",
	}, []string{"kind", "namespace", "name"})

	ScriptFailureTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: nsPrefix,
		Name:      "script_failure_total",
		Help:      "Script non-zero exit (script logic failure).",
	}, []string{"kind", "namespace", "name"})

	ScriptErrorTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: nsPrefix,
		Name:      "script_error_total",
		Help:      "Failure before/around execution (infrastructure, not script logic).",
	}, []string{"kind", "namespace", "name", "reason"})

	ScriptDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: nsPrefix,
		Name:      "script_duration_seconds",
		Help:      "Script wall-clock.",
		Buckets:   []float64{1, 5, 15, 30, 60, 120, 300},
	}, []string{"kind", "namespace", "name", "result"})

	EnvResolveDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: nsPrefix,
		Name:      "env_resolve_duration_seconds",
		Help:      "Env resolution time.",
		Buckets:   []float64{0.1, 0.5, 1, 5},
	}, []string{"kind", "namespace", "name", "result"})

	InformerSynced = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: nsPrefix,
		Name:      "informer_synced",
		Help:      "1 when the (kind,namespace) informer is synced, 0 on de-sync.",
	}, []string{"kind", "namespace"})
)

func init() {
	prometheus.MustRegister(
		RolloutDetectedTotal,
		HealthWaitDuration,
		ScriptSuccessTotal,
		ScriptFailureTotal,
		ScriptErrorTotal,
		ScriptDuration,
		EnvResolveDuration,
		InformerSynced,
	)
}

// Server hosts /metrics, /healthz, and /readyz.
type Server struct {
	addr   string
	synced atomic.Bool
	srv    *http.Server
}

// NewServer creates a metrics server bound to addr (e.g. ":9090").
func NewServer(addr string) *Server {
	return &Server{addr: addr}
}

// MarkSynced flips /readyz to 200.
func (s *Server) MarkSynced() { s.synced.Store(true) }

// Start registers handlers and begins listening.  It returns immediately;
// the server runs in a goroutine.  Call Shutdown to stop gracefully.
// Serve blocks until the listener closes; intended to be called as a goroutine.
func (s *Server) Serve() error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)

	s.srv = &http.Server{
		Addr:    s.addr,
		Handler: mux,
	}
	return s.srv.ListenAndServe()
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.srv == nil {
		return nil
	}
	return s.srv.Shutdown(ctx)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, "ok")
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	if s.synced.Load() {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "ready")
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	fmt.Fprint(w, "not ready")
}
