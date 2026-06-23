// Command pod-killer periodically deletes pods of configured workloads to
// exercise resilience (restart behavior, PDBs, failover, alerting).
// Each runbook target gets an independent scheduler goroutine.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/nice-pink/deploy-observer/internal/killer"
	"github.com/nice-pink/deploy-observer/internal/kube"
	ilog "github.com/nice-pink/deploy-observer/internal/log"
)

const version = "v0"

func main() {
	var (
		runbookPath = flag.String("runbook", "", "Path to runbook YAML (required)")
		dryRun      = flag.Bool("dry-run", false, "Log intended kills; delete nothing")
		kubeconfig  = flag.String("kubeconfig", "", "Kubeconfig path; empty = in-cluster")
		logLevel    = flag.String("log-level", "info", "debug|info|warn|error")
		metricsAddr = flag.String("metrics-addr", ":9090", "Listen address for /healthz (and optional /metrics)")
	)
	flag.Parse()

	ilog.SetLevel(*logLevel)

	if *runbookPath == "" {
		fmt.Fprintln(os.Stderr, "error: --runbook is required")
		flag.Usage()
		os.Exit(1)
	}

	// Resolve own namespace — used to prevent targeting the pod-killer's own namespace.
	ownNS, err := resolveOwnNamespace(*kubeconfig)
	if err != nil {
		ilog.Fatal("pod_killer_startup_error", map[string]any{
			"error": fmt.Sprintf("resolve own namespace: %v", err),
		})
	}

	// Load and validate runbook.
	rb, err := killer.LoadRunbook(*runbookPath, ownNS)
	if err != nil {
		ilog.Fatal("pod_killer_startup_error", map[string]any{"error": err.Error()})
	}

	ilog.Info("pod_killer_start", map[string]any{
		"targets": len(rb.Targets),
		"dry_run": *dryRun,
		"version": version,
	})

	// Build Kubernetes clients.
	typedClient, dynClient, err := kube.NewClients(*kubeconfig)
	if err != nil {
		ilog.Fatal("pod_killer_startup_error", map[string]any{
			"error": fmt.Sprintf("build kube clients: %v", err),
		})
	}

	// Root context cancelled on signal.
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	// Start per-target scheduler goroutines; wg drains on ctx cancel.
	wg := killer.RunSchedulers(rootCtx, typedClient, dynClient, rb.Targets, *dryRun)

	// Serve /healthz (process-alive liveness) and /metrics (Prometheus).
	srv := serveHTTP(*metricsAddr)

	// Wait for SIGTERM or SIGINT.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	sig := <-sigCh

	ilog.Info("pod_killer_stopping", map[string]any{"signal": sig.String()})

	// Cancel context → schedulers return promptly from their select.
	rootCancel()
	wg.Wait()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = srv.Shutdown(shutdownCtx)
	ilog.Info("pod_killer_stopped", nil)
}

// serveHTTP starts a minimal HTTP server in a goroutine and returns it.
// GET /healthz → 200 "ok" (process-alive liveness signal).
// GET /metrics → Prometheus exposition (incl. pod_killer_pods_killed_total).
func serveHTTP(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "ok")
	})
	mux.Handle("/metrics", promhttp.Handler())
	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			ilog.Error("healthz_server_error", map[string]any{"error": err.Error()})
		}
	}()
	return srv
}

// resolveOwnNamespace returns the namespace the process is running in.
//
// In-cluster (SA token directory is present): reads the ServiceAccount namespace
// file. Any error is fatal — the spec requires FATAL, not fallback, so an
// in-cluster deployment with a broken mount cannot silently weaken the
// own-namespace deny-list.
//
// Out-of-cluster (no SA token directory): reads the kubeconfig to detect a
// local dry-run session and returns "default" as the own namespace, which
// prevents accidentally targeting the "default" namespace.
//
// Returns an error (caller → FATAL) if neither path resolves.
func resolveOwnNamespace(kubeconfigPath string) (string, error) {
	const saDir = "/var/run/secrets/kubernetes.io/serviceaccount"
	const nsFile = saDir + "/namespace"

	// Detect in-cluster by the presence of the SA directory.
	// In-cluster: any read error on the namespace file is fatal — we must not
	// fall through to "default" and silently weaken the own-namespace guard.
	if _, err := os.Stat(saDir); err == nil {
		data, err := os.ReadFile(nsFile)
		if err != nil {
			return "", fmt.Errorf("in-cluster: read SA namespace file %q: %w", nsFile, err)
		}
		ns := strings.TrimSpace(string(data))
		if ns == "" {
			return "", fmt.Errorf("in-cluster: SA namespace file %q is empty", nsFile)
		}
		return ns, nil
	}

	// Out-of-cluster / local development: read kubeconfig to confirm a real
	// kubeconfig is present, then return "default" as the own namespace.
	if kubeconfigPath == "" {
		kubeconfigPath = os.Getenv("KUBECONFIG")
	}
	if kubeconfigPath == "" {
		home, _ := os.UserHomeDir()
		if home != "" {
			kubeconfigPath = home + "/.kube/config"
		}
	}

	if kubeconfigPath != "" {
		if data, err := os.ReadFile(kubeconfigPath); err == nil && len(data) > 0 {
			// Out-of-cluster: we cannot determine the exact context namespace without
			// parsing the kubeconfig, so we use "default" as the own-namespace guard.
			// This prevents accidentally targeting the "default" namespace in dry-run.
			return "default", nil
		}
	}

	return "", fmt.Errorf("could not determine own namespace: not in-cluster and no kubeconfig available; use --kubeconfig or run in-cluster")
}
