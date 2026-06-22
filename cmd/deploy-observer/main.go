// Command deploy-observer watches Kubernetes workloads for new rollouts and
// executes playbook scripts once per detected rollout, after the resource
// reaches a healthy state.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/workqueue"

	"github.com/nice-pink/deploy-observer/internal/config"
	"github.com/nice-pink/deploy-observer/internal/detector"
	"github.com/nice-pink/deploy-observer/internal/env"
	"github.com/nice-pink/deploy-observer/internal/events"
	"github.com/nice-pink/deploy-observer/internal/executor"
	ilog "github.com/nice-pink/deploy-observer/internal/log"
	"github.com/nice-pink/deploy-observer/internal/metrics"
	"github.com/nice-pink/deploy-observer/internal/watcher"
	"github.com/nice-pink/deploy-observer/internal/worker"
)

func main() {
	var (
		configPath    = flag.String("config", "", "Path to config YAML (required)")
		playbookPath  = flag.String("playbook", "", "Path to playbook YAML (required)")
		metricsAddr   = flag.String("metrics-addr", ":9090", "Metrics/health listen address")
		logLevel      = flag.String("log-level", "info", "debug|info|warn|error")
		kubeconfig    = flag.String("kubeconfig", "", "Kubeconfig path; empty = in-cluster")
		shutdownGrace = flag.Duration("shutdown-grace", 30*time.Second, "Drain timeout for in-flight work on SIGTERM")
	)
	flag.Parse()

	ilog.SetLevel(*logLevel)

	if *configPath == "" || *playbookPath == "" {
		fmt.Fprintln(os.Stderr, "error: --config and --playbook are required")
		flag.Usage()
		os.Exit(1)
	}

	// Load and validate config + playbook.
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		ilog.Fatal("config_validation_error", map[string]any{"error": err.Error()})
	}

	pb, err := config.LoadPlaybook(*playbookPath, cfg)
	if err != nil {
		ilog.Fatal("config_validation_error", map[string]any{"error": err.Error()})
	}
	pbIndex := config.PlaybookIndex(pb)

	ilog.Info("observer_started", map[string]any{
		"config_path":    *configPath,
		"playbook_path":  *playbookPath,
		"resource_count": len(cfg.Resources),
	})

	// Build Kubernetes clients.
	restCfg, err := buildRestConfig(*kubeconfig)
	if err != nil {
		ilog.Fatal("config_validation_error", map[string]any{"error": fmt.Sprintf("build kubeconfig: %v", err)})
	}

	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		ilog.Fatal("config_validation_error", map[string]any{"error": fmt.Sprintf("build kube client: %v", err)})
	}

	dynClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		ilog.Fatal("config_validation_error", map[string]any{"error": fmt.Sprintf("build dynamic client: %v", err)})
	}

	// Start metrics server.
	metricsSrv := metrics.NewServer(*metricsAddr)
	go func() {
		if err := metricsSrv.Serve(); err != nil {
			ilog.Error("metrics_server_error", map[string]any{"error": err.Error()})
		}
	}()

	// Root context cancelled on signal.
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	// Shared work queue.
	queue := workqueue.NewRateLimitingQueue(workqueue.DefaultControllerRateLimiter())

	// Build watchers.
	w, err := watcher.New(client, dynClient, cfg.Resources, queue)
	if err != nil {
		ilog.Fatal("config_validation_error", map[string]any{"error": fmt.Sprintf("build watcher: %v", err)})
	}

	// Stop channel closed when root context is cancelled.
	stopCh := make(chan struct{})
	go func() {
		<-rootCtx.Done()
		close(stopCh)
	}()

	// Start informers and wait for sync.
	w.Start(stopCh)
	if !w.WaitForCacheSync(stopCh) {
		ilog.Fatal("config_validation_error", map[string]any{"error": "informer cache sync failed or stopped"})
	}

	// Build shared components.
	store := detector.NewStore()
	det := detector.New(store, w.CRInformers)
	envResolver := env.New(client)
	exec := executor.New(client)

	// Event emitter.
	broadcaster := events.NewBroadcaster(client)
	defer broadcaster.Shutdown()
	emitter := events.New(broadcaster, scheme.Scheme)

	// Single seed pass — records current revisions without emitting events.
	seedResources := make([]detector.SeedResource, 0, len(cfg.Resources))
	for _, r := range cfg.Resources {
		key := r.Key()
		kind := r.Kind
		getter := w.ObjectGetters[key]
		seedResources = append(seedResources, detector.NewSeedResource(key, kind, getter))
	}
	transient := det.SeedAll(rootCtx, seedResources)
	if len(transient) > 0 {
		ilog.Info("seed_transient_resources", map[string]any{"count": len(transient)})
	}

	// Start one worker goroutine per configured resource.
	workerDone := make(chan struct{}, len(cfg.Resources))
	for _, r := range cfg.Resources {
		r := r
		entry := pbIndex[r.Key()]
		wk := worker.New(
			r,
			entry,
			queue,
			det,
			w.ObjectGetters[r.Key()],
			envResolver,
			exec,
			emitter,
		)
		go func() {
			wk.Run(rootCtx)
			workerDone <- struct{}{}
		}()
	}

	// Mark /readyz ready — after workers are started per spec ordering.
	metricsSrv.MarkSynced()

	// Wait for signal.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	sig := <-sigCh
	ilog.Info("observer_stopping", map[string]any{
		"signal":      sig.String(),
		"queue_depth": queue.Len(),
	})

	queue.ShutDown()
	rootCancel()

	// Drain workers up to shutdownGrace.
	drainCtx, drainCancel := context.WithTimeout(context.Background(), *shutdownGrace)
	defer drainCancel()

	drainDone := make(chan struct{})
	go func() {
		for range cfg.Resources {
			<-workerDone
		}
		close(drainDone)
	}()

	select {
	case <-drainDone:
		ilog.Info("observer_stopped", nil)
	case <-drainCtx.Done():
		ilog.Warn("shutdown_grace_exceeded", map[string]any{"grace": shutdownGrace.String()})
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = metricsSrv.Shutdown(shutdownCtx)
}

// buildRestConfig resolves a *rest.Config from kubeconfig path or in-cluster.
func buildRestConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	cfg, err := rest.InClusterConfig()
	if err == nil {
		return cfg, nil
	}
	// Fall back to default kubeconfig for local development.
	return clientcmd.BuildConfigFromFlags("", clientcmd.RecommendedHomeFile)
}
