// Package worker processes workqueue keys: detect revision → wait healthy →
// resolve env → run script → emit events and metrics.
//
// One goroutine is started per configured resource key (after WaitForCacheSync).
// The goroutine reads from a shared RateLimitingQueue but only processes items
// matching its own key, ensuring per-resource serialization without blocking
// other resources.
package worker

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/workqueue"

	"github.com/nice-pink/deploy-observer/internal/config"
	"github.com/nice-pink/deploy-observer/internal/detector"
	"github.com/nice-pink/deploy-observer/internal/env"
	"github.com/nice-pink/deploy-observer/internal/events"
	"github.com/nice-pink/deploy-observer/internal/executor"
	"github.com/nice-pink/deploy-observer/internal/health"
	ilog "github.com/nice-pink/deploy-observer/internal/log"
	"github.com/nice-pink/deploy-observer/internal/metrics"
	"github.com/nice-pink/deploy-observer/internal/notify"
)

// Worker processes a single resource key from the shared work queue.
type Worker struct {
	key      string
	resource config.ResourceConfig
	entry    *config.PlaybookEntry // nil if no playbook for this resource

	queue      workqueue.RateLimitingInterface
	det        *detector.Detector
	getObj     func() (interface{}, error)
	envRes     *env.Resolver
	exec       *executor.Executor
	emitter    *events.Emitter
	notifier   *notify.Notifier
	clusterID  string // from CLUSTER_ID env; surfaced in TemplateData
	observerID string // from OBSERVER_ID env; surfaced in TemplateData
}

// New creates a Worker for the given resource.
func New(
	resource config.ResourceConfig,
	entry *config.PlaybookEntry,
	queue workqueue.RateLimitingInterface,
	det *detector.Detector,
	getObj func() (interface{}, error),
	envRes *env.Resolver,
	exec *executor.Executor,
	emitter *events.Emitter,
	notifier *notify.Notifier,
	clusterID, observerID string,
) *Worker {
	return &Worker{
		key:        resource.Key(),
		resource:   resource,
		entry:      entry,
		queue:      queue,
		det:        det,
		getObj:     getObj,
		envRes:     envRes,
		exec:       exec,
		emitter:    emitter,
		notifier:   notifier,
		clusterID:  clusterID,
		observerID: observerID,
	}
}

// Run blocks, processing queue items for this worker's key until ctx is done
// or the queue is shut down.
func (w *Worker) Run(ctx context.Context) {
	for {
		item, shutdown := w.queue.Get()
		if shutdown {
			return
		}
		key, ok := item.(string)
		if !ok || key != w.key {
			// Not our key — put it back so another worker can pick it up.
			w.queue.Done(item)
			if ok && key != w.key {
				// Re-add so the correct worker sees it.
				w.queue.Add(key)
			}
			continue
		}

		retry, err := w.process(ctx)
		if err != nil {
			ilog.Error("worker_process_error", map[string]any{
				"kind": w.resource.Kind, "namespace": w.resource.Namespace,
				"name": w.resource.Name, "error": err.Error(),
			})
			// Rate-limit on errors; Done releases the processing slot.
			w.queue.AddRateLimited(key)
		} else if retry {
			// Transient condition (object not in cache, DaemonSet controller lag):
			// re-enqueue with backoff. Do NOT call Forget — that would reset
			// the rate limiter and allow an immediate retry.
			w.queue.AddRateLimited(key)
		} else {
			// Reset backoff on success so subsequent events are not rate-limited.
			w.queue.Forget(item)
		}
		w.queue.Done(item)

		// If context is cancelled, drain and exit.
		select {
		case <-ctx.Done():
			return
		default:
		}
	}
}

// process runs the full detect → health → env → script pipeline for one
// dequeued event.  It returns (retry, err): retry=true means the caller should
// re-enqueue with rate-limited backoff (transient condition, not an error);
// a non-nil err means a hard failure that should also be rate-limited.
func (w *Worker) process(ctx context.Context) (retry bool, err error) {
	kind := w.resource.Kind
	ns := w.resource.Namespace
	name := w.resource.Name

	// Retrieve current object from informer cache.
	// getObj/detect errors do NOT fire Notify (no revision context).
	obj, err := w.getObj()
	if err != nil {
		return false, fmt.Errorf("get object: %w", err)
	}
	if obj == nil {
		// Object not found in cache yet — transient, re-enqueue with backoff.
		return true, nil
	}

	// Detect revision.
	result, err := w.det.Process(ctx, w.key, kind, obj)
	if err != nil {
		return false, fmt.Errorf("detect: %w", err)
	}

	switch result.Outcome {
	case detector.OutcomeNoChange:
		return false, nil
	case detector.OutcomeSeeded:
		// Startup seed — no event.
		return false, nil
	case detector.OutcomeTransient:
		// Re-enqueue with backoff (DaemonSet controller lag).
		return true, nil
	case detector.OutcomeNewRollout:
		// fall through to pipeline
	}

	revisionID := result.CurrentID
	prevRevisionID := result.PreviousID

	ilog.Info("rollout_detected", map[string]any{
		"kind": kind, "namespace": ns, "name": name,
		"revision_id": revisionID, "previous_revision_id": prevRevisionID,
	})
	metrics.RolloutDetectedTotal.WithLabelValues(kind, ns, name).Inc()

	// Emit RolloutDetected k8s event.
	if ro, ok := obj.(runtime.Object); ok {
		w.emitter.RolloutDetected(ro, kind, ns, name, revisionID)
	}

	// No playbook configured — watch only.
	if w.entry == nil {
		return false, nil
	}

	// Wait for healthy.
	healthTimeout := w.resource.HealthTimeout.D()
	ilog.Info("health_wait_started", map[string]any{
		"kind": kind, "namespace": ns, "name": name,
		"revision_id": revisionID, "timeout": healthTimeout.String(),
	})
	healthStart := time.Now()

	healthErr := health.WaitHealthy(ctx, kind, healthTimeout, w.getObj)
	waitDur := time.Since(healthStart)

	if healthErr != nil {
		if _, isTimeout := healthErr.(health.ErrTimeout); isTimeout {
			ilog.Warn("health_timeout", map[string]any{
				"kind": kind, "namespace": ns, "name": name,
				"revision_id": revisionID, "timeout": healthTimeout.String(),
			})
			metrics.HealthWaitDuration.WithLabelValues(kind, ns, name, "timeout").Observe(waitDur.Seconds())
			if ro, ok := obj.(runtime.Object); ok {
				w.emitter.HealthTimeout(ro, kind, ns, name, healthTimeout.String())
			}
			w.notifier.Notify(w.key, notify.EventTimeout, notify.TemplateData{
				Kind: kind, Namespace: ns, Name: name,
				RevisionID:      revisionID,
				Event:           string(notify.EventTimeout),
				DurationSeconds: waitDur.Seconds(),
				ErrorMessage:    healthErr.Error(),
				ClusterID:       w.clusterID,
				ObserverID:      w.observerID,
			})
		} else {
			metrics.HealthWaitDuration.WithLabelValues(kind, ns, name, "error").Observe(waitDur.Seconds())
			w.notifier.Notify(w.key, notify.EventError, notify.TemplateData{
				Kind: kind, Namespace: ns, Name: name,
				RevisionID:   revisionID,
				Event:        string(notify.EventError),
				ErrorMessage: healthErr.Error(),
				ClusterID:    w.clusterID,
				ObserverID:   w.observerID,
			})
		}
		return false, healthErr
	}

	metrics.HealthWaitDuration.WithLabelValues(kind, ns, name, "healthy").Observe(waitDur.Seconds())
	ilog.Info("resource_healthy", map[string]any{
		"kind": kind, "namespace": ns, "name": name,
		"revision_id": revisionID, "wait_duration_seconds": waitDur.Seconds(),
	})
	if ro, ok := obj.(runtime.Object); ok {
		w.emitter.ResourceHealthy(ro, kind, ns, name)
	}

	// Resolve environment variables.
	envStart := time.Now()
	containerName := w.entry.Container
	envVars, envErr := w.envRes.Resolve(ctx, kind, obj, containerName)
	envDur := time.Since(envStart)

	if envErr != nil {
		metrics.EnvResolveDuration.WithLabelValues(kind, ns, name, "failure").Observe(envDur.Seconds())
		metrics.ScriptErrorTotal.WithLabelValues(kind, ns, name, "env_resolve_failed").Inc()
		ilog.Error("env_resolve_error", map[string]any{
			"kind": kind, "namespace": ns, "name": name, "error": envErr.Error(),
		})
		if ro, ok := obj.(runtime.Object); ok {
			w.emitter.ScriptError(ro, kind, ns, name, "env_resolve_failed", envErr.Error())
		}
		w.notifier.Notify(w.key, notify.EventError, notify.TemplateData{
			Kind: kind, Namespace: ns, Name: name,
			RevisionID:   revisionID,
			Event:        string(notify.EventError),
			ErrorMessage: envErr.Error(),
			ClusterID:    w.clusterID,
			ObserverID:   w.observerID,
		})
		return false, nil // abort this event; revision already stored as handled
	}
	metrics.EnvResolveDuration.WithLabelValues(kind, ns, name, "success").Observe(envDur.Seconds())

	// Run script.
	scriptSource := "inline"
	if w.entry.Script.ConfigMapRef != nil {
		cm := w.entry.Script.ConfigMapRef
		scriptSource = fmt.Sprintf("configmap/%s/%s[%s]", cm.Namespace, cm.Name, cm.Key)
	}
	ilog.Info("script_started", map[string]any{
		"kind": kind, "namespace": ns, "name": name,
		"revision_id": revisionID, "script_source": scriptSource,
		"timeout": w.entry.ScriptTimeout.D().String(),
	})

	runResult, runErr := w.exec.Run(ctx, w.entry, envVars)

	if runErr != nil {
		// Distinguish script-read, timeout, shutdown, and generic exec errors.
		switch {
		case isScriptReadError(runErr):
			re := runErr.(*executor.ScriptReadError)
			metrics.ScriptErrorTotal.WithLabelValues(kind, ns, name, "script_read_failed").Inc()
			ilog.Error("script_read_error", map[string]any{
				"kind": kind, "namespace": ns, "name": name,
				"source": re.Source, "error": re.Cause.Error(),
			})
			if ro, ok := obj.(runtime.Object); ok {
				w.emitter.ScriptError(ro, kind, ns, name, "script_read_failed", re.Error())
			}
			w.notifier.Notify(w.key, notify.EventError, notify.TemplateData{
				Kind: kind, Namespace: ns, Name: name,
				RevisionID:   revisionID,
				Event:        string(notify.EventError),
				ErrorMessage: runErr.Error(),
				ClusterID:    w.clusterID,
				ObserverID:   w.observerID,
			})
		default:
			reason := "exec_failed"
			if _, isTO := runErr.(*executor.TimeoutError); isTO {
				reason = "timeout"
			}
			if ctx.Err() != nil {
				reason = "shutdown"
			}
			metrics.ScriptErrorTotal.WithLabelValues(kind, ns, name, reason).Inc()
			ilog.Error("script_exec_error", map[string]any{
				"kind": kind, "namespace": ns, "name": name,
				"revision_id": revisionID, "reason": reason, "error": runErr.Error(),
			})
			if ro, ok := obj.(runtime.Object); ok {
				w.emitter.ScriptError(ro, kind, ns, name, reason, runErr.Error())
			}
			// Shutdown-reason scripts do NOT fire Notify (intentionally silenced).
			if reason != "shutdown" {
				var dur float64
				if te, isTO := runErr.(*executor.TimeoutError); isTO {
					dur = te.Duration.Seconds()
				}
				w.notifier.Notify(w.key, notify.EventError, notify.TemplateData{
					Kind: kind, Namespace: ns, Name: name,
					RevisionID:      revisionID,
					Event:           string(notify.EventError),
					DurationSeconds: dur,
					ErrorMessage:    runErr.Error(),
					ClusterID:       w.clusterID,
					ObserverID:      w.observerID,
				})
			}
		}
		return false, nil
	}

	dur := runResult.Duration

	if runResult.ExitCode == 0 {
		metrics.ScriptSuccessTotal.WithLabelValues(kind, ns, name).Inc()
		metrics.ScriptDuration.WithLabelValues(kind, ns, name, "success").Observe(dur.Seconds())
		ilog.Info("script_success", map[string]any{
			"kind": kind, "namespace": ns, "name": name,
			"revision_id": revisionID, "exit_code": 0,
			"duration_seconds": dur.Seconds(),
		})
		if ro, ok := obj.(runtime.Object); ok {
			w.emitter.ScriptSucceeded(ro, kind, ns, name)
		}
		w.notifier.Notify(w.key, notify.EventSuccess, notify.TemplateData{
			Kind: kind, Namespace: ns, Name: name,
			RevisionID:      revisionID,
			Event:           string(notify.EventSuccess),
			DurationSeconds: dur.Seconds(),
			ClusterID:       w.clusterID,
			ObserverID:      w.observerID,
		})
	} else {
		metrics.ScriptFailureTotal.WithLabelValues(kind, ns, name).Inc()
		metrics.ScriptDuration.WithLabelValues(kind, ns, name, "failure").Observe(dur.Seconds())
		ilog.Error("script_failure", map[string]any{
			"kind": kind, "namespace": ns, "name": name,
			"revision_id": revisionID, "exit_code": runResult.ExitCode,
			"duration_seconds": dur.Seconds(), "stderr_tail": tail(runResult.Stderr, 256),
		})
		if ro, ok := obj.(runtime.Object); ok {
			w.emitter.ScriptFailed(ro, kind, ns, name, runResult.ExitCode, runResult.Stderr)
		}
		w.notifier.Notify(w.key, notify.EventFailure, notify.TemplateData{
			Kind: kind, Namespace: ns, Name: name,
			RevisionID:      revisionID,
			Event:           string(notify.EventFailure),
			ExitCode:        runResult.ExitCode,
			DurationSeconds: dur.Seconds(),
			StderrTail:      tail(runResult.Stderr, 256),
			ClusterID:       w.clusterID,
			ObserverID:      w.observerID,
		})
	}

	return false, nil
}

// isScriptReadError reports whether err is a *executor.ScriptReadError.
func isScriptReadError(err error) bool {
	_, ok := err.(*executor.ScriptReadError)
	return ok
}

// tail returns up to n trailing characters of s.
func tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}
