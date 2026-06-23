package killer

import (
	"context"
	"math/rand/v2"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	ilog "github.com/nice-pink/deploy-observer/internal/log"
)

// Kill deletes a bounded random subset of eligible pods for the target.
// It logs a kill_event per pod and a kill_execution summary per call.
// When dryRun is true, Delete calls are skipped but log entries still fire.
func Kill(
	ctx context.Context,
	client kubernetes.Interface,
	t Target,
	eligible []corev1.Pod,
	dryRun bool,
) {
	available := len(eligible)
	minHealthy := t.MinHealthyOrDefault()

	want := t.KillPods
	if want == -1 {
		want = available
	}

	maxKill := available - minHealthy
	if maxKill < 0 {
		maxKill = 0
	}

	killN := want
	if killN > maxKill {
		killN = maxKill
	}

	// Log execution summary even when killN==0 (floor protected or no pods).
	defer func() {
		ilog.Info("kill_execution", map[string]any{
			"kind":        t.Kind,
			"target":      t.Name,
			"namespace":   t.Namespace,
			"available":   available,
			"killed":      killN,
			"min_healthy": minHealthy,
			"dry_run":     dryRun,
		})
	}()

	if killN == 0 {
		if available == 0 {
			ilog.Warn("kill_no_pods", map[string]any{
				"kind": t.Kind, "target": t.Name, "namespace": t.Namespace,
			})
		}
		return
	}

	// Random subset: clone to avoid mutating the caller's slice.
	chosen := slices.Clone(eligible)
	rand.Shuffle(len(chosen), func(i, j int) { chosen[i], chosen[j] = chosen[j], chosen[i] })
	chosen = chosen[:killN]

	for _, pod := range chosen {
		pod := pod
		ts := time.Now().UTC().Format(time.RFC3339)

		ilog.Info("kill_event", map[string]any{
			"pod":       pod.Name,
			"namespace": pod.Namespace,
			"kind":      t.Kind,
			"target":    t.Name,
			"timestamp": ts,
			"dry_run":   dryRun,
		})

		if dryRun {
			continue
		}

		err := client.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{})
		if err != nil {
			if errors.IsNotFound(err) || errors.IsConflict(err) {
				ilog.Debug("kill_pod_skipped", map[string]any{
					"pod": pod.Name, "namespace": pod.Namespace, "reason": err.Error(),
				})
				continue
			}
			ilog.Warn("kill_pod_error", map[string]any{
				"pod": pod.Name, "namespace": pod.Namespace, "error": err.Error(),
			})
			continue
		}
		podsKilledTotal.WithLabelValues(t.Kind, pod.Namespace, t.Name).Inc()
	}
}
