package killer

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	ilog "github.com/nice-pink/deploy-observer/internal/log"
)

// RunSchedulers starts one goroutine per target and returns a WaitGroup that
// drains to zero once all goroutines have returned (after ctx is cancelled).
func RunSchedulers(
	ctx context.Context,
	client kubernetes.Interface,
	dynClient dynamic.Interface,
	targets []Target,
	dryRun bool,
) *sync.WaitGroup {
	var wg sync.WaitGroup
	for _, t := range targets {
		t := t
		wg.Add(1)
		go func() {
			defer wg.Done()
			runScheduler(ctx, client, dynClient, t, dryRun)
		}()
	}
	return &wg
}

// runScheduler is the per-target goroutine.  It uses a sleep-first loop so the
// first execution does not fire at time zero.
func runScheduler(
	ctx context.Context,
	client kubernetes.Interface,
	dynClient dynamic.Interface,
	t Target,
	dryRun bool,
) {
	for {
		delay := jitteredDelay(t)

		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
			// proceed to probability roll
		case <-ctx.Done():
			timer.Stop()
			return
		}

		if rand.IntN(100) >= t.Probability {
			ilog.Debug("kill_skipped_probability", map[string]any{
				"kind": t.Kind, "target": t.Name, "namespace": t.Namespace,
				"probability": t.Probability,
			})
			continue
		}

		pods, err := EligiblePods(ctx, client, dynClient, t)
		if err != nil {
			ilog.Warn("kill_selector_error", map[string]any{
				"kind": t.Kind, "target": t.Name, "namespace": t.Namespace,
				"error": err.Error(),
			})
			continue
		}

		Kill(ctx, client, t, pods, dryRun)
	}
}

// jitteredDelay returns interval + uniform jitter in [-jitter, +jitter].
// When jitter is 0 the delay equals interval exactly.
func jitteredDelay(t Target) time.Duration {
	j := int64(t.Jitter.D())
	if j == 0 {
		return t.Interval.D()
	}
	// rand.Int64N(n) returns [0, n) — shift to [-j, +j].
	off := rand.Int64N(2*j+1) - j
	return t.Interval.D() + time.Duration(off)
}
