package notify

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nice-pink/slack-app/pkg/send"

	ilog "github.com/nice-pink/deploy-observer/internal/log"
)

// EventType identifies a notification event.
type EventType string

const (
	EventSuccess EventType = "success"
	EventFailure EventType = "failure"
	EventError   EventType = "error"
	EventTimeout EventType = "timeout"
)

// colorFor returns the Slack attachment color for an event.
func colorFor(e EventType) string {
	switch e {
	case EventSuccess:
		return "good"
	case EventFailure, EventError:
		return "danger"
	case EventTimeout:
		return "warning"
	default:
		return ""
	}
}

// errDispatchTimeout is a sentinel used inside dispatch when a send attempt
// times out at the 10 s deadline.
var errDispatchTimeout = errors.New("send timeout")

const (
	semCap      = 16
	sendTimeout = 10 * time.Second
	maxAttempts = 3
)

// Notifier dispatches Slack notifications asynchronously.
// It is safe for concurrent use. A nil-client Notifier is a no-op.
type Notifier struct {
	client   *send.Client
	configs  map[string]map[EventType]*ResolvedConfig
	sem      chan struct{}
	wg       sync.WaitGroup
	mu       sync.Mutex
	shutdown bool
	lastSent map[string]time.Time // throttleKey → last send time; guarded by mu
}

// New returns a Notifier.  Returns a no-op Notifier if client is nil or configs
// is empty — Notify and Shutdown are both safe to call on a no-op.
func New(client *send.Client, configs map[string]map[EventType]*ResolvedConfig) *Notifier {
	return &Notifier{
		client:   client,
		configs:  configs,
		sem:      make(chan struct{}, semCap),
		lastSent: make(map[string]time.Time),
	}
}

// Notify fires a notification for (key, event) asynchronously.
// It never blocks and never panics; failures are recorded as metrics/logs.
func (n *Notifier) Notify(key string, event EventType, data TemplateData) {
	// No-op guard: nil client or empty configs.
	if n.client == nil || len(n.configs) == 0 {
		return
	}

	// 1. Config lookup.
	evMap, ok := n.configs[key]
	if !ok {
		incTotal(string(event), "skipped")
		return
	}
	cfg, ok := evMap[event]
	if !ok || cfg == nil {
		incTotal(string(event), "skipped")
		return
	}

	// 2. MinInterval throttle check.
	if cfg.MinInterval > 0 {
		throttleKey := key + "|" + string(event)
		n.mu.Lock()
		last, exists := n.lastSent[throttleKey]
		if exists && time.Since(last) < cfg.MinInterval {
			n.mu.Unlock()
			ilog.Debug("slack_notify_skipped", map[string]any{
				"kind": data.Kind, "namespace": data.Namespace, "name": data.Name,
				"event": string(event), "reason": "throttled",
			})
			incTotal(string(event), "throttled")
			return
		}
		n.mu.Unlock()
	}

	// 3. Non-blocking semaphore acquire.
	select {
	case n.sem <- struct{}{}:
	default:
		ilog.Debug("slack_notify_skipped", map[string]any{
			"kind": data.Kind, "namespace": data.Namespace, "name": data.Name,
			"event": string(event), "reason": "dropped",
		})
		incTotal(string(event), "dropped")
		return
	}

	// 4. Under mu: check shutdown; wg.Add + record lastSent while still locked.
	throttleKey := key + "|" + string(event)
	n.mu.Lock()
	if n.shutdown {
		n.mu.Unlock()
		<-n.sem // release the slot
		incTotal(string(event), "dropped")
		return
	}
	n.wg.Add(1)
	n.lastSent[throttleKey] = time.Now()
	n.mu.Unlock()

	// 5. Spawn dispatch goroutine.
	go n.dispatch(cfg, event, data)
}

// Shutdown waits for all in-flight dispatch goroutines to complete, bounded
// by ctx.  After Shutdown returns, no further dispatches are started.
// Idempotent: safe to call multiple times.
func (n *Notifier) Shutdown(ctx context.Context) error {
	n.mu.Lock()
	n.shutdown = true
	n.mu.Unlock()

	done := make(chan struct{})
	go func() {
		n.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// dispatch renders the template once, then attempts up to maxAttempts sends
// with per-attempt 10 s timeouts and backoff sleeps between retries.
func (n *Notifier) dispatch(cfg *ResolvedConfig, event EventType, data TemplateData) {
	defer n.wg.Done()
	defer func() { <-n.sem }() // release semaphore slot

	start := time.Now()

	// Set Timestamp at send time (RFC3339 UTC), as specified.
	data.Timestamp = time.Now().UTC().Format(time.RFC3339)

	// Render template once before the retry loop.
	text, err := renderTemplate(cfg.Template, data)
	if err != nil {
		ilog.Warn("slack_notify_failed", map[string]any{
			"kind": data.Kind, "namespace": data.Namespace, "name": data.Name,
			"event": string(event), "channel": cfg.Channel,
			"attempts": 0, "error": err.Error(),
		})
		incTotal(string(event), "failed")
		obsDuration(string(event), "failed", time.Since(start).Seconds())
		return
	}

	header := fmt.Sprintf("%s/%s/%s [%s]", data.Kind, data.Namespace, data.Name, string(event))
	color := colorFor(event)

	backoffs := []time.Duration{0, time.Second, 2 * time.Second}
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if attempt > 1 {
			time.Sleep(backoffs[attempt-1])
		}

		resultCh := make(chan error, 1)
		go func() {
			resultCh <- n.client.Send(header, text, color, cfg.Channel)
		}()

		select {
		case sendErr := <-resultCh:
			if sendErr == nil {
				// Success.
				dur := time.Since(start).Seconds()
				ilog.Info("slack_notify_sent", map[string]any{
					"kind": data.Kind, "namespace": data.Namespace, "name": data.Name,
					"event": string(event), "channel": cfg.Channel,
					"attempt": attempt, "duration_seconds": dur,
				})
				incTotal(string(event), "sent")
				obsDuration(string(event), "sent", dur)
				return
			}
			lastErr = sendErr

		case <-time.After(sendTimeout):
			// Abandon the send goroutine; it may continue running until TCP
			// teardown — bounded at ≤48 leaked goroutines total (see spec).
			lastErr = errDispatchTimeout
		}
	}

	// All attempts exhausted.
	dur := time.Since(start).Seconds()
	ilog.Warn("slack_notify_failed", map[string]any{
		"kind": data.Kind, "namespace": data.Namespace, "name": data.Name,
		"event": string(event), "channel": cfg.Channel,
		"attempts": maxAttempts, "error": lastErr.Error(),
	})
	incTotal(string(event), "failed")
	obsDuration(string(event), "failed", dur)
}

// incTotal increments the slack_notifications_total counter.
func incTotal(event, result string) {
	slackNotificationsTotal.WithLabelValues(event, result).Inc()
}

// obsDuration observes the slack_send_duration_seconds histogram.
func obsDuration(event, result string, seconds float64) {
	slackSendDuration.WithLabelValues(event, result).Observe(seconds)
}
