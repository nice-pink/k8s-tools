# Slack Notifications (deploy-observer)

> **Assumptions:**
> 1. The `github.com/nice-pink/slack-app/pkg/send` API is exactly as verified from the local clone: `NewClient(token string) *Client`, `(*Client).Send(header, text, color, channelId string) error`, `(*Client).SendMsg(Msg) error`, `(*Client).SendText(text, channelId string) error`, `(*Client).IsReady() error`. None accept `context.Context`.
> 2. `send.NewClient("")` performs the `SLACK_TOKEN` env fallback internally. Verified — `send.go`:
>    ```go
>    func NewClient(token string) *Client {
>        if token == "" { token = os.Getenv("SLACK_TOKEN") }
>        return &Client{slackClient: slack.New(token)}
>    }
>    ```
>    deploy-observer therefore passes `""` and lets the library read the env.
> 3. The Slack bot token is a secret supplied only via env `SLACK_TOKEN` (typically a Kubernetes Secret projected as an env var). It is never present in `config.yaml` and never stored in a Go variable that could be logged.
> 4. Notifications are best-effort: a Slack failure must never fail a rollout, block the per-key worker pipeline, or prevent graceful shutdown from completing within `--shutdown-grace`.
> 5. This feature is **additive and opt-in**. With no Slack config present it is a complete no-op. No existing behavior in `internal/worker`, `internal/config`, `internal/events`, or `internal/metrics` changes — only new call sites + the new `internal/notify` package.
> 6. Templates are Go `text/template` (not `html/template` — Slack consumes mrkdwn, not HTML). The template author cannot execute arbitrary Go beyond an allow-listed FuncMap.
> 7. "Enabled for an event" means both a `channel` and a non-empty template for that event exist after config merge. Either missing → that event is a silent no-op.
> 8. Adding `slack-app` pulls `github.com/nice-pink/goutil` (declares `go 1.24`) into the build graph; the module's `go` directive is bumped to **1.24.0** as a required consequence (see Dependencies). NiceLog does **not** depend on goutil — goutil is a brand-new transitive dependency.

---

## Overview

This adds Slack notifications as a third outcome sink for `deploy-observer`, beside the existing Kubernetes `EventEmitter` and Prometheus metrics. After a playbook outcome, the worker optionally sends a structured Slack message to a configured channel via `github.com/nice-pink/slack-app/pkg/send`. Sends are fire-and-forget and run asynchronously so they never block the serialized per-key worker pipeline or the shutdown drain.

The feature is opt-in: with no channel/template configured it is a no-op. Config lives in a `notifications.slack` block in `config.yaml`, with optional per-resource overrides in `playbook.yaml`.

### Why in the observer vs Alertmanager?

Alertmanager remains the **recommended path for infra-level alerting** on the existing metrics (`deploy_observer_script_failure_total`, `..._informer_synced == 0`, etc.). This feature is **complementary, not a replacement**, and is justified only by what Alertmanager cannot easily do:

| Capability | In-observer Slack notifier | Alertmanager on metrics |
|---|---|---|
| Rich playbook context in the message (exit code, **stderr tail**, revision ID, script duration) | Yes — captured at the outcome point | No — metrics carry only labels, not stderr/revision payloads |
| Per-resource channel routing driven by `playbook.yaml` | Yes (per-resource override) | Possible but duplicates routing config outside the observer |
| App-team "deployed successfully" messages (success event) | Yes | Awkward (success isn't an alert) |
| Pure infra alerting / on-call escalation / dedup / silences | Use Alertmanager | Yes — its core job |

**Failure is the primary, recommended use case.** `success` is opt-in and explicitly noise-prone (see Non-Goals / Known Limitations). Teams that only need "tell on-call when a deploy breaks" at infra granularity should prefer an Alertmanager rule and not enable this.

---

## Goals & Non-Goals

### Goals
- Send a Slack message on script **failure** (primary), and optionally on **success**, infra **error**, and health **timeout** — each independently configurable.
- Global default channel + templates in `config.yaml`; optional per-resource override in `playbook.yaml`.
- Render messages via Go `text/template` with a safe, well-defined data struct; parse/validate all templates at startup (fail-fast).
- Guarantee non-blocking dispatch: wrap every `send.Client` call with a 10s per-send timeout, bounded retry (≤2), a bounded non-blocking concurrency semaphore, and async execution.
- Drain in-flight sends within `--shutdown-grace` on SIGTERM (best-effort).
- Provide a `--slack-test` dry-run that validates config + sends a test message and exits.
- Emit Prometheus metrics + NiceLog events for every send attempt; never log the token.

### Non-Goals
- Slack block-kit/interactive messages or file uploads (plain text + one colored attachment via `Send`).
- A replacement for Alertmanager-based infra alerting (see rationale above).
- Per-revision dedup (already handled by `RevisionStore`).
- Slack rate-limit (`429`/`Retry-After`) parsing beyond fixed-backoff retry (v2).
- Routing one event to multiple channels.
- Guaranteed/at-least-once delivery — notifications are explicitly best-effort.
- `success` notifications as an operator alerting channel — they target app teams; operators should watch K8s Events/metrics.

---

## Terminology

| Term | Definition |
|------|------------|
| **Notifier** | `internal/notify.Notifier` — wraps `send.Client` with templating, timeout, retry, a concurrency semaphore, and a drainable dispatch set. |
| **Notification event** | One of `success`, `failure`, `error`, `timeout` — each maps to specific worker outcome points. |
| **Enabled event** | An event with both channel and template non-empty after merge. |
| **Dispatch goroutine** | The goroutine spawned per `Notify` call that renders + sends with retry. |
| **Send goroutine** | An inner goroutine inside dispatch that runs the blocking `send.Client.Send`, allowing the dispatch goroutine to time out via `select`. |
| **Dispatch semaphore** | A buffered channel (cap 16) acquired non-blockingly before spawning dispatch; full → notification dropped (`result=dropped`). Bounds concurrent **dispatch** goroutines to 16; since each dispatch may spawn one send goroutine per timed-out attempt (≤3), leaked **send** goroutines are bounded at ≤48 in the all-timeout case. |
| **Shutdown drain** | `Notifier.Shutdown(ctx)` waits for in-flight dispatch goroutines, bounded by the remaining `--shutdown-grace`. |

---

## System Architecture

### Component Diagram

```mermaid
graph TD
    subgraph Pod["deploy-observer Pod"]
        worker["Worker(key)\ninternal/worker"]
        events["EventEmitter\ninternal/events"]
        metrics["MetricsServer\ninternal/metrics"]
        notify["Notifier\ninternal/notify"]
        sem["Dispatch semaphore\n(cap 16)"]
        sendclient["send.Client\nslack-app/pkg/send"]

        worker -->|"outcome"| events
        worker -->|"counters/histograms"| metrics
        worker -->|"Notify(key,event,data) [non-blocking]"| notify
        notify --> sem
        sem -->|"dispatch goroutine"| sendclient
        notify -->|"slack metrics"| metrics
    end
    subgraph External
        slackAPI["Slack API (api.slack.com)"]
    end
    sendclient -->|"HTTPS POST chat.postMessage"| slackAPI
```

### Component Descriptions

| Component | Package | Responsibility |
|-----------|---------|----------------|
| `Notifier` | `internal/notify` (new) | Holds compiled per-(key,event) configs, the `send.Client`, the dispatch semaphore, and a `sync.WaitGroup` + `mu` + `shutdown` flag. `Notify` (non-blocking) and `Shutdown(ctx)`. |
| `send.Client` | `slack-app/pkg/send` | Library Slack client; blocking HTTPS calls, invoked only from send goroutines. |
| `internal/config` | existing, extended | New notification structs + validation. |
| `internal/worker` | existing, extended | Adds `notifier` field; `Notify` calls at the outcome points in the call-site table below. |
| `internal/metrics` | existing | Hosts `/metrics`; notify metrics registered via the shared registry pattern. |
| `cmd/deploy-observer` | existing, extended | Builds `Notifier` after config load (fail-fast on template/token errors); `--slack-test`; `Shutdown` in the signal handler. |

**New files:** `internal/notify/{notify.go, template.go, config.go, metrics.go}`.
**Existing files touched:** `internal/config/config.go` (structs + validation), `internal/worker/worker.go` (call sites + `notifier` field), `cmd/deploy-observer/main.go` (construct/shutdown/`--slack-test`), `internal/metrics/metrics.go` (or notify/metrics.go registering on the shared registry), `go.mod`/`go.sum`, deploy manifests + README.

---

## Data Model

### config.yaml additions

```yaml
notifications:
  slack:
    channel: "C01234ABCDE"          # default channel (ID preferred over #name)
    minInterval: 5m                  # per-(resource,event) throttle; 0 = off. RECOMMEND ≥5m for
                                     # failure/error/timeout to avoid Slack storms on flapping resources.
    events:
      failure:                       # PRIMARY use case
        template: |
          *{{ .Kind }}/{{ .Namespace }}/{{ .Name }}* script FAILED (exit {{ .ExitCode }}).
          Revision `{{ .RevisionID }}`
          ```{{ .StderrTail }}```
      success:                       # opt-in (noisy at deploy volume — see Known Limitations)
        template: |
          *{{ .Kind }}/{{ .Namespace }}/{{ .Name }}* deployed OK — rev `{{ .RevisionID }}` in {{ printf "%.1f" .DurationSeconds }}s
      error:                         # opt-in (infra errors; skipped on shutdown)
        template: "*{{ .Kind }}/{{ .Namespace }}/{{ .Name }}* observer error: {{ .ErrorMessage }}"
      timeout:                       # opt-in
        template: "*{{ .Kind }}/{{ .Namespace }}/{{ .Name }}* health timed out after {{ printf "%.0f" .DurationSeconds }}s"
```

### playbook.yaml additions (per-resource override)

```yaml
playbooks:
  - resource: { kind: Deployment, namespace: production, name: my-api }
    script: { inline: "...": }
    slack:                            # optional; any field overrides global
      channel: "C09876ZYXWV"
      events:
        success:
          template: ":white_check_mark: *my-api* live — rev `{{ .RevisionID }}`"
        failure:
          template: ""                # explicit "" disables failure for this resource
```

### Go structs (config additions)

```go
type NotificationsConfig struct { Slack SlackConfig `yaml:"slack"` }

type SlackConfig struct {
    Channel     string                      `yaml:"channel"`
    MinInterval Duration                    `yaml:"minInterval,omitempty"` // reuse existing Duration
    Events      map[string]SlackEventConfig `yaml:"events"`                // keys: success|failure|error|timeout
}
type SlackEventConfig struct { Template string `yaml:"template"` }

type PlaybookSlackOverride struct {
    Channel string                      `yaml:"channel,omitempty"`
    Events  map[string]SlackEventConfig `yaml:"events,omitempty"`
}

// Config gains:        Notifications NotificationsConfig `yaml:"notifications"`
// PlaybookEntry gains:  Slack *PlaybookSlackOverride     `yaml:"slack,omitempty"`
```

**Validation (startup, fail-fast):**
- Unknown event keys (not in success/failure/error/timeout) → fatal.
- Every non-empty template must `text/template.Parse` cleanly → else fatal (`slack_template_parse_error`).
- If any event is enabled (channel+template present after merge for ≥1 resource) and `os.Getenv("SLACK_TOKEN")==""` → fatal (`slack_token_missing`). The env value is checked then discarded, never stored.
- `minInterval >= 0`.
- `IsReady()` is **not** used for validation (it only checks the client is non-nil; it never validates the token).

### Template data struct

```go
type TemplateData struct {
    Kind, Namespace, Name string
    RevisionID            string
    Event                 string  // success|failure|error|timeout
    ExitCode              int     // failure only; 0 otherwise
    DurationSeconds       float64 // script wall-clock (success/failure); health-wait (timeout); 0 for error
    ErrorMessage          string  // error/timeout; else ""
    StderrTail            string  // failure: last 256 chars of stderr (reuses worker tail()); else ""
    Timestamp             string  // RFC3339 UTC at send time
    ClusterID, ObserverID string  // from env CLUSTER_ID / OBSERVER_ID at startup; else ""
}
```

FuncMap additions: `upper`, `lower`, `trimSpace` only. (`printf` is already a `text/template` builtin — not re-added.) No `env`/`exec`/file/network funcs.

### Resolved config + builder

```go
type ResolvedConfig struct {
    Channel     string
    Template    *template.Template // pre-compiled
    MinInterval time.Duration
}

// BuildConfigs iterates cfg.Resources (NOT pb.Playbooks) so resources without a
// playbook entry still inherit global Slack config. Key = "namespace/kind/name"
// (matches ResourceConfig.Key()). Returns an error if any template fails to parse.
func BuildConfigs(global SlackConfig, pbIndex map[string]PlaybookEntry,
    resources []ResourceConfig) (map[string]map[EventType]*ResolvedConfig, error)
```

Merge precedence: per-resource override field wins; unset fields inherit global. An event is present in the map (enabled) only if channel AND template are non-empty after merge; empty template explicitly disables.

---

## API / Interface Design

### Notifier

```go
type EventType string
const (
    EventSuccess EventType = "success"
    EventFailure EventType = "failure"
    EventError   EventType = "error"
    EventTimeout EventType = "timeout"
)

type Notifier struct {
    client   *send.Client                                  // nil => global no-op
    configs  map[string]map[EventType]*ResolvedConfig
    sem      chan struct{}                                 // cap 16
    wg       sync.WaitGroup
    mu       sync.Mutex
    shutdown bool
    lastSent map[string]time.Time                          // (key|event) -> last send, for minInterval; guarded by mu
}

// New returns a no-op Notifier if client==nil or configs is empty.
func New(client *send.Client, configs map[string]map[EventType]*ResolvedConfig) *Notifier

// Notify is non-blocking and best-effort. Concurrency-safe.
func (n *Notifier) Notify(key string, event EventType, data TemplateData)

// Shutdown waits for in-flight dispatch goroutines, bounded by ctx.
func (n *Notifier) Shutdown(ctx context.Context) error
```

**`Notify` algorithm (the concurrency-critical part):**
1. Look up `cfg := configs[key][event]`. If nil → increment `slack_notifications_total{event,result="skipped"}` synchronously and return.
2. If `cfg.MinInterval > 0`: under `mu`, if `now - lastSent[throttleKey] < MinInterval` → `result="throttled"`, return. The `lastSent` map key is the composite `throttleKey := key + "|" + string(event)` (pipe-separated; `|` cannot appear in a `namespace/kind/name` value, so it is collision-safe and distinct from the slash-separated `configs` key).
3. Non-blocking semaphore acquire: `select { case n.sem <- struct{}{}: default: result="dropped"; return }`. Keeps `Notify` non-blocking and bounds concurrent **dispatch** goroutines to 16.
4. **Under `mu`**: if `n.shutdown` → release the semaphore slot, `result="dropped"`, return; else `n.wg.Add(1)` (the `Add` happens under the same lock that `Shutdown` takes, eliminating the `Add`-after-`Wait` race), record `lastSent`. Release `mu`.
5. `go n.dispatch(cfg, event, data)` which `defer`s `wg.Done()` + releasing the semaphore slot.

**`dispatch` (timeout + retry):** render the template **once** before the loop. For up to 3 attempts:
```
resultCh := make(chan error, 1)
go func(){ resultCh <- n.client.Send(header, text, color, cfg.Channel) }()  // inner SEND goroutine
select {
case err := <-resultCh: // completed within 10s
case <-time.After(10*time.Second): err = errTimeout  // dispatch proceeds; the send goroutine is abandoned
}
```
On success → record + return. On transient error/timeout and attempts remain → sleep backoff (1s, 2s) and retry. After 3 failures → `result="failed"`.

> The inner send goroutine is what makes the 10s deadline real despite `Send` having no `context`. A timed-out send goroutine cannot be cancelled (see Scalability); the dispatch goroutine still exits promptly so `wg.Done` fires and shutdown is not blocked.

### Shutdown (cancellable drain idiom)

```go
func (n *Notifier) Shutdown(ctx context.Context) error {
    n.mu.Lock(); n.shutdown = true; n.mu.Unlock() // no new dispatch goroutines after this
    done := make(chan struct{})
    go func(){ n.wg.Wait(); close(done) }()
    select {
    case <-done:        return nil
    case <-ctx.Done():  return ctx.Err() // grace exceeded; remaining sends abandoned (best-effort)
    }
}
```
Idempotent: a second `Shutdown` is safe (flag already set; `wg` already at 0).

### Worker call-site mapping (authoritative)

The worker's `process()` has ten outcome paths (table below). **Seven fire `Notify`; three do not** — the two pre-revision error paths (`getObj`/`detect`, which have no revision context) and shutdown-cancelled scripts (intentionally silenced). `revisionID = result.CurrentID` from the `OutcomeNewRollout` case is in scope for every path that fires.

| Worker path | Notify? | Event | RevisionID | DurationSeconds | ExitCode | StderrTail | ErrorMessage |
|---|---|---|---|---|---|---|---|
| `getObj` error | **No** | — | (n/a) | — | — | — | — |
| `detect` error | **No** | — | (n/a) | — | — | — | — |
| health `ErrTimeout` | Yes | `timeout` | ✓ | health-wait secs | 0 | "" | `ErrTimeout.Error()` |
| health non-timeout err | Yes | `error` | ✓ | 0 | 0 | "" | `err.Error()` |
| env-resolve fail | Yes | `error` | ✓ | 0 | 0 | "" | `envErr.Error()` |
| `ScriptReadError` | Yes | `error` | ✓ | 0 | 0 | "" | `err.Error()` |
| script exec error/timeout | Yes | `error` | ✓ | `TimeoutError.Duration` if timeout else 0 | 0 | "" | `runErr.Error()` |
| script exec, **shutdown** reason | **No** (decided) | — | ✓ | — | — | — | — |
| script non-zero exit | Yes | `failure` | ✓ | script secs | exit code | tail(stderr,256) | "" |
| script exit 0 | Yes | `success` | ✓ | script secs | 0 | "" | "" |

`Notify` is called immediately after the existing K8s Event + metric emission at each point.

### CLI / env

| Flag/var | Purpose |
|---|---|
| `--slack-test` | Validate config + templates, send a synthetic test message to each enabled channel, log results, exit 0/non-zero. No informers started. |
| `SLACK_TOKEN` | Bot token (`xoxb-…`); required if any event enabled; read only inside `send.NewClient("")`. |
| `CLUSTER_ID`, `OBSERVER_ID` | Optional, surfaced in `TemplateData`. |

### Color mapping

| Event | color arg |
|---|---|
| success | `good` |
| failure / error | `danger` |
| timeout | `warning` |

`Send(header, text, color, channel)` puts `header` (`"Kind/Namespace/Name [event]"`, not templated) as the top-level message text and the rendered template as the colored attachment body — matching the library's actual behavior (`MsgOptionText(header)` + `MsgOptionAttachments{Text: text}`).

---

## Key Flows

### Flow 1 — outcome → notify (success)

```mermaid
sequenceDiagram
    participant W as Worker(key)
    participant N as Notifier
    participant Sem as Semaphore
    participant D as DispatchGoroutine
    participant S as SendGoroutine
    participant SC as send.Client
    W->>N: Notify(key, success, data)
    N->>N: cfg lookup; minInterval check (under mu)
    N->>Sem: non-blocking acquire
    alt full
        N->>N: result=dropped; return
    else acquired
        N->>N: under mu: if shutdown -> drop; else wg.Add(1)
        N-->>W: return (non-blocking)
        N->>D: go dispatch
        D->>D: render template once
        loop up to 3 attempts
            D->>S: go Send(header,text,"good",channel)
            S->>SC: blocking POST
            alt result within 10s
                SC-->>S: err/nil
                S-->>D: resultCh
            else 10s timeout
                D->>D: abandon send goroutine; treat as transient
            end
        end
        D->>D: metric+log; wg.Done; release sem slot
    end
```

### Flow 2 — disabled / throttled / dropped (no send)

```mermaid
sequenceDiagram
    participant W as Worker
    participant N as Notifier
    W->>N: Notify(key,event,data)
    alt event disabled
        N->>N: result=skipped (sync)
    else within minInterval
        N->>N: result=throttled (sync)
    else semaphore full
        N->>N: result=dropped (sync)
    end
    N-->>W: return
```

### Flow 3 — graceful shutdown drain

```mermaid
sequenceDiagram
    participant M as main
    participant N as Notifier
    M->>N: Shutdown(ctx=remaining grace)
    N->>N: under mu set shutdown=true
    N->>N: go wg.Wait()->done
    alt done before deadline
        N-->>M: nil
    else deadline
        N-->>M: ctx.Err() (abandon remaining; warn)
    end
```

---

## Security & Compliance

- **Token**: never read into a deploy-observer variable except the transient `os.Getenv("SLACK_TOKEN")==""` startup guard (compared, not stored). `send.NewClient("")` reads it internally. Recommended k8s wiring:
  ```yaml
  env:
    - name: SLACK_TOKEN
      valueFrom: { secretKeyRef: { name: deploy-observer-slack, key: token } }
  ```
  Token never appears in logs, K8s Events, metric labels, template data, or error messages.
- **Template injection**: templates compiled at startup with a restricted FuncMap (formatting only). Sources are operator-controlled config (same trust boundary as existing inline playbook scripts). All `TemplateData` is server-derived; `StderrTail` capped at 256 chars.
- **RBAC**: unchanged. Egress to `api.slack.com:443` required; if egress NetworkPolicy is enforced, allow it explicitly.
- **Logging discipline**: `slack_notify_*` fields exclude any credential. Slack API error strings (logged at WARN) do not contain tokens.

---

## Scalability & Performance

- **Non-blocking**: `Notify` does only a map lookup, a mutex-guarded check, and a non-blocking channel send before returning — no network I/O on the worker goroutine.
- **Bounded concurrency**: the cap-16 semaphore bounds concurrent **dispatch** goroutines. When full, notifications are dropped (`result=dropped`) rather than blocking or queueing unboundedly.
- **Timeout & the leak reality**: `slack-go` v0.16.0 constructs its `http.Client` **without a timeout**, and `http.DefaultTransport` sets no `ResponseHeaderTimeout`. So a send goroutine abandoned at the 10s dispatch deadline can run until the OS/TCP layer gives up — potentially much longer than 10s. The dispatch goroutine is not affected (it `select`ed away). Note the semaphore slot is held by the **dispatch** goroutine, not the send goroutine: a dispatch may spawn up to 3 send goroutines (one per timed-out attempt), and once dispatch exits it releases its slot while any leaked send goroutines keep running holding no slot. So leaked send goroutines are bounded at **≤ 3 × 16 = 48** in the pathological all-timeout case, not 16. Mitigations: (a) the semaphore caps this at 48; (b) **recommended upstream fix** — add a `send.NewClientWithHTTPClient(token string, hc *http.Client)` (or a functional option) to `slack-app` passing `slack.OptionHTTPClient(&http.Client{Timeout: 15s})`, which makes the leak impossible. Tracked as Open Question #1.
- **Retry budget**: attempts at 0s/+1s/+2s backoff, each ≤10s → max dispatch wall-clock ≈ 33s.
- **Shutdown budget**: dispatch goroutines run concurrently, so worst-case `wg.Wait()` ≈ a single resource's ~33–34s, **not** N×. With the default `--shutdown-grace` 30s, an in-flight retrying send may be abandoned — acceptable (best-effort). Operators wanting more headroom raise `--shutdown-grace`.
- **Steady-state concurrency**: per-key serialization yields ~1 outstanding send per resource normally. Edge case: a new rollout for the same key can begin while the prior dispatch is still retrying, briefly producing >1 dispatch for that key; the global semaphore still bounds the total.
- **Flapping guidance**: `minInterval` defaults are the operator's only guard against notification storms. A resource whose script fails every reconcile (e.g. CrashLoopBackOff-driven re-rollouts) will post on every cycle if `minInterval: 0`. **Recommend ≥5m** on `failure`/`error`/`timeout` in all operator-facing config and the example. For sustained on-call alerting prefer an Alertmanager rule with proper grouping/silencing over per-message throttling here.
- **Feature SLOs (targets)**: end-to-end (script outcome → message posted) p95 < 5s under nominal Slack latency; `result=sent / (sent+failed)` ≥ 99% over 24h when token/channel are valid; `dropped+throttled` ≈ 0 outside flapping incidents.

---

## Observability

### Prometheus metrics (registered once via the shared registry; tests use `Register(reg)` to avoid double-registration panics)

| Metric | Type | Labels | Notes |
|--------|------|--------|-------|
| `deploy_observer_slack_notifications_total` | Counter | `event` (success\|failure\|error\|timeout), `result` (sent\|failed\|skipped\|throttled\|dropped) | `skipped/throttled/dropped` incremented synchronously in `Notify`; `sent/failed` in dispatch. |
| `deploy_observer_slack_send_duration_seconds` | Histogram | `event`, `result` (sent\|failed) | Full dispatch incl. retries. Buckets: 0.1, 0.5, 1, 5, 10, 15, 30, 35 (35 just above ~33s worst case). Not observed for skipped/throttled/dropped. |

Recommended alert: `increase(deploy_observer_slack_notifications_total{result="failed"}[1h]) > 0`. Watch `result="dropped"` for semaphore saturation.

### NiceLog events

| Event | Level | Fields |
|-------|-------|--------|
| `slack_notify_sent` | INFO | kind,namespace,name,event,channel,attempt,duration_seconds |
| `slack_notify_failed` | WARN | kind,namespace,name,event,channel,attempts,error (no token) |
| `slack_notify_skipped` | DEBUG | kind,namespace,name,event,reason (disabled\|throttled\|dropped) |
| `slack_token_missing` | FATAL | — (call `ilog.Fatal("slack_token_missing")`, no data map) |
| `slack_template_parse_error` | FATAL | event,error |

> **Known double-logging:** `slack-app`/`goutil` emit their own stdout/stderr log lines from inside `send.Client` (e.g. `log.Err(err, "post message")`), in goutil's format, in addition to deploy-observer's NiceLog lines. This is unavoidable without upstream changes. Documented in Known Limitations.

---

## Dependencies

| Dependency | Version | Type | Purpose |
|------------|---------|------|---------|
| `github.com/nice-pink/slack-app` | **tagged `v0.0.3`+** (see OQ#2) | Direct (new) | `send.NewClient`, `(*Client).Send` |
| `github.com/slack-go/slack` | v0.16.0 | Transitive (new) | Underlying Slack HTTP client |
| `github.com/nice-pink/goutil` | v0.3.7 | Transitive (new) | Logging used inside slack-app; **declares `go 1.24`** |
| `github.com/gorilla/websocket` | v1.5.0 (already present via client-go) | Transitive | slack-go needs ≥v1.4.2; MVS selects the max of required minimums = **v1.5.0**, already in `go.sum` → **no `replace` needed** |

> **Toolchain:** goutil declares `go 1.24`. A consuming module must build with Go ≥1.24, so the module `go` directive is bumped from `1.22.0` to **`1.24.0`**. This is a required, intentional consequence of adding slack-app — call it out in the PR. Run `go mod tidy` and verify the build under the CI toolchain.

---

## Open Questions

> **Delivery gate (must clear before implementation can complete):** OQ#2 below. `slack-app` has no tag exposing the `NewClient(token)` API this spec depends on. Implementation cannot wire `go.mod` for production without it (a `main` pseudo-version is explicitly disallowed). Sequencing: land the slack-app changes (ideally incl. OQ#1's `http.Client` option) → tag `v0.0.3` → then this feature's `go.mod` work. Owner: slack-app maintainer.

1. **Upstream `http.Client` timeout for slack-app (recommended):** Add `NewClientWithHTTPClient`/option to `slack-app` so deploy-observer can inject `&http.Client{Timeout: 15s}`, eliminating the leaked-send-goroutine class entirely. Interim mitigation (cap-16 semaphore) is in this spec. Owner: platform team / slack-app maintainer.
2. **slack-app release tag (DELIVERY GATE — see callout above):** Existing tags (`v0.0.1/2`) predate the `NewClient(token)` API. Tag a `v0.0.3` (including the token API and ideally OQ#1's option) before this feature merges; do not depend on `main`/pseudo-version in production. This is a hard prerequisite, not an optional follow-up. Owner: slack-app maintainer.
3. **minInterval scope:** Throttle is per-(resource,event). Should a global rate cap also exist for very large fleets? Deferred unless N×event-rate proves problematic.
4. **`success` default-off guidance:** Confirm docs steer teams to enable `success` only for app-team channels, not operator on-call channels (alert fatigue).
5. **`--slack-test` reach:** Test send hits the real Slack API (validates token+channel). Acceptable for an operator-run command; ensure it is never invoked automatically in probes/CI without a token.

---

## Revision History

| Version | Date | Author | Summary |
|---------|------|--------|---------|
| v0 | 2026-06-22 | backend-engineer agent | Initial draft. |
| v1 | 2026-06-22 | arch-spec orchestrator | R1 synthesis: Alertmanager rationale + failure-first scoping; `wg.Add`-under-`mu` race fix + cancellable `Shutdown` idiom; corrected net/http leak facts + cap-16 non-blocking semaphore + upstream-option recommendation; nested send-goroutine timeout model; fixed shutdown math; goutil as new dep → `go 1.24` bump; authoritative 10-path worker call-site table; `BuildConfigs`/`Resolve` error returns + iteration domain; shared metric registry; `printf` builtin; drop `IsReady` validation; minInterval throttle; `--slack-test`; SLOs; double-logging + slack-app tagging limitations. |
| v2 | 2026-06-22 | arch-spec orchestrator | R2 synthesis: corrected semaphore claim (bounds dispatch goroutines to 16; leaked send goroutines ≤48); fixed call-site table intro (ten paths, seven fire); elevated slack-app `v0.0.3` tag to a hard delivery gate with sequencing; recommended `minInterval ≥5m` default + flapping guidance; defined `lastSent` composite key (`key\|event`). Backend-engineer SATISFIED in r2. |

## Review Log

Implemented by a backend-engineer agent; reviewed by code-reviewer agents over 2 rounds (exited clean). Build verified green (`go build`, `go vet`, `gofmt -l`) after each round; existing envtest tests (detector/health) still pass.

> **Delivery gate active:** `go.mod` carries `replace github.com/nice-pink/slack-app => /Users/raf/dev/go/nice-pink/slack-app` (local clone) and `require ... v0.0.1` as a placeholder, because no published tag exposes the `NewClient(token)` API yet. The module `go` directive was bumped `1.22.0 → 1.24.0` (required by the transitive `goutil`, which declares `go 1.24`). **Before merge:** publish `slack-app v0.0.3+`, remove the `replace`, and pin the `require` to the tag (per OQ#2).

### Round 1
- **[Major]** Config template validation used a bare `template.New` without the `upper/lower/trimSpace` FuncMap, so any operator template using those funcs would fail startup validation as a false-positive fatal — even though `notify.BuildConfigs` accepted it (config/config.go). — **Fixed:** added a `slackTemplateFuncMap` mirroring `notify`'s FuncMap at both validation sites (duplicated to avoid an import cycle).
- **[Major]** `TemplateData.ClusterID`/`ObserverID` were read from env in main.go but only threaded into `--slack-test`; all 7 production Notify call sites left them empty, silently breaking templates using `{{ .ClusterID }}`/`{{ .ObserverID }}` (worker.go, main.go). — **Fixed:** added `clusterID`/`observerID` to the `Worker` struct + `worker.New` signature; populated at all 7 call sites.
- **[Major]** `TemplateData.Timestamp` was never assigned anywhere → always empty in messages (notify.go, worker.go). — **Fixed:** set `data.Timestamp = time.Now().UTC().Format(time.RFC3339)` at the top of `dispatch` ("at send time"; pass-by-value keeps callers unaffected).
- **[Minor]** Template-render failure logged at `ilog.Error` instead of the spec-mandated WARN for `slack_notify_failed` (notify.go). — **Fixed:** downgraded to `ilog.Warn`.

### Round 2
- No issues found ✓. All 4 round-1 fixes verified correct with no regressions; concurrency invariants (wg.Add under mu, single semaphore release per path, buffered resultCh, cancellable idempotent Shutdown, no-op nil-client safety), the 10-path worker call-site table, metric names/labels/buckets, and config/notify FuncMap parity all confirmed.
- Noted (not a defect): `--slack-test` sends one message per distinct channel, so two events sharing a channel only exercise one template. Matches spec intent ("per enabled channel").

**Review status:** All clean after 2 round(s). 4 substantive issues found and fixed (3 Major, 1 Minor); 0 remaining. Build green. Delivery gate (slack-app tag) outstanding before merge.

### Update (2026-06-23) — delivery gate resolved
- `slack-app` pinned to **`v0.0.2`** (confirmed to expose `send.NewClient(token)` + full `Send`/`SendMsg` API — the earlier "tags predate the API" assumption was incorrect). The local-clone `replace` directive and the `v0.0.1` placeholder are removed.
- Module `go` directive set to **`1.26.0`** (satisfies the transitive `goutil` go-1.24 requirement and the project's Go 1.26 target).
- `go mod tidy` resolves `slack-app v0.0.2` from the proxy; `go build`/`vet`/`gofmt` green; detector + health envtest suites still pass. No `replace` directives remain.
- Per direction: no unit tests added for `internal/notify`.
