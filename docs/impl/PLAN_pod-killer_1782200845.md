# pod-killer

> **Assumptions:**
> 1. Runs in-cluster under a dedicated ServiceAccount with least-privilege RBAC. `--kubeconfig` is for local/dry-run use only.
> 2. Argo Rollouts CRD (`argoproj.io/v1alpha1`) is present when any `kind: Rollout` target exists; absence is tolerated only if no Rollout targets are configured.
> 3. ISO 8601 durations are limited to the `PnDTnHnMnS` subset (integer days/hours/minutes/seconds). Years and months are **rejected** (calendar-ambiguous) — not approximated.
> 4. Pod selection uses the workload's full `spec.selector` (matchLabels **and** matchExpressions) via `metav1.LabelSelectorAsSelector` — i.e. exactly the selector the workload's own controller uses.
> 5. "Eligible" pod = `status.phase == Running` AND `deletionTimestamp == nil` (not already terminating).
> 6. Kill = graceful delete (default grace period). Force-delete (grace 0) is out of scope.
> 7. `killPods: 0` is rejected (use `probability: 0` to disable a target without removing it).
> 8. Single replica (`replicas: 1`); no leader election in v0. Two replicas would double-kill.
> 9. Go 1.26 module; uses `math/rand/v2` (auto-seeded, goroutine-safe top-level functions).

---

## Overview

`pod-killer` is a lightweight in-cluster chaos tool that periodically deletes pods of configured workloads (Deployments, StatefulSets, Argo Rollouts) to exercise resilience (restart behavior, PDBs, failover, alerting). Each runbook target gets an independent scheduler goroutine that, on each `interval ± jitter` tick, rolls a probability and — if it fires — deletes a bounded random subset of the workload's eligible pods, never reducing the workload below `minHealthy` running pods. Every kill is logged with a timestamp via the existing `internal/log` NiceLog wrapper.

**Target users:** platform engineers / SREs running scheduled resilience tests in staging or (carefully) production.

**Why build it (vs chaos-mesh / litmus / kube-monkey):** this is a ~few-hundred-line scheduler that lives in the same module, reuses the existing k8s clients, NiceLog, RBAC and deploy patterns, and needs no CRDs, controllers, or a chaos platform to operate. It is intentionally NOT a replacement for chaos-mesh/litmus for rich fault injection (network, IO, time, CPU). If you need anything beyond "delete N pods of a workload on a jittered schedule," use a dedicated platform. This tool's value is minimal footprint and operational simplicity.

---

## Goals & Non-Goals

### Goals
- Kill `N` (or all-but-`minHealthy`) eligible pods of a Deployment/StatefulSet/Argo Rollout on a periodic jittered, probabilistic schedule.
- Parse ISO 8601 durations (`PT30S`, `PT5M`, `P1DT2H`) for `interval`/`jitter` via an in-repo parser.
- Enforce a `minHealthy` floor so a target is never taken below it (default 1).
- Log every kill with a timestamp + per-tick execution summary via NiceLog.
- `--dry-run`: log intended kills, delete nothing.
- Fail-fast runbook validation at startup.
- Namespace-scoped RBAC by default; built-in deny-list + own-namespace guard as defense-in-depth.
- `/healthz` liveness endpoint.

### Non-Goals (v0)
- Leader election / HA.
- Force-delete (grace 0).
- Years/months in ISO 8601 durations.
- Dynamic runbook reload (SIGHUP/file-watch).
- `maxUnavailable`-style rate limiting beyond `minHealthy` + `killPods`.
- Network/IO/CPU/time fault injection (use chaos-mesh).
- Webhook / external trigger API.

---

## Terminology

| Term | Definition |
|------|-----------|
| **Runbook** | YAML config listing chaos targets. |
| **Target** | One runbook entry: a workload + scheduling/kill parameters. |
| **Tick** | One scheduled firing of a target's goroutine; a potential kill execution. |
| **Kill execution** | On a fired tick: list eligible pods, delete the bounded random subset. |
| **Eligible pod** | `phase==Running` and not terminating (`deletionTimestamp==nil`). |
| **minHealthy** | Floor on running pods; the killer never deletes below it. |
| **ISO 8601 duration** | `PnDTnHnMnS` subset, e.g. `PT30S`, `P1DT2H30M`. |
| **Dry-run** | Decisions logged; no Delete calls. |

---

## System Architecture

### Component Diagram

```mermaid
graph TD
    CLI["cmd/pod-killer/main.go\n--runbook --dry-run --kubeconfig\n--log-level --metrics-addr"]
    Kube["internal/kube\nNewClients(): typed + dynamic\n(shared with deploy-observer)"]
    Loader["RunbookLoader\ninternal/killer/config.go\nparse + validate"]
    ISO["internal/iso8601\nPnDTnHnMnS parser\n(scalar Duration)"]
    Sched["Scheduler\ninternal/killer/scheduler.go\none ctx-aware goroutine per target"]
    Sel["PodSelector\ninternal/killer/selector.go\nworkload selector -> eligible pods"]
    Killer["Killer\ninternal/killer/killer.go\nminHealthy-bounded random subset delete"]
    API["Kubernetes API\nWorkloads (get) + Pods (list/delete)"]
    Log["internal/log (NiceLog)\nkill_event + kill_execution"]
    Health["Health server\nnet/http :9090 /healthz (+ /metrics opt)"]

    CLI --> Loader --> ISO
    CLI --> Kube
    CLI --> Sched
    CLI --> Health
    Sched -->|"interval ± jitter, probability"| Sel
    Sel -->|"GET workload selector; LIST pods"| API
    Sel --> Killer
    Killer -->|"DELETE pod (graceful)"| API
    Killer --> Log
```

### Component Descriptions

| Component | Package / File | New/Reused | Responsibility |
|-----------|----------------|------------|----------------|
| `main` | `cmd/pod-killer/main.go` | NEW | Flags, build clients (via `internal/kube`), load+validate runbook, resolve own namespace, launch schedulers, healthz, signal handling + graceful shutdown. |
| `internal/kube` | `internal/kube/kube.go` | NEW (shared) | `NewClients(kubeconfig string) (kubernetes.Interface, dynamic.Interface, error)` — `rest.InClusterConfig` or `clientcmd`; reused by both `cmd/`. (Refactor `cmd/deploy-observer/main.go` to use it.) |
| `RunbookLoader` | `internal/killer/config.go` | NEW | Unmarshal + `Validate()` runbook into `Runbook`/`Target`. |
| `internal/iso8601` | `internal/iso8601/iso8601.go` | NEW | `Parse(string)`, scalar `Duration` with `UnmarshalYAML`. |
| `Scheduler` | `internal/killer/scheduler.go` | NEW | One ctx-aware goroutine per target; sleep-first loop; probability roll. |
| `PodSelector` | `internal/killer/selector.go` | NEW | Resolve workload selector (typed for Deployment/StatefulSet; dynamic for Rollout); LIST eligible pods. |
| `Killer` | `internal/killer/killer.go` | NEW | Compute kill count under `minHealthy`; random subset; delete; log each + summary. |
| `internal/log` | `internal/log/log.go` | REUSED | NiceLog wrapper. |
| `internal/metrics` | `internal/metrics` | REUSED (optional) | Optional `pod_killer_*` counters on `/metrics`. |

---

## Data Model

### Runbook YAML

```yaml
# runbook.yaml
targets:
  - kind: Deployment        # Deployment | StatefulSet | Rollout
    name: frontend
    namespace: staging
    killPods: 1             # >=1, or -1 = all eligible (bounded by minHealthy)
    minHealthy: 2           # floor of running pods; default 1; 0 = allow zeroing (explicit)
    interval: PT10M         # ISO 8601; base period; must be > 0
    jitter: PT2M            # ISO 8601; >= 0 and < interval
    probability: 100        # 0..100 %
  - kind: StatefulSet
    name: redis
    namespace: staging
    killPods: -1
    minHealthy: 1           # -1 kills all but 1
    interval: P1D
    jitter: PT15M
    probability: 50
  - kind: Rollout
    name: canary-worker
    namespace: production
    killPods: 1
    interval: PT30M
    jitter: PT5M
    probability: 75
```

### Go structs

```go
// internal/killer/config.go
package killer

import "github.com/nice-pink/deploy-observer/internal/iso8601"

type Runbook struct {
    Targets []Target `yaml:"targets"`
}

type Target struct {
    Kind        string           `yaml:"kind"`
    Name        string           `yaml:"name"`
    Namespace   string           `yaml:"namespace"`
    KillPods    int              `yaml:"killPods"`
    MinHealthy  *int             `yaml:"minHealthy"`   // pointer: distinguish unset (→default 1) from explicit 0
    Interval    iso8601.Duration `yaml:"interval"`
    Jitter      iso8601.Duration `yaml:"jitter"`
    Probability int              `yaml:"probability"`
}

func (t Target) Key() string { return t.Namespace + "/" + t.Kind + "/" + t.Name }

const defaultMinHealthy = 1
func (t Target) MinHealthyOrDefault() int {
    if t.MinHealthy == nil { return defaultMinHealthy }
    return *t.MinHealthy
}
```

### ISO 8601 Duration type + grammar

```go
// internal/iso8601/iso8601.go
package iso8601

// Duration is a scalar wrapper matching the shape of config.Duration
// (type Duration time.Duration) for codebase consistency.
type Duration time.Duration
func (d Duration) D() time.Duration { return time.Duration(d) }

// Grammar (accepted): P[nD][T[nH][nM][nS]] with integer fields.
//   - At least one numeric field MUST be present (reject "P" and "PT").
//   - If "T" is present, at least one of H/M/S MUST be present (reject "PT", "P1DT").
//   - Years ("Y") and months are NOT in the grammar → rejected (no approximation).
//   - Fractional fields (PT1.5S) rejected.
// Examples: PT30S=30s, PT5M=5m, PT1H30M=1h30m, P1D=24h, P1DT2H30M=26h30m.
// Rejected: "P", "PT", "P1DT", "P1Y", "P2M", "PT1.5M".

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
    parsed, err := Parse(value.Value)
    if err != nil { return err }
    *d = Duration(parsed)
    return nil
}
```

`Parse` uses the regex `^P(?:(\d+)D)?(T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$` **and then validates**:
1. regex must match;
2. at least one of D/H/M/S capture groups non-empty (else error — rejects `"P"`);
3. if the `T` group matched, at least one of H/M/S non-empty (else error — rejects `"PT"`, `"P1DT"`).

The dead `banned` loop from v0 is removed. `M` is only valid inside the `T` segment, so bare months (`P2M`) never match.

### Pod selection model

```
workload (Deployment | StatefulSet | Rollout)
  └── spec.selector (*metav1.LabelSelector — matchLabels AND matchExpressions)
        │ metav1.LabelSelectorAsSelector(&sel).String()
        ▼
  Pods LIST: namespace = target.Namespace
             LabelSelector = <full selector string>
             FieldSelector = "status.phase=Running"   (server-side)
        │ client-side filter:
        ▼  deletionTimestamp == nil  (drop terminating)
  eligible []corev1.Pod
```

- The full selector (incl. matchExpressions) is used via `LabelSelectorAsSelector` — this is exactly what the workload's controller uses, so it neither widens nor narrows the set. (v0's "fall back to matchLabels only" silently widened the kill set and is removed.)
- **Deployment note:** the selector spans all of the Deployment's ReplicaSets, so during a rolling update both old and new pods are eligible — intended (kill any pod of the workload).
- **Edge:** if a sibling workload shares identical selector labels, its pods could match. The workload's own selector is treated as authoritative; this rare overlap is documented in the README, not guarded in v0.

---

## API / Interface Design

### CLI flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--runbook` | string | "" (required) | Path to runbook YAML. |
| `--dry-run` | bool | false | Log intended kills; delete nothing. |
| `--kubeconfig` | string | "" | Kubeconfig path; empty = in-cluster. |
| `--log-level` | string | "info" | debug\|info\|warn\|error. |
| `--metrics-addr` | string | ":9090" | Listen addr for `/healthz` (+ `/metrics` if enabled). |

### Runbook contract

- `targets`: non-empty list.
- `kind`: exactly `Deployment` | `StatefulSet` | `Rollout` (case-sensitive).
- `name`, `namespace`: non-empty; namespace not in deny-list, not the observer's own namespace.
- `killPods`: `-1` or `>= 1` (0 rejected). `-1` = all eligible (still bounded by `minHealthy`).
- `minHealthy`: `>= 0`; default 1. `0` explicitly permits zeroing the workload (the conscious acknowledgement required to ever take a service to zero).
- `interval`: ISO 8601, `> 0`.
- `jitter`: ISO 8601, `>= 0` and `< interval` (else **validation error** — no silent clamp). Optional; if omitted it defaults to `0` (no jitter — fixed interval).
- `probability`: integer `0..100`.

> **Durations are ISO 8601, NOT Go style.** `PT5M` is valid; `5m` is rejected. The parser emits a clear error naming the accepted form.

### Validation (fail-fast, ordered)
1. file readable → 2. YAML parses → 3. targets non-empty → 4. per-target: kind∈set; name/namespace non-empty; namespace ∉ deny-list ∪ {own}; killPods∈{-1}∪[1,∞); minHealthy≥0; interval>0; 0≤jitter<interval; probability∈[0,100] → 5. duplicate `Key()` check. Any failure → structured FATAL log + non-zero exit.

### RBAC (recommended: namespace-scoped)

Recommended primary fence — a `Role`+`RoleBinding` in **each target namespace** (API-layer boundary, smallest blast radius):

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: { name: pod-killer, namespace: staging }   # one per target namespace
rules:
  - apiGroups: ["apps"]
    resources: ["deployments","statefulsets"]
    verbs: ["get"]
  - apiGroups: ["argoproj.io"]
    resources: ["rollouts"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["list","delete"]
```

> Optional ClusterRole+ClusterRoleBinding (same rules) is provided for convenience when targeting many namespaces, **but** it grants cluster-wide pod-delete; prefer per-namespace RoleBindings so the API server — not just the app — fences the blast radius. The app-level namespace deny-list + own-namespace guard are defense-in-depth, not the only boundary. No `watch`/`create`; no Secrets/ConfigMaps/Events access; no `delete` on workloads.

---

## Key Flows

### Startup
```
main(): parse flags → ilog.SetLevel → LoadRunbook+Validate
      → resolve own namespace (SA file, else kubeconfig ns); UNRESOLVABLE → FATAL
      → internal/kube.NewClients → wg.Add(1) + go runScheduler(ctx,...) per target
      → serveHealth → wait SIGTERM/SIGINT → cancel ctx → wg.Wait() (drain in-flight) → exit 0

Drain mechanism: a `sync.WaitGroup` tracks the per-target goroutines (`wg.Add(1)` before
each `go`, `defer wg.Done()` inside). On signal, `cancel()` then `wg.Wait()` — goroutines
sleeping in the `select` return immediately on `ctx.Done()`; an in-flight Delete is bounded
by client-go's ctx-cancelled request. A bounded `--shutdown-grace`-style timeout MAY wrap
`wg.Wait()`; for this tool the drain is fast (no long-running work between ticks).
```

### Per-target scheduler
```mermaid
sequenceDiagram
    participant S as Scheduler goroutine
    participant Sel as PodSelector
    participant K as Killer
    participant API as Kube API
    participant L as NiceLog

    loop until ctx cancelled
        S->>S: delay = interval + jitterOffset (see code below)
        S->>S: timer = NewTimer(delay); select { <-timer.C ; <-ctx.Done() -> timer.Stop(); return }
        S->>S: rand.IntN(100) < probability ?
        alt miss
            S->>L: Debug kill_skipped_probability
        else hit
            Sel->>API: GET workload -> selector
            Sel->>API: LIST pods (labelSelector, fieldSelector phase=Running)
            Sel-->>K: eligible pods (deletionTimestamp==nil)
            K->>K: killN = bound(killPods, len, minHealthy)
            K->>K: clone+shuffle, take killN
            loop each chosen pod
                K->>API: DELETE pod (graceful) [skip if dry-run]
                K->>L: Info kill_event {pod,ns,kind,target,timestamp,dry_run}
            end
            K->>L: Info kill_execution {target,available,killed,minHealthy,dry_run}
        end
    end
```

### Kill-count bounding (the safety core)
```
available = len(eligible)
want      = killPods; if want == -1 { want = available }
maxKill   = max(0, available - minHealthy)   // never go below the floor
killN     = min(want, maxKill)
// killN == 0 → log kill_execution killed=0 (floor protected or no pods), no deletes
```

### Jitter & context-aware sleep (math/rand/v2)
```go
import ( "math/rand/v2"; "time" )
// jitter offset uniform in [-jitter, +jitter], computed on int64 nanoseconds.
j := int64(t.Jitter.D())                       // 0 if jitter omitted
off := rand.Int64N(2*j+1) - j                  // v2: Int64N (NOT v1 Int63n); auto-seeded, goroutine-safe
delay := t.Interval.D() + time.Duration(off)
timer := time.NewTimer(delay)                  // NewTimer + Stop, NOT time.After (which leaks on ctx cancel)
select {
case <-timer.C:                                // proceed to probability roll
case <-ctx.Done():
    timer.Stop()
    return                                      // prompt graceful shutdown
}
```

### Random subset
```go
import ( "math/rand/v2"; "slices" )
chosen := slices.Clone(eligible)              // never mutate caller slice
rand.Shuffle(len(chosen), func(i, j int) { chosen[i], chosen[j] = chosen[j], chosen[i] })
chosen = chosen[:killN]
```

### Delete error handling
Per pod: `Delete(...)`; on error — `apierrors.IsNotFound` (404, already gone) and `apierrors.IsConflict` (409, already terminating) are swallowed at DEBUG; any other error logged at WARN + `pod_killer_kill_errors_total` and the loop **continues** to the next pod.

---

## Security & Compliance

- **Namespace deny-list** (startup): `kube-system`, `kube-public`, `kube-node-lease`, plus the observer's **own namespace** (read from `/var/run/secrets/.../namespace` in-cluster; from kubeconfig context otherwise; **unresolvable → FATAL**, never silently empty).
- **minHealthy floor** prevents zeroing a workload unless `minHealthy: 0` is explicitly set — the only path to a full kill.
- **RBAC**: namespace-scoped Roles recommended (API-layer fence); ClusterRole optional with documented risk.
- **Dry-run**: `--dry-run` suppresses all Delete calls; decisions still logged with `"dry_run": true`.
- **Least privilege**: `get` workloads, `list`+`delete` pods only. No Secrets/ConfigMaps/Events; no workload mutation.
- **Overlapping targets**: two targets with distinct `Key()`s but overlapping namespace+selector each apply their **own** independent `minHealthy` bounding, so together they can drive a workload below its intended floor (e.g. a `Deployment` target and a second target sharing its labels). v0 does not guard this — the runbook author is responsible for non-overlapping selectors. Surfaced here (not only in Open Questions) so authors check; a startup overlap warning is proposed for v1.
- **Runbook access control**: the runbook is delivered as a ConfigMap; anyone with write access to it can set `minHealthy: 0` / `killPods: -1` on any allowed namespace and bypass every in-spec safety property. Restrict write access to that ConfigMap to the same population authorized to approve a chaos experiment (RBAC on the ConfigMap + change review). This matters especially for the "carefully in production" use case.

---

## Scalability & Performance

- One goroutine per target (~KBs of stack); hundreds of targets are fine.
- Per fired tick: 1 GET workload + 1 LIST pods (namespace+label+field scoped) + up to killN DELETEs. Even 20 targets firing per minute ≈ tens of API calls/min — negligible.
- No informer cache (fresh LIST each tick → no stale-kill decisions); acceptable at minute-scale intervals. `FieldSelector status.phase=Running` keeps the LIST bounded to running pods.
- `killPods:-1` on a large workload deletes serially; bounded by `available-minHealthy`. Documented behavior.

---

## Observability

### Required NiceLog lines (timestamps included)
```go
// one per pod deleted (or per intended kill in dry-run)
ilog.Info("kill_event", map[string]any{
  "pod": p.Name, "namespace": p.Namespace, "kind": t.Kind, "target": t.Name,
  "timestamp": time.Now().UTC().Format(time.RFC3339), "dry_run": dryRun })

// one per fired tick — makes over-kill visible from logs alone
ilog.Info("kill_execution", map[string]any{
  "kind": t.Kind, "target": t.Name, "namespace": t.Namespace,
  "available": available, "killed": killN, "min_healthy": minHealthy, "dry_run": dryRun })

// startup
ilog.Info("pod_killer_start", map[string]any{"targets": n, "dry_run": dryRun, "version": version })
// probability miss (DEBUG), no eligible pods (WARN: kill_no_pods)
```

Example `kill_event` (NiceLog JSON): `{"level":"INFO","msg":"kill_event","pod":"frontend-6d8f4b7c9-x2kpv","namespace":"staging","kind":"Deployment","target":"frontend","timestamp":"2026-06-23T08:15:30Z","dry_run":false}`

### Optional Prometheus metrics (Namespace `pod_killer`)
| Metric | Type | Labels |
|--------|------|--------|
| `pod_killer_pods_killed_total` | Counter | kind,namespace,target |
| `pod_killer_executions_total` | Counter | kind,namespace,target,result (killed\|skipped_probability\|no_pods\|floor_protected\|error) |
| `pod_killer_kill_errors_total` | Counter | kind,namespace,target |

### Health
`GET /healthz` → `200 ok` while the process is running (liveness only — the v0 "all goroutines alive" claim is dropped; a panicking goroutine would crash the process, so process-alive is the honest signal). Served on `--metrics-addr`.

### Success metrics (feature)
- Kills are visible/auditable in logs (`kill_event` + `kill_execution` per fired tick).
- Zero pod-killer-attributable production incidents (no workload taken below intended `minHealthy`).
- `--dry-run` output matches subsequent live behavior for the same runbook.

---

## Dependencies

| Dependency | Version | New/Reused | Purpose |
|-----------|---------|------------|---------|
| `github.com/nice-pink/NiceLog` | v0.1.13 | REUSED | Logging via `internal/log`. |
| `k8s.io/client-go` | v0.30.2 | REUSED | Typed client (workloads, pods), rest/clientcmd. |
| `k8s.io/apimachinery` | v0.30.2 | REUSED | `LabelSelectorAsSelector`, ListOptions, `apierrors`. |
| `k8s.io/client-go/dynamic` | v0.30.2 | REUSED | Argo Rollout (unstructured) GET. |
| `gopkg.in/yaml.v3` | v3.0.1 | REUSED | Runbook parsing. |
| `github.com/prometheus/client_golang` | v1.19.1 | REUSED (optional) | `pod_killer_*` counters. |
| `math/rand/v2`, `slices` | stdlib (Go 1.26) | NEW use | Jitter/probability/shuffle; clone. |
| `internal/iso8601`, `internal/killer`, `internal/kube`, `cmd/pod-killer` | in-repo | NEW | Parser, chaos logic, shared clients, binary. |

No new external module is added (in-repo ISO 8601 parser; rationale: ~60 lines, small well-defined subset, precise rejection of ambiguous fields, no transitive-dep risk).

### Test strategy
- `internal/iso8601`: table-driven unit tests (accept/reject grammar, incl. `"P"`,`"PT"`,`"P1DT"`,`"P1Y"`,`"PT1.5S"`).
- `internal/killer`: `Validate()` table tests; kill-count bounding (`minHealthy`, `-1`, fewer-pods-than-killPods); selector + delete via `k8s.io/client-go/kubernetes/fake` clientset (assert correct pods listed/deleted, dry-run deletes nothing, 404/409 swallowed). Scheduler timing not unit-tested (covered by manual `--dry-run`).

---

## Open Questions

| # | Question | Proposed default |
|---|----------|------------------|
| 1 | Configurable deny-list (`--deny-namespaces`)? | Hard-coded v0; flag in v1. |
| 2 | Overlapping targets (distinct keys, same pods) double-kill within a cycle? | Allowed; documented in README, not guarded. |
| 3 | `maxUnavailable`-style rate limiting beyond `minHealthy`? | v1. |
| 4 | Should `internal/kube` extraction also refactor `cmd/deploy-observer` now, or add the helper and migrate observer separately? | Add helper + use in pod-killer; migrate observer in the same PR if low-risk, else follow-up. |
| 5 | Argo Rollout selector path — confirm `spec.selector.matchLabels`/`matchExpressions` via unstructured matches how `internal/health` reads Rollouts. | Verify at implementation. |

---

## cmd/pod-killer/README.md (written during implementation)
Sections: 1) Overview + when to use vs chaos-mesh; 2) Runbook format (annotated example, all fields, `minHealthy` semantics, `killPods:-1`); 3) ISO 8601 grammar table (accept/reject; **Go-style `5m` NOT accepted**); 4) CLI flags; 5) Running locally (`--kubeconfig`, `--dry-run`); 6) Deploying in-cluster (namespace-scoped RBAC, runbook ConfigMap, Deployment `replicas:1`); 7) Safety (deny-list, own-namespace, minHealthy, dry-run, single-replica); 8) Observability (kill_event/kill_execution fields, optional metrics, healthz); 9) Known limitations (no matchExpressions-widening, no leader election, overlapping-target double-kill, ISO8601 subset).

---

## Revision History

| Version | Date | Author | Notes |
|---------|------|--------|-------|
| v0 | 2026-06-23 | backend-engineer agent | Initial draft. |
| v1 | 2026-06-23 | arch-spec orchestrator | R1 synthesis: minHealthy floor (MVP); full-selector via LabelSelectorAsSelector (fix silent widening); parser rejects "P"/"PT"/"P1DT" + scalar Duration; math/rand/v2 + ctx-aware sleep-first; jitter≥interval is an error; 404/409 swallow; namespace-scoped RBAC recommended; own-ns unresolved→FATAL; required kill_execution summary log; /healthz=process-alive; internal/kube shared helper; users + build-vs-buy rationale; success metrics; test strategy. |
| v2 | 2026-06-23 | arch-spec orchestrator | R2 synthesis: `time.NewTimer`+`Stop` instead of leak-prone `time.After`; concrete `rand.Int64N` jitter code (v2, not v1 `Int63n`); jitter optional→0; `sync.WaitGroup` drain specified; Security now covers overlapping-target double-kill + runbook ConfigMap write-access control. PO + backend SATISFIED in r2. |

## Review Log

Implemented by a backend-engineer agent; reviewed by code-reviewer agents over 3 rounds. Build verified green (`go build`, `go vet`, `gofmt -l`) after every round; new `internal/iso8601` + `internal/killer` unit tests pass; existing `detector`/`health` envtest suites still pass (no regression).

### Round 1
- **[Critical]** In-cluster own-namespace resolution silently fell through to `"default"` when the SA namespace file was unreadable/empty, weakening the own-namespace kill guard (`cmd/pod-killer/main.go`). — **Fixed:** detect in-cluster via `os.Stat(saDir)`; any read failure / empty file in-cluster is now FATAL, never a fall-through.
- **[Critical]** `selectorString(nil)` returned `("", nil)`; an empty `LabelSelector` was guarded with the wrong `== labels.Nothing()` check — both paths could pass `LabelSelector=""` to `Pods().List`, selecting **all pods in the namespace** (kill-set widening — the core hazard for a chaos tool) (`internal/killer/selector.go`). — **Fixed:** nil → error; "matches everything" guard now uses `selector.Empty()`; no path reaches `List` with an empty selector.
- **[Minor]** Deployment manifest set `prometheus.io/scrape` + `prometheus.io/path: /healthz`, which Prometheus would fail to parse (no `/metrics` endpoint) (`deploy/pod-killer/deployment.yaml`). — **Fixed:** scrape annotations commented out with a note.

### Round 2
- **[Minor]** Rollout `spec.selector` extraction collapsed `err != nil || !found`, dropping the underlying unstructured type-mismatch error behind a misleading "not found" message (`internal/killer/selector.go`). — **Fixed:** split branches; `err` wrapped with `%w`. Both round-1 critical fixes re-verified correct (reviewer empirically probed `metav1.LabelSelector{}.Empty()==true`).
- **Hardening (orchestrator-applied):** `strings.TrimSpace` on the SA namespace read (a trailing newline could otherwise corrupt the own-namespace guard comparison); `srv.Shutdown` given a 5s `context.WithTimeout` instead of `context.Background()`.

### Round 3
- **[Important]** Spec-required test coverage gap: the 404/409 swallow logic and the selector nil/empty guard had no tests (`internal/killer`). — **Fixed:** added `TestKill_404Swallowed`/`TestKill_409Swallowed` (fake clientset `PrependReactor`) and `selector_test.go` (nil/empty/valid `SelectorString`); exported `SelectorString` and updated call sites.
- Two minor suggestions left as-is (probability=0 per-tick DEBUG log; fake clientset ignores FieldSelector so `EligiblePods` phase filter is only exercised in a real cluster) — both documented, neither a correctness issue.

**Review status:** All clean after 3 round(s). 5 substantive issues found and fixed (2 Critical, 1 Important, 2 Minor) + 2 orchestrator hardening edits; 0 remaining. Build green; full test suite (incl. existing envtest) passes.

> **Implementation deviations from spec, accepted:** (1) `internal/kube` is wired into `cmd/pod-killer` only; `cmd/deploy-observer` was left on its existing client construction (per spec OQ#4 low-risk criterion). (2) Optional Prometheus `pod_killer_*` counters were not implemented (spec marked optional; `kill_execution` log carries available/killed/min_healthy/dry_run). (3) `resolveOwnNamespace` returns `"default"` out-of-cluster (local dry-run convenience); in-cluster remains FATAL-on-unresolvable as specified.
