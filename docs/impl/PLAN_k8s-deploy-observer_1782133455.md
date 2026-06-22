# deploy-observer

> **Assumptions:**
> 1. The application runs in-cluster as a single Kubernetes Pod with a ServiceAccount bound to a ClusterRole (or per-namespace Roles) granting `get`, `list`, `watch` on `Deployment`, `StatefulSet`, `DaemonSet`, `ControllerRevision` (apps group), and the Argo Rollouts CRD (`argoproj.io/v1alpha1`, resource `rollouts`); `get` on `ConfigMap` and `Secret`; and `create` on `Event` (core group) for failure notification.
> 2. A single replica is deployed with **no leader election** in v1. Delivery is therefore **at-most-once per process lifecycle** (see Goals and Known Limitations). HA/leader-election is deferred to v2.
> 3. "New version started" is detected per-kind from a stable, controller-stamped revision discriminator (precise table in Data Model) — never from a degenerate `generation/observedGeneration` pair.
> 4. "Healthy" is a kind-specific steady state — fully updated, zero unavailable, partition-aware for StatefulSet (precise table in Data Model).
> 5. Each configured resource has at most one playbook; if a resource appears more than once in the playbook file, startup fails (duplicate is fatal, not last-wins).
> 6. Playbook scripts run as one-shot `bash` processes **inside the deploy-observer Pod** (never exec-in-target-pod). The observer image must contain `bash`.
> 7. Env vars injected into the script come from the `env` and `envFrom` (with `prefix` honored) entries of a selectable container (default: first container) of the target resource's **pod template spec**, resolved from the informer-cached object at script-run time. `secretKeyRef`/`configMapKeyRef`/`secretRef`/`configMapRef` are resolved against the API.
> 8. Scripts mounted from ConfigMaps are read at execution time so they can be hot-updated without restarting the observer.
> 9. Metrics are served on `:9090/metrics`; `/healthz` (liveness) and `/readyz` (readiness) share the same listener. No authN/TLS on these endpoints in v1.
> 10. Logging uses **`github.com/nice-pink/NiceLog`** (exact import path/API confirmed at implementation time — see Open Questions).
> 11. Argo Rollout health is read from `status.phase == "Healthy"`. The Rollout type is consumed via the dynamic client + `unstructured` to avoid the heavyweight argo-rollouts typed module.
> 12. Config and playbook YAML paths are CLI flags; files are read once at startup (no hot-reload in v1).

---

## Overview

`deploy-observer` is a lightweight Kubernetes controller-pattern application in Go. It watches a declarative list of workload resources (Deployments, StatefulSets, DaemonSets, Argo Rollouts) for the start of a new rollout, waits until the resource reaches a healthy steady state, then executes a user-defined playbook script once per detected rollout. It injects env vars from the target resource's pod template, emits Prometheus metrics and Kubernetes Events, and logs structured events via NiceLog.

The primary use case is post-deploy automation — smoke tests, cache warm-ups, notification hooks, feature-flag flips — that must fire after a new version is fully healthy, without polluting CI pipelines or granting external systems privileged cluster access.

**Target users:** Platform engineers / SREs who operate the cluster install this observer, author the `config.yaml` + `playbook.yaml`, and respond to failures (via Alertmanager rules on the emitted metrics and Kubernetes Events). Application teams may contribute playbook scripts via ConfigMaps in their own namespaces.

---

## Goals & Non-Goals

### Goals
- Detect new rollout revisions for configured Deployment, StatefulSet, DaemonSet, and Argo Rollout resources, using a correct per-kind revision discriminator.
- Wait for the resource to reach a fully healthy state (partition-aware) before triggering the playbook, bounded by `healthTimeout`.
- Execute a playbook script **at-most-once per detected rollout, per observer process lifecycle**, deduplicated on revision ID held in memory. (The in-memory store means a rollout that completes while the observer is down is not retried — see Known Limitations.)
- Inject env vars (`env` + `envFrom`, prefix-honored) from a selectable container of the target resource's pod template into the script environment.
- Support scripts embedded inline in the playbook YAML or mounted via a ConfigMap, with a per-script execution timeout.
- Expose Prometheus metrics (success/failure/timing) and emit Kubernetes Events on outcomes so operators have an alerting path.
- Expose `/healthz` (liveness) and `/readyz` (readiness gated on informer sync).
- Log structured events via NiceLog.

### Non-Goals
- Running scripts inside the target pod (exec-in-pod).
- Hot-reloading config/playbook files without restart (v2).
- Leader election / HA multi-replica and persisted delivery state (v2).
- Streaming script output to an external system (output is logged + tailed into events only).
- Mutating observed resources (read-only observer).
- Observing CronJob, Job, or HPA kinds.
- AuthN/TLS on metrics/health endpoints.
- **Built-in alerting transport** (PagerDuty/Slack). The observer emits metrics + Kubernetes Events; operators wire Alertmanager/event-exporter. Stated here explicitly so it is not assumed.

---

## Terminology

| Term | Definition |
|------|------------|
| **Observed resource** | A workload (Deployment, StatefulSet, DaemonSet, Argo Rollout) listed in `config.yaml`. |
| **Rollout event** | A new revision of an observed resource that deploy-observer detects and processes. |
| **Revision ID** | A stable, kind-specific string uniquely identifying a rollout revision (Data Model). |
| **Playbook** | A YAML document mapping an observed resource to a script run after it becomes healthy. |
| **Script** | A bash script — inline in the playbook YAML or referenced via a ConfigMap. |
| **Healthy** | A kind-specific steady state meaning the rollout completed with no unavailable replicas. |
| **Pod template env** | `env` + `envFrom` of the selected container in the target resource's pod template spec. |
| **Work queue** | A per-resource-key serialized queue decoupling informer dispatch from health-wait/script execution. |
| **NiceLog** | `github.com/nice-pink/NiceLog` — the structured logging library used throughout. |

---

## System Architecture

### Component Diagram

```mermaid
graph TD
    subgraph Cluster["Kubernetes Cluster"]
        subgraph Pod["deploy-observer Pod"]
            main["main.go (flags, wiring)"]
            cfgloader["ConfigLoader (config + playbook)"]
            watcher["ResourceWatcher (informers, resync=0)"]
            queue["Per-key WorkQueue + Workers"]
            detector["RolloutDetector (revision IDs)"]
            store["RevisionStore (in-mem, seeded flag)"]
            health["HealthChecker (per-kind, partition-aware)"]
            envres["EnvResolver (template env + prefix)"]
            exec["ScriptExecutor (bash, timeout, tempdir 0700)"]
            events["EventEmitter (k8s Events)"]
            metrics["MetricsServer (/metrics /healthz /readyz)"]
        end
        subgraph API["Kubernetes API"]
            appsAPI["apps/v1: Deploy/SS/DS/ControllerRevision"]
            rolloutsAPI["argoproj.io: Rollouts (dynamic)"]
            cmapi["ConfigMaps"]
            secapi["Secrets"]
            evapi["Events"]
        end
        prom["Prometheus (scrape :9090)"]
    end

    main --> cfgloader --> watcher
    main --> metrics
    watcher --> appsAPI
    watcher --> rolloutsAPI
    watcher --> queue --> detector --> store
    detector --> health --> envres
    envres --> secapi
    envres --> cmapi
    health --> exec --> cmapi
    exec --> events --> evapi
    exec --> metrics --> prom
```

### Component Descriptions

| Component | Package | Responsibility |
|-----------|---------|----------------|
| `main` | `cmd/deploy-observer` | Parse flags, load/validate config+playbook, wire components, start informers, workers, metrics server; handle signals. |
| `ConfigLoader` | `internal/config` | Parse + validate `config.yaml` and `playbook.yaml` into typed structs (incl. custom duration unmarshalling). |
| `ResourceWatcher` | `internal/watcher` | One informer per (kind, namespace) with `resyncPeriod=0`. Handlers **only enqueue** the resource key. Rollouts watched via dynamic informer on the CRD GVR. |
| `WorkQueue` + workers | `internal/worker` | `workqueue.RateLimitingInterface` keyed by `namespace/kind/name`. **One worker goroutine per configured resource key** (started only after `WaitForCacheSync` returns) serializes detect → health → exec, so a long health-wait/script for one resource never blocks another. Pool size = number of configured resources. |
| `RolloutDetector` | `internal/detector` | Compute the per-kind `RevisionID`; compare to `RevisionStore`; decide whether to process. |
| `RevisionStore` | `internal/detector` | In-memory `sync.Map` keyed by `namespace/kind/name` → `{revisionID, seeded}`. Prevents duplicate execution within a process lifecycle. |
| `HealthChecker` | `internal/health` | Evaluate per-kind healthy condition against the informer-cached object every 5s until healthy or `healthTimeout`. |
| `EnvResolver` | `internal/env` | Extract `env`/`envFrom` (prefix-honored) from the selected container; resolve Secret/ConfigMap refs via API with a bounded retry (3 attempts, exponential backoff) for transient API errors. Abort on any still-unresolved required ref. |
| `ScriptExecutor` | `internal/executor` | Read script (inline or ConfigMap) into a per-run `os.MkdirTemp` dir (0700), run `bash` with injected env under a `scriptTimeout` context. The command is started with `SysProcAttr{Setpgid: true}`; on timeout or context cancel the whole group is killed via `syscall.Kill(-pgid, syscall.SIGKILL)` so child processes (e.g. `curl`) do not orphan. Capture stdout/stderr. |
| `EventEmitter` | `internal/events` | Emit Kubernetes Events (`Normal`/`Warning`) on success/failure/timeout against the observed object reference. |
| `MetricsServer` | `internal/metrics` | `net/http` server: `/metrics`, `/healthz` (always 200 while alive), `/readyz` (200 once all informers synced). |

---

## Data Model

### config.yaml Schema

```yaml
# config.yaml — resources to observe
resources:
  - kind: Deployment          # Deployment | StatefulSet | DaemonSet | Rollout
    namespace: production
    name: my-api
    healthTimeout: 10m        # optional; default 15m
  - kind: Rollout
    namespace: production
    name: my-frontend
    healthTimeout: 20m
  - kind: StatefulSet
    namespace: staging
    name: my-db
  - kind: DaemonSet
    namespace: kube-system
    name: my-agent
```

```go
type Config struct {
    Resources []ResourceConfig `yaml:"resources"`
}

type ResourceConfig struct {
    Kind          string   `yaml:"kind"`           // Deployment|StatefulSet|DaemonSet|Rollout
    Namespace     string   `yaml:"namespace"`
    Name          string   `yaml:"name"`
    HealthTimeout Duration `yaml:"healthTimeout"`  // default 15m; see Duration below
}

// Duration wraps time.Duration with string YAML support ("10m", "1h30m").
type Duration time.Duration
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
    parsed, err := time.ParseDuration(value.Value)
    if err != nil { return fmt.Errorf("invalid duration %q: %w", value.Value, err) }
    *d = Duration(parsed)
    return nil
}
```

**Validation:** `kind` ∈ the four values (case-sensitive); `namespace`/`name` non-empty DNS labels; `healthTimeout` > 0 (default 15m); duplicate `namespace/kind/name` tuples are fatal.

### playbook.yaml Schema

```yaml
# playbook.yaml — resource -> script mapping
playbooks:
  - resource: { kind: Deployment, namespace: production, name: my-api }
    container: api            # optional; default = first container in pod template
    scriptTimeout: 5m         # optional; default 10m
    script:
      inline: |
        #!/bin/bash
        set -euo pipefail
        echo "Post-deploy smoke test for $APP_VERSION"
        curl -sf "http://my-api.production.svc.cluster.local/healthz"
  - resource: { kind: Rollout, namespace: production, name: my-frontend }
    script:
      configMapRef:
        name: deploy-scripts
        key: frontend-post-deploy.sh
        namespace: platform   # optional; default = resource namespace
  - resource: { kind: StatefulSet, namespace: staging, name: my-db }
    script:
      inline: |
        #!/bin/bash
        echo "DB migration check: $DB_HOST"
```

```go
type Playbook struct { Playbooks []PlaybookEntry `yaml:"playbooks"` }

type PlaybookEntry struct {
    Resource      ResourceRef `yaml:"resource"`
    Container     string      `yaml:"container,omitempty"`     // default: first container
    ScriptTimeout Duration    `yaml:"scriptTimeout,omitempty"` // default 10m
    Script        ScriptSpec  `yaml:"script"`
}
type ResourceRef struct { Kind, Namespace, Name string }
type ScriptSpec struct {
    Inline       string           `yaml:"inline,omitempty"`
    ConfigMapRef *ConfigMapKeyRef `yaml:"configMapRef,omitempty"`
}
type ConfigMapKeyRef struct {
    Name      string `yaml:"name"`
    Key       string `yaml:"key"`
    Namespace string `yaml:"namespace,omitempty"` // default: resource namespace
}
```

**Validation:** exactly one of `inline`/`configMapRef` per entry (fatal otherwise); each playbook `resource` must match a `config.yaml` entry (no match = fatal, to avoid silent typos); a config entry without a playbook = "watch only, no script" (allowed); duplicate playbook resource = fatal; `scriptTimeout` > 0 (default 10m).

### Revision ID Computation (corrected)

| Kind | Revision ID source | Notes |
|------|-------------------|-------|
| `Deployment` | annotation `deployment.kubernetes.io/revision` on the Deployment | Controller-stamped; canonical for `kubectl rollout history`. No ReplicaSet informer required. If absent (freshly created, pre-reconcile), `RevisionID = ""` and the resource is treated as unseeded until the controller stamps it. |
| `StatefulSet` | `ss.Status.UpdateRevision` | Target revision; changes when a new template is rolled. (`CurrentRevision` lags until completion and must not be used for detection.) |
| `DaemonSet` | name of the highest-`.revision` `ControllerRevision` owned by the DaemonSet | DaemonSet status exposes no stable update-revision across versions; the owned ControllerRevisions carry `controller-revision-hash` + `.revision`. Read from the **ControllerRevision informer cache**, filtered to the DaemonSet's namespace and to revisions whose `ownerReferences[].uid == ds.UID` (excludes StatefulSet revisions in the same namespace), taking max `.revision`. If none exists yet (controller lag), treat as transient and re-enqueue with backoff. |
| `Rollout` (Argo) | annotation `rollout.argoproj.io/revision` | Stamped by the Argo Rollouts controller. |

**Detection logic (all kinds):**
1. At startup: start informers → `WaitForCacheSync` → run a **single seed pass** that records `{revisionID, seeded:true}` for every configured resource from the synced cache (no events emitted) → start worker goroutines → flip `/readyz` to 200. Workers therefore never observe an unseeded key, so the only path that emits is a genuine post-startup change. (Restart is thus a no-op for already-current revisions — see Known Limitations.)
2. Informer handlers (running after seeding) enqueue `namespace/kind/name` to the work queue — no logic in the handler.
3. Worker computes current `RevisionID` from the cached object (for DaemonSet, from the ControllerRevision cache per the table above).
4. If `RevisionID != stored` and `RevisionID != ""`, store the new ID and process a rollout event; otherwise no-op.
5. `resyncPeriod = 0` so informer resyncs don't replay updates; revision IDs are stable across watch re-establishment.

### Healthy Definition (per kind, corrected)

Let `replicas = ptr.Deref(spec.replicas, 1)` (nil → 1).

| Kind | Healthy when |
|------|-------------|
| `Deployment` | `Status.ObservedGeneration >= Generation` AND `Status.UpdatedReplicas == replicas` AND `Status.AvailableReplicas == replicas` AND `Status.UnavailableReplicas == 0` |
| `StatefulSet` | `Status.ObservedGeneration >= Generation` AND `Status.UpdatedReplicas == replicas - partition` AND `Status.ReadyReplicas == replicas` AND (`partition > 0` OR `Status.CurrentRevision == Status.UpdateRevision`), where `partition = ptr.Deref(spec.updateStrategy.rollingUpdate.partition, 0)` |
| `DaemonSet` | `Status.ObservedGeneration >= Generation` AND `Status.NumberUnavailable == 0` AND `Status.NumberReady == Status.DesiredNumberScheduled` AND `Status.UpdatedNumberScheduled == Status.DesiredNumberScheduled` |
| `Rollout` | `status.phase == "Healthy"` |

HealthChecker re-reads the **informer cache** every 5s (no extra API calls). A `healthTimeout` context cancels the wait; timeout is logged, counted (`health_wait_duration_seconds{result="timeout"}`), and a `Warning` Event is emitted. A StatefulSet intentionally held at a non-zero `partition` is considered healthy once the updated ordinals are ready — operators staging a partitioned canary should size `healthTimeout` accordingly (documented in Known Limitations).

---

## API / Interface Design

### CLI Flags

```
deploy-observer
  --config        string  Path to config YAML (required)
  --playbook      string  Path to playbook YAML (required)
  --metrics-addr  string  Metrics/health listen address (default ":9090")
  --log-level     string  debug|info|warn|error (default "info")
  --kubeconfig    string  Kubeconfig path; empty = in-cluster
  --shutdown-grace duration  Drain timeout for in-flight work on SIGTERM (default 30s)
```

### Endpoints

| Path | Method | Purpose | Response |
|------|--------|---------|----------|
| `/metrics` | GET | Prometheus exposition | text/plain metrics |
| `/healthz` | GET | Liveness — process is alive | `200 ok` (only fails if process is dead) |
| `/readyz` | GET | Readiness — all informer caches synced | `200 ready` once synced; `503 not ready` until then |

Recommended probes:

```yaml
livenessProbe:  { httpGet: { path: /healthz, port: 9090 }, periodSeconds: 10 }
readinessProbe: { httpGet: { path: /readyz,  port: 9090 }, periodSeconds: 5 }
```

### File contracts
`config.yaml` / `playbook.yaml`: see Data Model. Loaded once at startup. Invalid YAML or validation failure → structured FATAL log + non-zero exit. Playbook entries referencing unknown resources are fatal (not silently ignored).

---

## Key Flows

### Flow 1: Detect → Wait Healthy → Run Script → Emit Outcome

```mermaid
sequenceDiagram
    participant API as Kube API
    participant Inf as Informer
    participant Q as WorkQueue
    participant W as Worker(key)
    participant Det as Detector
    participant H as HealthChecker
    participant E as EnvResolver
    participant X as ScriptExecutor
    participant Ev as Events+Metrics

    API->>Inf: Modified(obj)
    Inf->>Q: enqueue(ns/kind/name)   %% returns immediately
    Q->>W: dequeue key
    W->>Det: compute RevisionID
    alt not seeded
        Det->>Det: store seed, no event
    else seeded & changed
        Det->>Ev: rollout_detected_total++ ; Normal Event
        W->>H: WaitHealthy(ctx, healthTimeout)
        loop every 5s (cache read)
            H->>H: evaluate per-kind condition
        end
        alt timeout
            H->>Ev: health_wait{result=timeout} ; Warning Event ; abort
        else healthy
            W->>E: resolve env (selected container, prefix)
            alt any required ref unresolved
                E->>Ev: script_error{reason=env_resolve_failed} ; Warning Event ; abort
            else resolved
                W->>X: run script (tempdir 0700, scriptTimeout)
                alt exit 0
                    X->>Ev: script_success_total++ ; duration ; Normal Event
                else non-zero / timeout / exec error
                    X->>Ev: script_failure_total++ (or script_error_total) ; Warning Event(stderr tail)
                end
            end
        end
    end
```

### Flow 2: Startup

```mermaid
sequenceDiagram
    participant M as main
    participant C as ConfigLoader
    participant Wt as Watcher
    participant Mx as MetricsServer
    M->>C: load+validate config+playbook
    alt invalid
        C-->>M: FATAL, exit 1
    end
    M->>Mx: start (/metrics /healthz /readyz=503)
    M->>Wt: start informers (resync=0), workers
    Wt->>Wt: WaitForCacheSync; seed RevisionStore (no events)
    Wt->>Mx: mark synced -> /readyz=200
    M->>M: block until SIGTERM/SIGINT
```

### Flow 3: Env Resolution

```mermaid
sequenceDiagram
    participant E as EnvResolver
    participant API as Kube API
    E->>E: pick container (configured name or first)
    loop env[]
        alt value literal
            E->>E: use value
        else secretKeyRef
            E->>API: GET Secret; data[key]
        else configMapKeyRef
            E->>API: GET ConfigMap; data[key]
        end
    end
    loop envFrom[]
        alt secretRef
            E->>API: GET Secret; all keys (apply prefix)
        else configMapRef
            E->>API: GET ConfigMap; all keys (apply prefix)
        end
    end
    E->>E: merge: later envFrom[] overrides earlier; env[] overrides all; retry transient API errors (3x); abort if any required ref still missing
```

### Flow 4: Graceful Shutdown

On SIGTERM/SIGINT: stop accepting new queue items, cancel the root context (propagated to in-flight health-waits and script `exec.CommandContext`), wait up to `--shutdown-grace` (default 30s) for workers to drain, then exit. In-flight scripts receive context cancellation → process group killed; the outcome is logged as `script_exec_error{reason=shutdown}`.

---

## Security & Compliance

### RBAC

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: { name: deploy-observer }
rules:
  - apiGroups: ["apps"]
    resources: ["deployments","statefulsets","daemonsets","controllerrevisions"]
    verbs: ["get","list","watch"]
  - apiGroups: ["argoproj.io"]
    resources: ["rollouts"]
    verbs: ["get","list","watch"]
  - apiGroups: [""]
    resources: ["configmaps","secrets"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["create","patch"]
```

The `patch` verb on `events` is required by client-go's `record.EventBroadcaster`, which aggregates repeated events by patching the `count`/`lastTimestamp` of an existing Event rather than creating duplicates.

> **Namespace-scoped deployments:** If using per-namespace Roles instead of a ClusterRole, bind the Role in **every** observed namespace AND in any namespace hosting a script ConfigMap (`configMapRef.namespace`). Missing bindings surface as 403 at watch/script-read time. The ClusterRole form above avoids this.

### Script execution security
- Scripts run as the observer container's UID/GID (run non-root, e.g. UID 1000, read-only root FS except the temp dir).
- Each run uses a dedicated `os.MkdirTemp` directory (mode 0700); the script file inside is 0700; the directory is `defer`-removed (and removed on shutdown cancellation).
- Resolved env (including secret values) is passed via `exec.Cmd.Env` and is **never logged**. Note: env values are visible in `/proc/<pid>/environ` of the child for its lifetime — acceptable inside the isolated container, stated explicitly here.
- `bash` must exist in the image. Scripts have the observer pod's network reach; restrict via NetworkPolicy if needed.
- Inline scripts live in plaintext in the playbook YAML — treat that file as sensitive if it carries secrets. ConfigMap-mounted scripts are not encrypted at rest — do not embed credentials there.
- No exec-in-pod capability is used or granted.

---

## Scalability & Performance

- **Single-replica** observer; on restart it re-seeds from current state and does not re-fire scripts for already-current revisions (at-most-once, Known Limitations).
- **Informers:** one `SharedIndexInformer` per (kind, namespace) pair; `resyncPeriod=0`. M pairs ⇒ M watch connections.
- **Concurrency:** informer handlers do O(1) enqueue. A `workqueue.RateLimitingInterface` plus a bounded worker pool processes keys; per-key serialization guarantees a 15-minute health-wait or long script on resource A never blocks resource B (even in the same informer).
- **Health poll:** cache reads every 5s; ≤180 reads per 15-minute timeout — negligible, zero extra API load.
- **Extra API calls** occur only per rollout event: ControllerRevision list (DaemonSet), Secret/ConfigMap reads (env + ConfigMap scripts), Event creation. Bounded by rollout frequency, not watch volume.
- **Memory:** one small record per configured resource in `RevisionStore`.
- **SLO target (v1):** detect→script-start latency ≤ (health-wait + 5s poll jitter); script-start overhead (env resolve + temp write) p95 < 2s under nominal API latency.

---

## Observability

### Prometheus Metrics

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `deploy_observer_rollout_detected_total` | Counter | `kind,namespace,name` | New revisions detected. |
| `deploy_observer_health_wait_duration_seconds` | Histogram | `kind,namespace,name,result` (`healthy`\|`timeout`\|`error`) | Wait time to healthy. Buckets: 10,30,60,120,300,600,900. Timeout count = `..._count{result="timeout"}` (no separate counter). |
| `deploy_observer_script_success_total` | Counter | `kind,namespace,name` | Script exit 0. |
| `deploy_observer_script_failure_total` | Counter | `kind,namespace,name` | Script non-zero exit (script logic failure). |
| `deploy_observer_script_error_total` | Counter | `kind,namespace,name,reason` (`exec_failed`\|`script_read_failed`\|`env_resolve_failed`\|`timeout`\|`shutdown`) | Failure before/around execution (infrastructure, not script logic). |
| `deploy_observer_script_duration_seconds` | Histogram | `kind,namespace,name,result` (`success`\|`failure`) | Script wall-clock. Buckets: 1,5,15,30,60,120,300. |
| `deploy_observer_env_resolve_duration_seconds` | Histogram | `kind,namespace,name,result` (`success`\|`failure`) | Env resolution time. Buckets: 0.1,0.5,1,5. |
| `deploy_observer_informer_synced` | Gauge | `kind,namespace` | 1 when the (kind,namespace) informer is synced, 0 on de-sync. |

Notes: prefix `deploy_observer_`. `kind` is the exact config string. `informer_synced` intentionally lacks `name` (one informer serves many named resources) — join on `(kind,namespace)`. Time series for resources removed from config persist until the scrape target restarts — expected Prometheus behavior, not a cardinality leak. Cardinality is bounded by the configured resource count.

**Recommended alerts:** `increase(deploy_observer_script_failure_total[1h]) > 0`; `increase(deploy_observer_script_error_total[1h]) > 0`; `deploy_observer_informer_synced == 0`.

### Kubernetes Events
Emitted against the observed object's reference (operator-visible via `kubectl describe`):

| Reason | Type | When |
|--------|------|------|
| `RolloutDetected` | Normal | New revision detected. |
| `ResourceHealthy` | Normal | Reached healthy. |
| `HealthTimeout` | Warning | Did not reach healthy within `healthTimeout`. |
| `ScriptSucceeded` | Normal | Script exit 0. |
| `ScriptFailed` | Warning | Non-zero exit (message carries stderr tail, ≤256 chars). |
| `ScriptError` | Warning | exec/read/env-resolve/timeout/shutdown failure. |

### Log Events (NiceLog, structured)

| Event | Level | Key fields |
|-------|-------|-----------|
| `observer_started` | INFO | `config_path,playbook_path,resource_count` |
| `informer_synced` | INFO | `kind,namespace` |
| `rollout_detected` | INFO | `kind,namespace,name,revision_id,previous_revision_id` |
| `health_wait_started` | INFO | `kind,namespace,name,revision_id,timeout` |
| `resource_healthy` | INFO | `kind,namespace,name,revision_id,wait_duration_seconds` |
| `health_timeout` | WARN | `kind,namespace,name,revision_id,timeout` |
| `env_resolve_error` | ERROR | `kind,namespace,name,error` |
| `script_read_error` | ERROR | `kind,namespace,name,source,error` |
| `script_started` | INFO | `kind,namespace,name,revision_id,script_source,timeout` |
| `script_success` | INFO | `kind,namespace,name,revision_id,exit_code,duration_seconds` |
| `script_failure` | ERROR | `kind,namespace,name,revision_id,exit_code,duration_seconds,stderr_tail` |
| `script_exec_error` | ERROR | `kind,namespace,name,revision_id,reason,error` |
| `config_validation_error` | FATAL | `error` |
| `observer_stopping` | INFO | `signal,inflight` |

Example NiceLog call (exact API to confirm — see Open Questions):

```go
log.Info("rollout_detected",
    "kind", kind, "namespace", ns, "name", name,
    "revision_id", rev, "previous_revision_id", prev)
```

---

## Dependencies

| Dependency | Purpose | Owner |
|------------|---------|-------|
| `k8s.io/client-go` | API client, `SharedIndexInformer`, dynamic client, `workqueue`, `leaderelection` (v2), `tools/record` (Events) | kubernetes-sigs |
| `k8s.io/apimachinery` | Core types, `unstructured`, `runtime`, `ptr` helpers | kubernetes-sigs |
| `k8s.io/api` | Typed `apps/v1` + `core/v1` structs | kubernetes-sigs |
| `k8s.io/client-go/dynamic` + `dynamicinformer` | Watch Argo `Rollout` CRD via `unstructured` (avoids heavy argo-rollouts module) | kubernetes-sigs |
| `github.com/nice-pink/NiceLog` | Structured logging | nice-pink |
| `github.com/prometheus/client_golang` | Metrics exposition + instrumentation | Prometheus |
| `sigs.k8s.io/yaml` or `gopkg.in/yaml.v3` | YAML parsing (with custom duration unmarshalling) | go-yaml / k8s |

**Go version:** 1.22+. **No web framework** — `net/http` stdlib for metrics/health.

---

## Known Limitations

1. **At-most-once across restarts.** `RevisionStore` is in-memory. A rollout that completes while the observer is down (or between detect and script completion) is silently skipped on restart — the new revision is seeded as already-handled. Mitigation today: keep the observer highly available via fast restart; consider optional persistence (OQ #2) if stronger guarantees are required.
2. **No leader election.** Two replicas would double-fire scripts; run exactly one replica in v1.
3. **DaemonSet env is template-only.** Node-specific env (downward-API `HOST_IP`, `NODE_NAME`, etc.) is read from the pod template, not a running pod, so per-node resolved values are not available.
4. **Partitioned StatefulSet canaries** are reported healthy once updated ordinals are ready; long manual-gate pauses may exhaust `healthTimeout` — size it accordingly.
5. **No hot-reload** of config/playbook (restart required).
6. **Rapid successive rollouts are queued, not superseded.** If a resource rolls out twice in quick succession (e.g. bad deploy + hotfix), the per-key queue runs the first revision's script to completion, then the second's. Scripts that mutate shared state (cache warm-up, feature-flag flip) may briefly reflect the older revision. Supersede-latest is deferred to v2.
7. **Shutdown- or transient-failure-interrupted scripts are not auto-retried.** A script killed by SIGTERM (`ScriptError{reason=shutdown}`) or aborted by env-resolution failure that outlasts the 3-attempt retry budget will not re-run after restart (the revision is seeded as handled). Operator recovery: re-trigger by pushing a new revision of the target resource, or run the playbook's effect manually. Operators should alert on `script_error_total` to catch these.

---

## Deployment & Packaging

- **Image:** minimal base **with bash** — e.g. `gcr.io/distroless/base` does not include bash, so use `cgr.dev/chainguard/bash`-style or `alpine:3.x` + `bash` (and `ca-certificates`). Run non-root (UID 1000), read-only root FS, writable `emptyDir` mounted at the temp directory.
- **Build/publish ownership:** platform team builds via the project CI and publishes to the org registry; the spec assumes a single multi-arch image tagged by release.
- **Workload:** `Deployment` with `replicas: 1`, the RBAC above, ServiceAccount, liveness/readiness probes as shown, and `terminationGracePeriodSeconds >= shutdown-grace`.
- Config and playbook are supplied via mounted ConfigMaps referenced by the `--config`/`--playbook` flags.

---

## Open Questions

1. **Leader election / HA (v2):** Add `leaderelection` (Lease) to survive pod failure without missing rollouts? Accept single-replica gap for v1? -> accept single replica gap for v1.
2. **Persisted delivery state:** Persist `RevisionStore` (ConfigMap/PVC) to upgrade at-most-once → at-least-once across restarts? Cost: an API write per revision change. Recommend deferring to v2 unless a concrete requirement exists.
3. **NiceLog API surface:** Confirm exact import path (`github.com/nice-pink/NiceLog` vs a sub-package) and call signature (variadic KV vs `slog.Attr`) and whether runtime `--log-level` is settable. Resolve before implementation.
4. **DaemonSet scope:** Is template-only env sufficient for the real use cases, or should DaemonSet move to Non-Goals for v1? -> Move to non-goals.
5. **Event volume:** High-frequency rollouts could generate many Kubernetes Events (etcd pressure). Add per-resource event rate limiting (client-go `record` broadcaster already aggregates) — confirm aggregation settings. -> add rate limiting per hour

---

## Revision History

| Version | Date | Author | Summary |
|---------|------|--------|---------|
| v0 | 2026-06-22 | backend-engineer agent | Initial draft. |
| v1 | 2026-06-22 | arch-spec orchestrator | Round-1 synthesis: corrected per-kind revision IDs + health (partition/nil-guard), per-key workqueue concurrency model, at-most-once semantics + Known Limitations, K8s Event notifications, `/readyz`, `scriptTimeout`, env prefix + partial-failure policy, duration YAML unmarshalling, secret/temp hygiene, dynamic Rollout client, persona, Deployment & Packaging, metric/log consistency. |
| v2 | 2026-06-22 | arch-spec orchestrator | Round-2 synthesis: DaemonSet ControllerRevision cache + ownerRef filter, worker = one goroutine/key started post-sync, single seed pass, Deployment absent-annotation rule, `Setpgid` process-group kill, `envFrom` precedence, env-resolve retry budget, Events `patch` rationale, supersede-vs-queue + interrupted-script recovery limitations. PO satisfied in r2; addresses all r2 engineering gaps. |

## Review Log

Implemented by a backend-engineer agent; reviewed by code-reviewer agents over 3 rounds. Build verified green (`go build ./...`, `go vet ./...`, `gofmt -l .`) after every round.

### Round 1
- **[Critical]** Multi-namespace DaemonSet ControllerRevision informer used last-one-wins single field (`watcher.go`, `detector.go`) — DaemonSets outside the last-iterated namespace looked up revisions in the wrong informer, returning `OutcomeTransient` forever and permanently blocking script execution. — **Fixed:** changed to `CRInformers map[string]cache.SharedIndexInformer` keyed by namespace; `daemonSetRevision` looks up by `ds.Namespace`; all call sites updated.
- **[Major]** Worker success path never called `queue.Forget(item)` (`worker.go`) — accumulated exponential backoff from any prior transient error silently delayed all future events for that key. — **Fixed:** added `Forget` on the success path before `Done`.
- **[Minor]** ConfigMap script-read failures emitted generic `exec_failed` metric/`script_exec_error` log instead of the spec's `script_read_failed`/`script_read_error` (`worker.go`, `executor.go`). — **Fixed:** added `executor.ScriptReadError` type; worker maps it to the correct metric reason + log event with `source` field.

### Round 2
- **[Critical]** Round-1 `Forget` fix regression (`worker.go`) — `process()` returned `nil` on transient paths (`obj==nil`, `OutcomeTransient`) that had already called `AddRateLimited`, so `Run()` then called `Forget`, erasing the just-set backoff and producing a tight retry loop. — **Fixed:** `process()` now returns `(retry bool, err error)`; transient paths return `(true, nil)`; `Run()` calls `AddRateLimited` for retry-or-error and `Forget` only on clean non-retry success.
- **[Minor]** `/readyz` flipped to 200 before worker goroutines started (`main.go`), violating the spec startup ordering. — **Fixed:** moved `MarkSynced()` to after the worker-launch loop.

### Round 3
- No correctness, security, or spec-compliance issues found ✓. Both round-2 fixes verified correct; all 8 metrics and 6 Event reasons match the spec exactly; queue `Forget`/`AddRateLimited`/`Done` ordering confirmed correct; graceful-shutdown bounding and secret hygiene confirmed.
- Two cosmetic suggestions raised (misleading negative-duration error message; `inflight` log field naming) — **applied post-review** by the orchestrator (error messages reworded; `inflight` → `queue_depth`).

**Review status:** All clean after 3 round(s). 5 substantive issues found and fixed (2 Critical, 1 Major, 2 Minor) + 2 cosmetic suggestions applied. Build green; no open issues.
