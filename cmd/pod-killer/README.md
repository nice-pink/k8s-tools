# pod-killer

A lightweight in-cluster chaos tool that periodically deletes pods of configured workloads (Deployments, StatefulSets, Argo Rollouts) to exercise resilience: restart behavior, PDBs, failover, and alerting.

## 1. Overview and when to use vs chaos-mesh

`pod-killer` is a ~few-hundred-line scheduler that lives in the same module as `deploy-observer`. It reuses existing Kubernetes clients, NiceLog, RBAC, and deploy patterns, and needs no CRDs, controllers, or a chaos platform.

**Use pod-killer when:** you want scheduled, probabilistic pod deletion on a jittered interval — no more, no less.

**Use chaos-mesh / litmus / kube-monkey when:** you need rich fault injection (network partitions, IO errors, CPU throttling, time skew, syscall injection). `pod-killer` intentionally does not replace those tools.

---

## 2. Runbook format

The runbook is a YAML file (usually delivered as a ConfigMap) with a `targets` list. Each entry describes one workload to periodically kill pods on.

```yaml
targets:
  - kind: Deployment          # Deployment | StatefulSet | Rollout
    name: frontend
    namespace: staging
    killPods: 1               # >=1, or -1 = all eligible (bounded by minHealthy)
    minHealthy: 2             # floor of running pods kept alive; default 1 if omitted
    interval: PT10M           # ISO 8601 duration; must be > 0
    jitter: PT2M              # ISO 8601 duration; 0..interval (exclusive); default 0
    probability: 100          # 0..100 %; roll each tick before killing

  - kind: StatefulSet
    name: redis
    namespace: staging
    killPods: -1              # kill all eligible, but keep minHealthy alive
    minHealthy: 1
    interval: P1D
    jitter: PT15M
    probability: 50

  - kind: Rollout
    name: canary-worker
    namespace: staging
    killPods: 1
    interval: PT30M
    jitter: PT5M
    probability: 75
```

### All fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `kind` | string | required | `Deployment`, `StatefulSet`, or `Rollout`. |
| `name` | string | required | Workload name. |
| `namespace` | string | required | Workload namespace. |
| `killPods` | int | required | Number to kill per tick (`>=1`), or `-1` to kill all eligible. Always bounded by `minHealthy`. `0` is rejected — use `probability:0` to disable. |
| `minHealthy` | int | `1` | Minimum running pods never killed below. `0` allows zeroing — use consciously. Omit to keep the default floor of 1. |
| `interval` | ISO 8601 | required | Base period between kills. Must be `>0`. |
| `jitter` | ISO 8601 | `0` (no jitter) | Random offset applied to each sleep: `interval ± jitter`. Must be `<interval`. |
| `probability` | int | required | Probability in percent (`0..100`) that a given tick actually fires a kill. |

### `minHealthy` semantics

`minHealthy` is the floor that `pod-killer` will never violate. The kill count is bounded:

```
available = len(running + not-terminating pods)
want      = killPods; if want == -1 { want = available }
maxKill   = max(0, available - minHealthy)
killN     = min(want, maxKill)
```

If `available <= minHealthy`, `killN == 0` and nothing is deleted that tick.

Setting `minHealthy: 0` is the only way to ever kill all pods of a workload. It must be set explicitly — the default is `1`.

### `killPods: -1` semantics

`-1` means "kill all eligible pods, up to the `minHealthy` floor". With `minHealthy: 1` and 5 running pods, `killPods: -1` kills 4.

---

## 3. ISO 8601 duration grammar

`pod-killer` uses ISO 8601 durations, **not** Go-style durations. `5m` or `1h30m` are rejected.

### Accepted grammar: `P[nD][T[nH][nM][nS]]`

| Example | Value | Notes |
|---------|-------|-------|
| `PT30S` | 30 seconds | |
| `PT5M` | 5 minutes | |
| `PT1H30M` | 1.5 hours | |
| `P1D` | 24 hours | |
| `P1DT2H30M` | 26.5 hours | |
| `P2DT3H4M5S` | 2d+3h+4m+5s | |

### Rejected

| Example | Reason |
|---------|--------|
| `5m` | Go-style, not ISO 8601 |
| `P` | No fields |
| `PT` | T present, no H/M/S |
| `P1DT` | T present, no H/M/S |
| `P1Y` | Years rejected (calendar-ambiguous) |
| `P2M` | Bare months rejected (calendar-ambiguous, and `M` only valid inside `T` as minutes) |
| `PT1.5S` | Fractional fields rejected |

---

## 4. CLI flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--runbook` | string | `""` (required) | Path to runbook YAML. |
| `--dry-run` | bool | `false` | Log intended kills; delete nothing. |
| `--kubeconfig` | string | `""` | Kubeconfig path; empty = in-cluster. |
| `--log-level` | string | `"info"` | `debug\|info\|warn\|error`. |
| `--metrics-addr` | string | `":9090"` | Listen address for `/healthz` and `/metrics`. |

---

## 5. Running locally

Use `--kubeconfig` and `--dry-run` to test a runbook against a real cluster without deleting anything:

```bash
go run ./cmd/pod-killer \
  --runbook=./my-runbook.yaml \
  --dry-run \
  --kubeconfig=$HOME/.kube/config \
  --log-level=debug
```

The log will show `kill_event` entries with `"dry_run": true` for each intended deletion and `kill_execution` summaries per tick. No pods are actually deleted.

---

## 6. Deploying in-cluster

### Quick-start

```bash
# 1. Edit the runbook ConfigMap for your targets.
kubectl apply -f deploy/pod-killer/runbook-configmap.yaml

# 2. Create the ServiceAccount + per-namespace Role+RoleBinding.
#    Duplicate the Role+RoleBinding for each target namespace.
kubectl apply -f deploy/pod-killer/rbac.yaml

# 3. Deploy (replicas:1 — do not change to 2+).
kubectl apply -f deploy/pod-killer/deployment.yaml
```

### RBAC model

The recommended model is **namespace-scoped Roles + RoleBindings** — one per target namespace. This makes the API server an additional blast-radius fence. The pod-killer process cannot delete pods in a namespace it has no RoleBinding in, regardless of what is in the runbook.

The optional ClusterRole+ClusterRoleBinding (commented out in `rbac.yaml`) is provided for convenience when targeting many namespaces, but it grants cluster-wide `pods:delete` — the API-layer fence is gone and only the in-process deny-list applies.

### runbook ConfigMap access control

The runbook is the authoritative source of what gets killed and how aggressively. Restrict write access (`kubectl apply`, `kubectl edit`, `kubectl patch`) to the runbook ConfigMap to the same population authorized to approve chaos experiments. Anyone with write access can set `minHealthy: 0` / `killPods: -1` on any allowed namespace.

---

## 7. Safety

| Mechanism | What it prevents |
|-----------|-----------------|
| `minHealthy` floor | Killing below the configured running-pod count. |
| Namespace deny-list | Targeting `kube-system`, `kube-public`, `kube-node-lease`. |
| Own-namespace guard | Targeting the namespace pod-killer itself runs in. |
| `--dry-run` | All Delete calls suppressed; decisions logged with `"dry_run": true`. |
| Single replica | `replicas: 1` prevents double-kill from concurrent instances. |
| Fail-fast validation | Bad runbook → FATAL log + non-zero exit at startup. |

The deny-list and own-namespace guard are **defense-in-depth**, not the primary fence. Use namespace-scoped RBAC as the API-layer boundary (see §6).

---

## 8. Observability

### Log events (NiceLog JSON)

**`kill_event`** — one per pod deleted (or per intended kill in dry-run):
```json
{"level":"INFO","msg":"kill_event","pod":"frontend-abc-xyz","namespace":"staging","kind":"Deployment","target":"frontend","timestamp":"2026-06-23T08:15:30Z","dry_run":false}
```

**`kill_execution`** — one per fired tick (even if killN==0):
```json
{"level":"INFO","msg":"kill_execution","kind":"Deployment","target":"frontend","namespace":"staging","available":5,"killed":2,"min_healthy":2,"dry_run":false}
```

**`pod_killer_start`** — at startup:
```json
{"level":"INFO","msg":"pod_killer_start","targets":3,"dry_run":false,"version":"v0"}
```

**`kill_skipped_probability`** — DEBUG, fired when the probability roll misses.

**`kill_no_pods`** — WARN, fired when no eligible pods were found.

**`kill_pod_error`** — WARN, per-pod unexpected delete error (404/409 are swallowed at DEBUG).

### Prometheus metrics

Exposed at `GET /metrics` on `--metrics-addr` (default `:9090`):

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `pod_killer_pods_killed_total` | Counter | `kind`, `namespace`, `target` | Pods actually deleted (the `target` label is the configured workload/deployment name). Not incremented in dry-run. |

Example query — kills per deployment over the last hour:
```promql
sum by (target) (increase(pod_killer_pods_killed_total[1h]))
```

### Health endpoint

`GET /healthz` → `200 ok` — process-alive liveness signal. Served on `--metrics-addr` (default `:9090`), alongside `/metrics`.

---

## 9. Known limitations

- **No leader election.** `replicas: 1` only. Two instances double-kill every workload.
- **Overlapping-target double-kill.** Two runbook targets with distinct `Key()`s but overlapping pod selectors each apply their own independent `minHealthy` bounding, so together they can drive a workload below the intended floor. The runbook author is responsible for non-overlapping targets.
- **ISO 8601 subset.** Only `PnDTnHnMnS` with integer fields. No years, no months, no fractions.
- **Deployment selector spans ReplicaSets.** During a rolling update both old and new pods are eligible — this is intentional (kill any pod of the workload), but may be surprising.
- **Shared selector overlap.** If a sibling workload happens to share identical selector labels with a target, its pods could match. This is a rare cluster misconfiguration but is not guarded in v0.
- **No dynamic runbook reload.** A SIGHUP or file-watch restart is not implemented; restart the process to pick up runbook changes.
