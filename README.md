# deploy-observer

A lightweight Kubernetes controller that watches workload rollouts (Deployment, StatefulSet, DaemonSet, Argo Rollout), waits until the resource is fully healthy, then executes a user-defined bash playbook script once per detected revision.

## Usage

```sh
deploy-observer \
  --config /etc/deploy-observer/config.yaml \
  --playbook /etc/deploy-observer/playbook.yaml \
  [--metrics-addr :9090] \
  [--log-level info] \
  [--kubeconfig ~/.kube/config] \
  [--shutdown-grace 30s]
```

### Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--config` | *(required)* | Path to config YAML listing observed resources |
| `--playbook` | *(required)* | Path to playbook YAML mapping resources to scripts |
| `--metrics-addr` | `:9090` | Address for `/metrics`, `/healthz`, `/readyz` |
| `--log-level` | `info` | `debug\|info\|warn\|error` |
| `--kubeconfig` | `""` | Path to kubeconfig; empty = in-cluster |
| `--shutdown-grace` | `30s` | Drain timeout for in-flight work on SIGTERM |

## Configuration

See `deploy/config-example.yaml` and `deploy/playbook-example.yaml` for annotated examples.

**Supported kinds:** `Deployment`, `StatefulSet`, `DaemonSet`, `Rollout` (Argo)

**Healthy definition:** see the [architecture spec](docs/impl/PLAN_k8s-deploy-observer_1782133455.md#healthy-definition-per-kind-corrected).

## Deployment

```sh
kubectl apply -f deploy/rbac.yaml
kubectl apply -f deploy/config-example.yaml
kubectl apply -f deploy/playbook-example.yaml
kubectl apply -f deploy/deployment.yaml
```

## RBAC

The ClusterRole in `deploy/rbac.yaml` grants:
- `get,list,watch` on `apps`: `deployments`, `statefulsets`, `daemonsets`, `controllerrevisions`
- `get,list,watch` on `argoproj.io`: `rollouts`
- `get` on `configmaps`, `secrets`
- `create,patch` on `events`

For namespace-scoped deployments, bind a Role in each observed namespace and in any namespace hosting a script ConfigMap.

## Metrics

Served on `--metrics-addr` (default `:9090/metrics`).

| Metric | Type | Description |
|--------|------|-------------|
| `deploy_observer_rollout_detected_total` | Counter | New revisions detected |
| `deploy_observer_health_wait_duration_seconds` | Histogram | Time to healthy (labels: `result=healthy\|timeout\|error`) |
| `deploy_observer_script_success_total` | Counter | Script exit 0 |
| `deploy_observer_script_failure_total` | Counter | Script non-zero exit |
| `deploy_observer_script_error_total` | Counter | Infrastructure failures (label: `reason`) |
| `deploy_observer_script_duration_seconds` | Histogram | Script wall-clock |
| `deploy_observer_env_resolve_duration_seconds` | Histogram | Env resolution time |
| `deploy_observer_informer_synced` | Gauge | 1 when informer is synced |

**Recommended alerts:**
- `increase(deploy_observer_script_failure_total[1h]) > 0`
- `increase(deploy_observer_script_error_total[1h]) > 0`
- `deploy_observer_informer_synced == 0`

## Known Limitations

See the full list in the [architecture spec](docs/impl/PLAN_k8s-deploy-observer_1782133455.md#known-limitations). Key points:

1. **At-most-once across restarts** — the revision store is in-memory; a rollout that completes while the observer is down is not re-fired on restart.
2. **No leader election** — run exactly one replica in v1.
3. **No hot-reload** — config/playbook changes require a restart.
4. **Rapid successive rollouts are queued, not superseded** — the per-key queue runs each revision's script in order.
