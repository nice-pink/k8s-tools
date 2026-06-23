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
| `--slack-test` | `false` | Validate Slack config, send a test message per enabled channel, and exit |

## Configuration

See `deploy/config-example.yaml` and `deploy/playbook-example.yaml` for annotated examples.

### Slack Notifications (opt-in)

Add a `notifications.slack` block to `config.yaml`. The feature is a complete no-op when the block is absent.

```yaml
notifications:
  slack:
    channel: "C01234ABCDE"          # default channel ID; required if any event is enabled
    minInterval: 5m                  # per-(resource,event) throttle; recommend >=5m for failure/error/timeout
    events:
      failure:                       # PRIMARY use case — script non-zero exit
        template: |
          *{{ .Kind }}/{{ .Namespace }}/{{ .Name }}* script FAILED (exit {{ .ExitCode }}).
          Revision `{{ .RevisionID }}`
          ```{{ .StderrTail }}```
      success:                       # opt-in (noisy at deploy volume)
        template: "*{{ .Kind }}/{{ .Namespace }}/{{ .Name }}* deployed OK — rev `{{ .RevisionID }}` in {{ printf "%.1f" .DurationSeconds }}s"
      error:                         # opt-in (infra errors; not fired on shutdown)
        template: "*{{ .Kind }}/{{ .Namespace }}/{{ .Name }}* observer error: {{ .ErrorMessage }}"
      timeout:                       # opt-in (health-wait exceeded)
        template: "*{{ .Kind }}/{{ .Namespace }}/{{ .Name }}* health timed out after {{ printf "%.0f" .DurationSeconds }}s"
```

Per-resource overrides go in `playbook.yaml` under the `slack:` key of a playbook entry; any field wins over the global default. An explicit empty template (`template: ""`) disables that event for the resource.

**Template data fields:** `.Kind`, `.Namespace`, `.Name`, `.RevisionID`, `.Event`, `.ExitCode`, `.DurationSeconds`, `.ErrorMessage`, `.StderrTail`, `.Timestamp`, `.ClusterID`, `.ObserverID`.

**FuncMap:** `upper`, `lower`, `trimSpace`. `printf` is a builtin.

**Token:** supply `SLACK_TOKEN=xoxb-…` as a Kubernetes Secret env var — never in config files.

```yaml
# In deployment.yaml:
env:
  - name: SLACK_TOKEN
    valueFrom:
      secretKeyRef:
        name: deploy-observer-slack
        key: token
  - name: CLUSTER_ID     # optional; surfaced as .ClusterID in templates
    value: "my-cluster"
  - name: OBSERVER_ID    # optional; surfaced as .ObserverID in templates
    value: "deploy-observer"
```

**Dry run:** `deploy-observer --config=... --playbook=... --slack-test` validates config, sends a test message to each enabled channel, and exits.

> **Dependency:** pinned to `github.com/nice-pink/slack-app v0.0.2` (provides the `send.NewClient(token)` API). The module requires Go 1.26+.

> **Vs Alertmanager:** this feature is complementary, not a replacement.  Infra-level alerting (on-call escalation, dedup, silences) belongs in Alertmanager.  Use this for rich playbook context (stderr tail, revision, duration) and app-team success messages.  See the [spec](docs/impl/PLAN_slack-notify_1782139271.md) for the full rationale.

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
| `deploy_observer_slack_notifications_total` | Counter | Slack sends by `event` and `result` (sent\|failed\|skipped\|throttled\|dropped) |
| `deploy_observer_slack_send_duration_seconds` | Histogram | Full dispatch duration including retries (`result=sent\|failed`) |

**Recommended alerts:**
- `increase(deploy_observer_script_failure_total[1h]) > 0`
- `increase(deploy_observer_script_error_total[1h]) > 0`
- `deploy_observer_informer_synced == 0`
- `increase(deploy_observer_slack_notifications_total{result="failed"}[1h]) > 0` (Slack delivery failures)

## Known Limitations

See the full list in the [architecture spec](docs/impl/PLAN_k8s-deploy-observer_1782133455.md#known-limitations). Key points:

1. **At-most-once across restarts** — the revision store is in-memory; a rollout that completes while the observer is down is not re-fired on restart.
2. **No leader election** — run exactly one replica in v1.
3. **No hot-reload** — config/playbook changes require a restart.
4. **Rapid successive rollouts are queued, not superseded** — the per-key queue runs each revision's script in order.
5. **Slack notifications are best-effort** — a Slack failure never blocks a rollout or prevents graceful shutdown. Sends are async with up to 3 attempts and a 10 s per-attempt timeout. `result=dropped` in `slack_notifications_total` indicates semaphore saturation (cap 16 concurrent sends).
6. **`success` notifications are noisy** — at high rollout frequency they generate one message per detected revision. Enable only for app-team channels with appropriate `minInterval` throttling. For on-call alerting prefer an Alertmanager rule.
7. **double-logging from slack-app** — `slack-app`/`goutil` emit their own log lines in addition to deploy-observer's NiceLog events. This is a known limitation until an upstream change is made.
