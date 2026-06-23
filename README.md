# deploy-observer

A Go monorepo of small, single-purpose Kubernetes operational tools that share a
common module (`github.com/nice-pink/k8s-tools`), reusing the same
Kubernetes clients, NiceLog logging, metrics, and deploy patterns.

Each tool is a standalone binary under `cmd/`. The tools are independent — build
and deploy only the ones you need.

## Tools

| Tool | Purpose | Docs |
|------|---------|------|
| **deploy-observer** | Watches workload rollouts (Deployment, StatefulSet, DaemonSet, Argo Rollout), waits until the resource is fully healthy, then runs a user-defined playbook script once per revision. Optional Slack notifications and Prometheus metrics. | [`cmd/deploy-observer/README.md`](cmd/deploy-observer/README.md) |
| **pod-killer** | In-cluster chaos tool that periodically deletes pods of configured workloads on a jittered, probabilistic schedule to exercise resilience (restart behavior, PDBs, failover, alerting). | [`cmd/pod-killer/README.md`](cmd/pod-killer/README.md) |

See each tool's README for usage, configuration, CLI flags, RBAC, metrics, and
known limitations.

## Build

```sh
make build              # compile both binaries to bin/
make deploy-observer    # build just deploy-observer
make pod-killer         # build just pod-killer
make images             # build both container images
make test               # run the test suite
```

## Repository layout

| Path | Contents |
|------|----------|
| `cmd/` | Per-tool entrypoints and their READMEs / Dockerfiles |
| `internal/` | Shared packages (Kubernetes clients, observers, metrics, config) |
| `deploy/` | Example manifests: RBAC, config/playbook/runbook ConfigMaps, deployments |
| `docs/` | Architecture and implementation specs |

## Requirements

- Go 1.26+
- A Kubernetes cluster (in-cluster service account, or `--kubeconfig` for local runs)
