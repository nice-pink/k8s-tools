package killer

import "github.com/prometheus/client_golang/prometheus"

// podsKilledTotal counts pods actually deleted by the killer (never incremented
// in dry-run). The `target` label is the configured workload (deployment) name.
var podsKilledTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
	Namespace: "pod_killer",
	Name:      "pods_killed_total",
	Help:      "Total pods deleted by pod-killer (excludes dry-run).",
}, []string{"kind", "namespace", "target"})

func init() {
	prometheus.MustRegister(podsKilledTotal)
}
