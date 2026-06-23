package killer

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestKill_PodsKilledMetric verifies pod_killer_pods_killed_total increments
// once per actually-deleted pod (labelled by target/deployment name) and is
// NOT incremented in dry-run. Uses unique labels to stay isolated from other
// tests that call Kill against the shared default registry.
func TestKill_PodsKilledMetric(t *testing.T) {
	mh := 0 // allow killing all
	tgt := Target{Kind: "StatefulSet", Name: "metric-tgt", Namespace: "metric-ns", KillPods: 2, MinHealthy: &mh}

	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: tgt.Namespace}},
		{ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: tgt.Namespace}},
	}
	client := fake.NewSimpleClientset()
	for i := range pods {
		if _, err := client.CoreV1().Pods(pods[i].Namespace).Create(context.Background(), &pods[i], metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	}

	c := podsKilledTotal.WithLabelValues(tgt.Kind, tgt.Namespace, tgt.Name)

	before := testutil.ToFloat64(c)
	Kill(context.Background(), client, tgt, pods, false /* dryRun */)
	if got := testutil.ToFloat64(c) - before; got != 2 {
		t.Fatalf("real kill: expected counter +2, got +%v", got)
	}

	before2 := testutil.ToFloat64(c)
	Kill(context.Background(), client, tgt, pods, true /* dryRun */)
	if got := testutil.ToFloat64(c) - before2; got != 0 {
		t.Fatalf("dry-run must not increment counter, got +%v", got)
	}
}
