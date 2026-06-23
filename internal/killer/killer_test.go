package killer_test

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/nice-pink/deploy-observer/internal/killer"
)

func makePods(ns string, names ...string) []corev1.Pod {
	pods := make([]corev1.Pod, 0, len(names))
	for _, n := range names {
		pods = append(pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      n,
				Namespace: ns,
			},
		})
	}
	return pods
}

func countPods(t *testing.T, client *fake.Clientset, ns string) int {
	t.Helper()
	list, err := client.CoreV1().Pods(ns).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return len(list.Items)
}

func TestKill_DryRun_NothingDeleted(t *testing.T) {
	t.Parallel()
	pods := makePods("staging", "pod-1", "pod-2", "pod-3")
	client := fake.NewSimpleClientset()

	// Pre-populate
	for _, p := range pods {
		p := p
		if _, err := client.CoreV1().Pods(p.Namespace).Create(context.Background(), &p, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	}

	tgt := validTarget()
	tgt.KillPods = 2
	killer.Kill(context.Background(), client, tgt, pods, true /* dryRun */)

	if got := countPods(t, client, "staging"); got != 3 {
		t.Fatalf("dry-run: expected 3 pods remaining, got %d", got)
	}
}

func TestKill_DeletesBounded(t *testing.T) {
	t.Parallel()
	pods := makePods("staging", "pod-1", "pod-2", "pod-3", "pod-4")
	client := fake.NewSimpleClientset()

	for _, p := range pods {
		p := p
		if _, err := client.CoreV1().Pods(p.Namespace).Create(context.Background(), &p, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	}

	tgt := validTarget()
	tgt.KillPods = 10 // more than available-minHealthy
	tgt.MinHealthy = ptr(2)

	// available=4, minHealthy=2 → maxKill=2; want=10 → killN=2
	killer.Kill(context.Background(), client, tgt, pods, false)

	remaining := countPods(t, client, "staging")
	if remaining != 2 {
		t.Fatalf("expected 2 pods remaining, got %d", remaining)
	}
}

func TestKill_KillPodsMinusOne(t *testing.T) {
	t.Parallel()
	pods := makePods("staging", "pod-1", "pod-2", "pod-3")
	client := fake.NewSimpleClientset()

	for _, p := range pods {
		p := p
		if _, err := client.CoreV1().Pods(p.Namespace).Create(context.Background(), &p, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	}

	tgt := validTarget()
	tgt.KillPods = -1 // all eligible
	tgt.MinHealthy = ptr(1)

	// available=3, minHealthy=1 → maxKill=2; want=-1→3 → killN=2
	killer.Kill(context.Background(), client, tgt, pods, false)

	remaining := countPods(t, client, "staging")
	if remaining != 1 {
		t.Fatalf("expected 1 pod remaining, got %d", remaining)
	}
}

func TestKill_MinHealthyFloor(t *testing.T) {
	t.Parallel()
	pods := makePods("staging", "pod-1") // only 1 pod
	client := fake.NewSimpleClientset()

	for _, p := range pods {
		p := p
		if _, err := client.CoreV1().Pods(p.Namespace).Create(context.Background(), &p, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	}

	tgt := validTarget()
	tgt.KillPods = 1
	tgt.MinHealthy = ptr(1) // floor = 1, available = 1 → maxKill = 0 → killN = 0

	killer.Kill(context.Background(), client, tgt, pods, false)

	remaining := countPods(t, client, "staging")
	if remaining != 1 {
		t.Fatalf("floor protection: expected 1 pod remaining, got %d", remaining)
	}
}

func TestKill_NoPods(t *testing.T) {
	t.Parallel()
	client := fake.NewSimpleClientset()
	tgt := validTarget()
	// Should not panic or error with empty eligible list.
	killer.Kill(context.Background(), client, tgt, nil, false)
}

func TestKill_ExplicitMinHealthyZero(t *testing.T) {
	t.Parallel()
	pods := makePods("staging", "pod-1", "pod-2")
	client := fake.NewSimpleClientset()

	for _, p := range pods {
		p := p
		if _, err := client.CoreV1().Pods(p.Namespace).Create(context.Background(), &p, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	}

	tgt := validTarget()
	tgt.KillPods = -1
	tgt.MinHealthy = ptr(0) // explicit 0 → allow killing all

	// available=2, minHealthy=0 → maxKill=2; want=2 → killN=2
	killer.Kill(context.Background(), client, tgt, pods, false)

	remaining := countPods(t, client, "staging")
	if remaining != 0 {
		t.Fatalf("explicit minHealthy=0: expected 0 pods remaining, got %d", remaining)
	}
}

// TestKill_404Swallowed verifies that a 404 (NotFound) delete error is silently
// swallowed — the pod was already gone — and does not abort remaining kills.
func TestKill_404Swallowed(t *testing.T) {
	t.Parallel()

	pods := makePods("staging", "pod-1", "pod-2")
	client := fake.NewSimpleClientset()

	// Inject a 404 for pod-1; pod-2 should still be deleted successfully.
	podGVR := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}
	client.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		da := action.(k8stesting.DeleteAction)
		if da.GetName() == "pod-1" {
			return true, nil, k8serrors.NewNotFound(podGVR.GroupResource(), "pod-1")
		}
		return false, nil, nil // fall through to default reactor
	})

	// Pre-populate only pod-2 (pod-1 is "already gone").
	p2 := pods[1]
	if _, err := client.CoreV1().Pods(p2.Namespace).Create(context.Background(), &p2, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create pod: %v", err)
	}

	tgt := validTarget()
	tgt.KillPods = 2
	tgt.MinHealthy = ptr(0)

	// Should not panic; 404 for pod-1 is swallowed; pod-2 is deleted.
	killer.Kill(context.Background(), client, tgt, pods, false)

	remaining := countPods(t, client, "staging")
	if remaining != 0 {
		t.Fatalf("404 swallow: expected 0 remaining, got %d", remaining)
	}
}

// TestKill_409Swallowed verifies that a 409 (Conflict) delete error is silently
// swallowed — concurrent deletion already in progress — and does not abort remaining kills.
func TestKill_409Swallowed(t *testing.T) {
	t.Parallel()

	pods := makePods("staging", "pod-1", "pod-2")
	client := fake.NewSimpleClientset()

	podGVR := schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}
	client.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		da := action.(k8stesting.DeleteAction)
		if da.GetName() == "pod-1" {
			return true, nil, k8serrors.NewConflict(podGVR.GroupResource(), "pod-1", nil)
		}
		return false, nil, nil
	})

	for _, p := range pods {
		p := p
		if _, err := client.CoreV1().Pods(p.Namespace).Create(context.Background(), &p, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod: %v", err)
		}
	}

	tgt := validTarget()
	tgt.KillPods = 2
	tgt.MinHealthy = ptr(0)

	// 409 for pod-1 is swallowed; pod-2 is deleted; pod-1 stays (conflict, not deleted).
	killer.Kill(context.Background(), client, tgt, pods, false)

	remaining := countPods(t, client, "staging")
	// pod-1 had a 409 (swallowed, still exists); pod-2 deleted → 1 remaining.
	if remaining != 1 {
		t.Fatalf("409 swallow: expected 1 remaining, got %d", remaining)
	}
}
