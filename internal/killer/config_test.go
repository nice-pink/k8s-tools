package killer_test

import (
	"testing"

	"github.com/nice-pink/deploy-observer/internal/iso8601"
	"github.com/nice-pink/deploy-observer/internal/killer"
)

func ptr(n int) *int { return &n }

func mustDuration(s string) iso8601.Duration {
	d, err := iso8601.Parse(s)
	if err != nil {
		panic(err)
	}
	return iso8601.Duration(d)
}

func validTarget() killer.Target {
	return killer.Target{
		Kind:        "Deployment",
		Name:        "frontend",
		Namespace:   "staging",
		KillPods:    1,
		MinHealthy:  nil,
		Interval:    mustDuration("PT10M"),
		Jitter:      mustDuration("PT1M"),
		Probability: 100,
	}
}

func TestValidate_OK(t *testing.T) {
	t.Parallel()
	rb := killer.Runbook{Targets: []killer.Target{validTarget()}}
	if err := rb.Validate("platform"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidate_EmptyTargets(t *testing.T) {
	t.Parallel()
	rb := killer.Runbook{}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for empty targets")
	}
}

func TestValidate_InvalidKind(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.Kind = "DaemonSet"
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for invalid kind DaemonSet")
	}
}

func TestValidate_EmptyName(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.Name = ""
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for empty name")
	}
}

func TestValidate_EmptyNamespace(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.Namespace = ""
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for empty namespace")
	}
}

func TestValidate_SystemNamespaceDeny(t *testing.T) {
	t.Parallel()
	for _, ns := range []string{"kube-system", "kube-public", "kube-node-lease"} {
		ns := ns
		t.Run(ns, func(t *testing.T) {
			t.Parallel()
			tgt := validTarget()
			tgt.Namespace = ns
			rb := killer.Runbook{Targets: []killer.Target{tgt}}
			if err := rb.Validate("platform"); err == nil {
				t.Fatalf("expected error for deny-listed namespace %q", ns)
			}
		})
	}
}

func TestValidate_OwnNamespaceDeny(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.Namespace = "platform"
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for own namespace")
	}
}

func TestValidate_KillPodsZero(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.KillPods = 0
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for killPods=0")
	}
}

func TestValidate_KillPodsNegativeTwo(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.KillPods = -2
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for killPods=-2")
	}
}

func TestValidate_KillPodsMinusOne(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.KillPods = -1
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err != nil {
		t.Fatalf("unexpected error for killPods=-1: %v", err)
	}
}

func TestValidate_MinHealthyNegative(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.MinHealthy = ptr(-1)
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for minHealthy=-1")
	}
}

func TestValidate_MinHealthyZeroExplicit(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.MinHealthy = ptr(0)
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err != nil {
		t.Fatalf("unexpected error for explicit minHealthy=0: %v", err)
	}
}

func TestValidate_IntervalZero(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.Interval = iso8601.Duration(0)
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for interval=0")
	}
}

func TestValidate_JitterGEInterval(t *testing.T) {
	t.Parallel()
	tgt := validTarget()
	tgt.Jitter = tgt.Interval // jitter == interval → error
	rb := killer.Runbook{Targets: []killer.Target{tgt}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for jitter >= interval")
	}
}

func TestValidate_ProbabilityOutOfRange(t *testing.T) {
	t.Parallel()
	for _, p := range []int{-1, 101} {
		p := p
		t.Run("", func(t *testing.T) {
			t.Parallel()
			tgt := validTarget()
			tgt.Probability = p
			rb := killer.Runbook{Targets: []killer.Target{tgt}}
			if err := rb.Validate("platform"); err == nil {
				t.Fatalf("expected error for probability=%d", p)
			}
		})
	}
}

func TestValidate_DuplicateKey(t *testing.T) {
	t.Parallel()
	rb := killer.Runbook{Targets: []killer.Target{validTarget(), validTarget()}}
	if err := rb.Validate("platform"); err == nil {
		t.Fatal("expected error for duplicate target key")
	}
}

func TestMinHealthyOrDefault(t *testing.T) {
	t.Parallel()

	t.Run("nil returns 1", func(t *testing.T) {
		t.Parallel()
		tgt := killer.Target{MinHealthy: nil}
		if got := tgt.MinHealthyOrDefault(); got != 1 {
			t.Fatalf("got %d; want 1", got)
		}
	})

	t.Run("explicit 0 returns 0", func(t *testing.T) {
		t.Parallel()
		tgt := killer.Target{MinHealthy: ptr(0)}
		if got := tgt.MinHealthyOrDefault(); got != 0 {
			t.Fatalf("got %d; want 0", got)
		}
	})

	t.Run("explicit 3 returns 3", func(t *testing.T) {
		t.Parallel()
		tgt := killer.Target{MinHealthy: ptr(3)}
		if got := tgt.MinHealthyOrDefault(); got != 3 {
			t.Fatalf("got %d; want 3", got)
		}
	})
}
