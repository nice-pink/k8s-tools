package killer_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/nice-pink/deploy-observer/internal/killer"
)

// TestSelectorString_Nil verifies that a nil LabelSelector is rejected with an
// error, never returning an empty selector that would match all pods.
func TestSelectorString_Nil(t *testing.T) {
	t.Parallel()
	_, err := killer.SelectorString(nil)
	if err == nil {
		t.Fatal("expected error for nil LabelSelector, got nil")
	}
}

// TestSelectorString_Empty verifies that an empty (match-everything) LabelSelector
// is rejected with an error, never producing a blank LabelSelector string.
func TestSelectorString_Empty(t *testing.T) {
	t.Parallel()
	s := &metav1.LabelSelector{} // no matchLabels, no matchExpressions → matches all pods
	_, err := killer.SelectorString(s)
	if err == nil {
		t.Fatal("expected error for empty LabelSelector (would match all pods), got nil")
	}
}

// TestSelectorString_Valid verifies that a well-formed LabelSelector produces a
// non-empty selector string without error.
func TestSelectorString_Valid(t *testing.T) {
	t.Parallel()
	s := &metav1.LabelSelector{
		MatchLabels: map[string]string{"app": "frontend"},
	}
	sel, err := killer.SelectorString(s)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if sel == "" {
		t.Fatal("expected non-empty selector string, got empty")
	}
}
