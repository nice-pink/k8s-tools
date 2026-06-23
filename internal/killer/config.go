// Package killer implements runbook loading, pod selection, kill bounding,
// and per-target scheduling for the pod-killer chaos tool.
package killer

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"

	"github.com/nice-pink/deploy-observer/internal/iso8601"
)

// validKinds is the set of workload kinds the killer supports.
var validKinds = map[string]bool{
	"Deployment":  true,
	"StatefulSet": true,
	"Rollout":     true,
}

// namespaceDenyList contains system namespaces that must never be targeted.
var namespaceDenyList = map[string]bool{
	"kube-system":     true,
	"kube-public":     true,
	"kube-node-lease": true,
}

const defaultMinHealthy = 1

// Runbook is the top-level runbook YAML structure.
type Runbook struct {
	Targets []Target `yaml:"targets"`
}

// Target describes a single chaos target.
type Target struct {
	Kind        string           `yaml:"kind"`
	Name        string           `yaml:"name"`
	Namespace   string           `yaml:"namespace"`
	KillPods    int              `yaml:"killPods"`
	MinHealthy  *int             `yaml:"minHealthy"` // pointer: nil → default 1; explicit 0 = allow zeroing
	Interval    iso8601.Duration `yaml:"interval"`
	Jitter      iso8601.Duration `yaml:"jitter"`
	Probability int              `yaml:"probability"`
}

// Key returns the canonical "namespace/kind/name" deduplication key.
func (t Target) Key() string { return t.Namespace + "/" + t.Kind + "/" + t.Name }

// MinHealthyOrDefault returns MinHealthy if set, otherwise 1.
func (t Target) MinHealthyOrDefault() int {
	if t.MinHealthy == nil {
		return defaultMinHealthy
	}
	return *t.MinHealthy
}

// LoadRunbook reads and validates a runbook YAML file from path.
// ownNamespace is the namespace the pod-killer process itself runs in;
// it is added to the effective deny-list at validation time.
func LoadRunbook(path, ownNamespace string) (*Runbook, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("runbook: read %q: %w", path, err)
	}
	var rb Runbook
	if err := yaml.Unmarshal(data, &rb); err != nil {
		return nil, fmt.Errorf("runbook: parse %q: %w", path, err)
	}
	if err := rb.Validate(ownNamespace); err != nil {
		return nil, err
	}
	return &rb, nil
}

// Validate checks all runbook targets according to the spec's ordered rules:
//  1. targets non-empty
//  2. per-target: kind, name/namespace, namespace deny-list, killPods, minHealthy,
//     interval>0, 0≤jitter<interval, probability
//  3. duplicate Key() check
func (rb *Runbook) Validate(ownNamespace string) error {
	if len(rb.Targets) == 0 {
		return fmt.Errorf("runbook: targets list is empty")
	}

	seen := map[string]bool{}
	for i, t := range rb.Targets {
		idx := fmt.Sprintf("target[%d] (%s)", i, t.Key())

		if !validKinds[t.Kind] {
			return fmt.Errorf("%s: kind %q is not valid (must be Deployment|StatefulSet|Rollout)", idx, t.Kind)
		}
		if t.Name == "" {
			return fmt.Errorf("%s: name is required", idx)
		}
		if t.Namespace == "" {
			return fmt.Errorf("%s: namespace is required", idx)
		}
		if namespaceDenyList[t.Namespace] {
			return fmt.Errorf("%s: namespace %q is in the system deny-list (kube-system, kube-public, kube-node-lease)", idx, t.Namespace)
		}
		if ownNamespace != "" && t.Namespace == ownNamespace {
			return fmt.Errorf("%s: namespace %q is the pod-killer's own namespace; targeting own namespace is not allowed", idx, t.Namespace)
		}

		// killPods: -1 or >= 1 (0 is rejected)
		if t.KillPods == 0 {
			return fmt.Errorf("%s: killPods 0 is not valid; use probability:0 to disable a target, or killPods:-1/>=1", idx)
		}
		if t.KillPods < -1 {
			return fmt.Errorf("%s: killPods %d is not valid; must be -1 or >= 1", idx, t.KillPods)
		}

		if t.MinHealthy != nil && *t.MinHealthy < 0 {
			return fmt.Errorf("%s: minHealthy must be >= 0", idx)
		}

		if t.Interval.D() <= 0 {
			return fmt.Errorf("%s: interval must be > 0", idx)
		}

		if t.Jitter.D() < 0 {
			return fmt.Errorf("%s: jitter must be >= 0", idx)
		}
		if t.Jitter.D() >= t.Interval.D() {
			return fmt.Errorf("%s: jitter (%s) must be < interval (%s)", idx, t.Jitter.D(), t.Interval.D())
		}

		if t.Probability < 0 || t.Probability > 100 {
			return fmt.Errorf("%s: probability %d is not valid; must be 0..100", idx, t.Probability)
		}

		key := t.Key()
		if seen[key] {
			return fmt.Errorf("runbook: duplicate target key %q", key)
		}
		seen[key] = true
	}

	return nil
}
