package killer

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// rolloutGVR is the Argo Rollout GroupVersionResource.
var rolloutGVR = schema.GroupVersionResource{
	Group:    "argoproj.io",
	Version:  "v1alpha1",
	Resource: "rollouts",
}

// EligiblePods resolves the workload's pod selector for the given target and
// returns pods that are Running and not already terminating.
func EligiblePods(
	ctx context.Context,
	client kubernetes.Interface,
	dynClient dynamic.Interface,
	t Target,
) ([]corev1.Pod, error) {
	sel, err := resolveSelector(ctx, client, dynClient, t)
	if err != nil {
		return nil, fmt.Errorf("selector: resolve %s %s/%s: %w", t.Kind, t.Namespace, t.Name, err)
	}

	pods, err := client.CoreV1().Pods(t.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: sel,
		FieldSelector: "status.phase=Running",
	})
	if err != nil {
		return nil, fmt.Errorf("selector: list pods %s/%s: %w", t.Namespace, t.Name, err)
	}

	// Client-side filter: drop pods that are already terminating.
	eligible := pods.Items[:0]
	for _, p := range pods.Items {
		if p.DeletionTimestamp == nil {
			eligible = append(eligible, p)
		}
	}
	return eligible, nil
}

// resolveSelector returns the full label-selector string for the workload.
func resolveSelector(
	ctx context.Context,
	client kubernetes.Interface,
	dynClient dynamic.Interface,
	t Target,
) (string, error) {
	switch t.Kind {
	case "Deployment":
		return deploymentSelector(ctx, client, t.Namespace, t.Name)
	case "StatefulSet":
		return statefulSetSelector(ctx, client, t.Namespace, t.Name)
	case "Rollout":
		return rolloutSelector(ctx, dynClient, t.Namespace, t.Name)
	default:
		return "", fmt.Errorf("unsupported kind %q", t.Kind)
	}
}

func deploymentSelector(ctx context.Context, client kubernetes.Interface, ns, name string) (string, error) {
	d, err := client.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get Deployment %s/%s: %w", ns, name, err)
	}
	return SelectorString(d.Spec.Selector)
}

func statefulSetSelector(ctx context.Context, client kubernetes.Interface, ns, name string) (string, error) {
	ss, err := client.AppsV1().StatefulSets(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get StatefulSet %s/%s: %w", ns, name, err)
	}
	return SelectorString(ss.Spec.Selector)
}

func rolloutSelector(ctx context.Context, dynClient dynamic.Interface, ns, name string) (string, error) {
	u, err := dynClient.Resource(rolloutGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("get Rollout %s/%s: %w", ns, name, err)
	}
	return rolloutSelectorFromUnstructured(u)
}

// rolloutSelectorFromUnstructured extracts spec.selector from a Rollout
// unstructured object and converts it to a selector string.
// Rollout spec.selector mirrors the apps/v1 LabelSelector structure:
//
//	spec.selector.matchLabels: map[string]string
//	spec.selector.matchExpressions: []{ key, operator, values[] }
func rolloutSelectorFromUnstructured(u *unstructured.Unstructured) (string, error) {
	selectorMap, found, err := unstructured.NestedMap(u.Object, "spec", "selector")
	if err != nil {
		return "", fmt.Errorf("Rollout %s/%s: spec.selector: %w", u.GetNamespace(), u.GetName(), err)
	}
	if !found {
		return "", fmt.Errorf("Rollout %s/%s: spec.selector not found", u.GetNamespace(), u.GetName())
	}

	// Build a metav1.LabelSelector from the unstructured map.
	var sel metav1.LabelSelector

	// matchLabels
	if ml, ok := selectorMap["matchLabels"].(map[string]interface{}); ok {
		sel.MatchLabels = make(map[string]string, len(ml))
		for k, v := range ml {
			sv, ok := v.(string)
			if !ok {
				return "", fmt.Errorf("Rollout %s/%s: matchLabels[%q] is not a string", u.GetNamespace(), u.GetName(), k)
			}
			sel.MatchLabels[k] = sv
		}
	}

	// matchExpressions
	if me, ok := selectorMap["matchExpressions"].([]interface{}); ok {
		for _, item := range me {
			exprMap, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			req := metav1.LabelSelectorRequirement{}
			if key, ok := exprMap["key"].(string); ok {
				req.Key = key
			}
			if op, ok := exprMap["operator"].(string); ok {
				req.Operator = metav1.LabelSelectorOperator(op)
			}
			if vals, ok := exprMap["values"].([]interface{}); ok {
				for _, v := range vals {
					if s, ok := v.(string); ok {
						req.Values = append(req.Values, s)
					}
				}
			}
			sel.MatchExpressions = append(sel.MatchExpressions, req)
		}
	}

	return SelectorString(&sel)
}

// SelectorString converts a *metav1.LabelSelector to a string suitable for
// a ListOptions.LabelSelector field.
// It is exported for testing; callers outside this package should prefer EligiblePods.
func SelectorString(s *metav1.LabelSelector) (string, error) {
	if s == nil {
		return "", fmt.Errorf("workload has no spec.selector — cannot determine pod selector")
	}
	selector, err := metav1.LabelSelectorAsSelector(s)
	if err != nil {
		return "", fmt.Errorf("LabelSelectorAsSelector: %w", err)
	}
	// An empty/everything selector would match all pods in the namespace — reject it.
	if selector.Empty() {
		return "", fmt.Errorf("workload selector is empty — would match all pods in namespace")
	}
	return selector.String(), nil
}
