// Package env extracts and resolves environment variables from a pod template
// container spec, honoring envFrom prefix and resolving Secret/ConfigMap refs
// via the Kubernetes API with 3-attempt exponential backoff.
package env

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes"
)

const (
	maxRetries = 3
	retryBase  = 200 * time.Millisecond
)

// Resolver resolves env vars from a pod template container.
type Resolver struct {
	client kubernetes.Interface
}

// New creates an Env Resolver backed by the given client.
func New(client kubernetes.Interface) *Resolver {
	return &Resolver{client: client}
}

// Resolve returns the environment variables for the selected container in the
// pod template of obj.  The container is identified by containerName; if empty,
// the first container is used.
//
// Resolution order (later wins):
//  1. envFrom (each source applied in order, with prefix)
//  2. env[] literals and refs
//
// Returns a slice of "KEY=VALUE" strings suitable for exec.Cmd.Env.
func (r *Resolver) Resolve(ctx context.Context, kind string, obj interface{}, containerName string) ([]string, error) {
	container, ns, err := pickContainer(kind, obj, containerName)
	if err != nil {
		return nil, err
	}

	result := map[string]string{}

	// 1. envFrom (prefix-honored)
	for _, src := range container.EnvFrom {
		if err := r.applyEnvFrom(ctx, ns, src, result); err != nil {
			return nil, err
		}
	}

	// 2. env[] (overrides envFrom)
	for _, e := range container.Env {
		val, err := r.resolveEnvVar(ctx, ns, e)
		if err != nil {
			return nil, err
		}
		result[e.Name] = val
	}

	// Convert to "KEY=VALUE" slice.
	out := make([]string, 0, len(result))
	for k, v := range result {
		out = append(out, k+"="+v)
	}
	return out, nil
}

// pickContainer returns the target container and resource namespace.
func pickContainer(kind string, obj interface{}, containerName string) (*corev1.Container, string, error) {
	var containers []corev1.Container
	var ns string

	switch kind {
	case "Deployment":
		d, ok := obj.(*appsv1.Deployment)
		if !ok {
			return nil, "", fmt.Errorf("expected *appsv1.Deployment, got %T", obj)
		}
		containers = d.Spec.Template.Spec.Containers
		ns = d.Namespace
	case "StatefulSet":
		ss, ok := obj.(*appsv1.StatefulSet)
		if !ok {
			return nil, "", fmt.Errorf("expected *appsv1.StatefulSet, got %T", obj)
		}
		containers = ss.Spec.Template.Spec.Containers
		ns = ss.Namespace
	case "DaemonSet":
		ds, ok := obj.(*appsv1.DaemonSet)
		if !ok {
			return nil, "", fmt.Errorf("expected *appsv1.DaemonSet, got %T", obj)
		}
		containers = ds.Spec.Template.Spec.Containers
		ns = ds.Namespace
	case "Rollout":
		u, ok := obj.(*unstructured.Unstructured)
		if !ok {
			return nil, "", fmt.Errorf("expected *unstructured.Unstructured for Rollout, got %T", obj)
		}
		ns = u.GetNamespace()
		c, err := unstructuredContainers(u)
		if err != nil {
			return nil, "", err
		}
		containers = c
	default:
		return nil, "", fmt.Errorf("unsupported kind: %s", kind)
	}

	if len(containers) == 0 {
		return nil, "", fmt.Errorf("pod template has no containers")
	}

	if containerName == "" {
		return &containers[0], ns, nil
	}
	for i := range containers {
		if containers[i].Name == containerName {
			return &containers[i], ns, nil
		}
	}
	return nil, "", fmt.Errorf("container %q not found in pod template", containerName)
}

// applyEnvFrom merges all keys from a ConfigMap or Secret into result,
// applying the prefix from the envFrom source.
func (r *Resolver) applyEnvFrom(ctx context.Context, ns string, src corev1.EnvFromSource, result map[string]string) error {
	prefix := src.Prefix
	if src.ConfigMapRef != nil {
		cm, err := r.getConfigMapWithRetry(ctx, ns, src.ConfigMapRef.Name)
		if err != nil {
			if src.ConfigMapRef.Optional != nil && *src.ConfigMapRef.Optional {
				return nil
			}
			return fmt.Errorf("envFrom configMapRef %q: %w", src.ConfigMapRef.Name, err)
		}
		for k, v := range cm.Data {
			result[prefix+k] = v
		}
	}
	if src.SecretRef != nil {
		sec, err := r.getSecretWithRetry(ctx, ns, src.SecretRef.Name)
		if err != nil {
			if src.SecretRef.Optional != nil && *src.SecretRef.Optional {
				return nil
			}
			return fmt.Errorf("envFrom secretRef %q: %w", src.SecretRef.Name, err)
		}
		for k, v := range sec.Data {
			result[prefix+k] = string(v)
		}
	}
	return nil
}

// resolveEnvVar resolves a single env entry to its string value.
func (r *Resolver) resolveEnvVar(ctx context.Context, ns string, e corev1.EnvVar) (string, error) {
	if e.Value != "" || e.ValueFrom == nil {
		return e.Value, nil
	}
	vf := e.ValueFrom
	switch {
	case vf.SecretKeyRef != nil:
		sec, err := r.getSecretWithRetry(ctx, ns, vf.SecretKeyRef.Name)
		if err != nil {
			if vf.SecretKeyRef.Optional != nil && *vf.SecretKeyRef.Optional {
				return "", nil
			}
			return "", fmt.Errorf("secretKeyRef %q/%q: %w", vf.SecretKeyRef.Name, vf.SecretKeyRef.Key, err)
		}
		val, ok := sec.Data[vf.SecretKeyRef.Key]
		if !ok {
			if vf.SecretKeyRef.Optional != nil && *vf.SecretKeyRef.Optional {
				return "", nil
			}
			return "", fmt.Errorf("secretKeyRef %q: key %q not found", vf.SecretKeyRef.Name, vf.SecretKeyRef.Key)
		}
		return string(val), nil

	case vf.ConfigMapKeyRef != nil:
		cm, err := r.getConfigMapWithRetry(ctx, ns, vf.ConfigMapKeyRef.Name)
		if err != nil {
			if vf.ConfigMapKeyRef.Optional != nil && *vf.ConfigMapKeyRef.Optional {
				return "", nil
			}
			return "", fmt.Errorf("configMapKeyRef %q/%q: %w", vf.ConfigMapKeyRef.Name, vf.ConfigMapKeyRef.Key, err)
		}
		val, ok := cm.Data[vf.ConfigMapKeyRef.Key]
		if !ok {
			if vf.ConfigMapKeyRef.Optional != nil && *vf.ConfigMapKeyRef.Optional {
				return "", nil
			}
			return "", fmt.Errorf("configMapKeyRef %q: key %q not found", vf.ConfigMapKeyRef.Name, vf.ConfigMapKeyRef.Key)
		}
		return val, nil

	case vf.FieldRef != nil:
		// Downward API field refs cannot be resolved from template — return empty.
		return "", nil

	case vf.ResourceFieldRef != nil:
		// Resource field refs cannot be resolved from template — return empty.
		return "", nil
	}
	return "", nil
}

// getSecretWithRetry fetches a Secret with up to maxRetries attempts.
func (r *Resolver) getSecretWithRetry(ctx context.Context, ns, name string) (*corev1.Secret, error) {
	var last error
	for i := 0; i < maxRetries; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(retryBase * time.Duration(1<<(i-1))):
			}
		}
		sec, err := r.client.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
		if err == nil {
			return sec, nil
		}
		last = err
	}
	return nil, fmt.Errorf("after %d attempts: %w", maxRetries, last)
}

// getConfigMapWithRetry fetches a ConfigMap with up to maxRetries attempts.
func (r *Resolver) getConfigMapWithRetry(ctx context.Context, ns, name string) (*corev1.ConfigMap, error) {
	var last error
	for i := 0; i < maxRetries; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(retryBase * time.Duration(1<<(i-1))):
			}
		}
		cm, err := r.client.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
		if err == nil {
			return cm, nil
		}
		last = err
	}
	return nil, fmt.Errorf("after %d attempts: %w", maxRetries, last)
}

// unstructuredContainers extracts containers from an Argo Rollout's pod template.
func unstructuredContainers(u *unstructured.Unstructured) ([]corev1.Container, error) {
	rawContainers, found, err := unstructured.NestedSlice(u.Object, "spec", "template", "spec", "containers")
	if err != nil || !found {
		return nil, fmt.Errorf("Rollout: spec.template.spec.containers not found")
	}

	containers := make([]corev1.Container, 0, len(rawContainers))
	for _, rc := range rawContainers {
		m, ok := rc.(map[string]interface{})
		if !ok {
			continue
		}
		name, _, _ := unstructured.NestedString(m, "name")
		c := corev1.Container{Name: name}

		// env[]
		rawEnv, _, _ := unstructured.NestedSlice(m, "env")
		for _, re := range rawEnv {
			em, ok := re.(map[string]interface{})
			if !ok {
				continue
			}
			envVar := corev1.EnvVar{}
			envVar.Name, _, _ = unstructured.NestedString(em, "name")
			envVar.Value, _, _ = unstructured.NestedString(em, "value")
			c.Env = append(c.Env, envVar)
		}

		// envFrom[]
		rawEnvFrom, _, _ := unstructured.NestedSlice(m, "envFrom")
		for _, ref := range rawEnvFrom {
			efm, ok := ref.(map[string]interface{})
			if !ok {
				continue
			}
			ef := corev1.EnvFromSource{}
			ef.Prefix, _, _ = unstructured.NestedString(efm, "prefix")

			if cmRef, found, _ := unstructured.NestedMap(efm, "configMapRef"); found {
				cmName, _, _ := unstructured.NestedString(cmRef, "name")
				ef.ConfigMapRef = &corev1.ConfigMapEnvSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: cmName},
				}
			}
			if secRef, found, _ := unstructured.NestedMap(efm, "secretRef"); found {
				secName, _, _ := unstructured.NestedString(secRef, "name")
				ef.SecretRef = &corev1.SecretEnvSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: secName},
				}
			}
			c.EnvFrom = append(c.EnvFrom, ef)
		}
		containers = append(containers, c)
	}
	return containers, nil
}
