// Package kube provides a shared Kubernetes client constructor used by both
// cmd/deploy-observer and cmd/pod-killer.
package kube

import (
	"fmt"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// NewClients builds a typed and a dynamic Kubernetes client from kubeconfig.
// When kubeconfig is empty the function attempts in-cluster configuration, then
// falls back to the user's default kubeconfig (~/.kube/config) for local use.
func NewClients(kubeconfig string) (kubernetes.Interface, dynamic.Interface, error) {
	restCfg, err := buildRestConfig(kubeconfig)
	if err != nil {
		return nil, nil, fmt.Errorf("kube: build rest config: %w", err)
	}

	typed, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("kube: build typed client: %w", err)
	}

	dyn, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("kube: build dynamic client: %w", err)
	}

	return typed, dyn, nil
}

func buildRestConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	cfg, err := rest.InClusterConfig()
	if err == nil {
		return cfg, nil
	}
	// Fall back to default kubeconfig for local development.
	return clientcmd.BuildConfigFromFlags("", clientcmd.RecommendedHomeFile)
}
