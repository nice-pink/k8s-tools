// Package health implements per-kind healthy condition evaluation.
// It polls the informer cache every 5s and returns once healthy or timed out.
package health

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
)

const pollInterval = 5 * time.Second

// GetterFunc retrieves the current object from an informer cache.
// Returns (nil, nil) if the object is not found.
type GetterFunc func() (interface{}, error)

// ErrTimeout is returned when the health wait exceeds healthTimeout.
type ErrTimeout struct{ Timeout time.Duration }

func (e ErrTimeout) Error() string {
	return fmt.Sprintf("health wait timed out after %s", e.Timeout)
}

// WaitHealthy blocks until the resource is healthy, the context is cancelled,
// or the health timeout elapses.  It reads the object from getObj (informer
// cache) every 5s.
//
// Returns nil on healthy, ErrTimeout on timeout, or another error on bad kind.
func WaitHealthy(ctx context.Context, kind string, timeout time.Duration, getObj GetterFunc) error {
	deadline := time.Now().Add(timeout)
	timer := time.NewTimer(0) // fire immediately for first check
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			if time.Now().After(deadline) {
				return ErrTimeout{Timeout: timeout}
			}

			obj, err := getObj()
			if err != nil {
				// Transient cache miss — keep waiting.
				timer.Reset(pollInterval)
				continue
			}
			if obj == nil {
				timer.Reset(pollInterval)
				continue
			}

			healthy, err := isHealthy(kind, obj)
			if err != nil {
				return err
			}
			if healthy {
				return nil
			}
			timer.Reset(pollInterval)
		}
	}
}

// isHealthy dispatches to the per-kind check.
func isHealthy(kind string, obj interface{}) (bool, error) {
	switch kind {
	case "Deployment":
		return deploymentHealthy(obj)
	case "StatefulSet":
		return statefulSetHealthy(obj)
	case "DaemonSet":
		return daemonSetHealthy(obj)
	case "Rollout":
		return rolloutHealthy(obj)
	default:
		return false, fmt.Errorf("unsupported kind: %s", kind)
	}
}

// deploymentHealthy checks:
//
//	ObservedGeneration >= Generation
//	UpdatedReplicas == replicas
//	AvailableReplicas == replicas
//	UnavailableReplicas == 0
func deploymentHealthy(obj interface{}) (bool, error) {
	d, ok := obj.(*appsv1.Deployment)
	if !ok {
		return false, fmt.Errorf("expected *appsv1.Deployment, got %T", obj)
	}
	replicas := ptr.Deref(d.Spec.Replicas, 1)
	s := d.Status
	return s.ObservedGeneration >= d.Generation &&
		s.UpdatedReplicas == replicas &&
		s.AvailableReplicas == replicas &&
		s.UnavailableReplicas == 0, nil
}

// statefulSetHealthy checks:
//
//	ObservedGeneration >= Generation
//	UpdatedReplicas == replicas - partition
//	ReadyReplicas == replicas
//	partition > 0 OR CurrentRevision == UpdateRevision
func statefulSetHealthy(obj interface{}) (bool, error) {
	ss, ok := obj.(*appsv1.StatefulSet)
	if !ok {
		return false, fmt.Errorf("expected *appsv1.StatefulSet, got %T", obj)
	}
	replicas := ptr.Deref(ss.Spec.Replicas, 1)

	var partition int32
	if ss.Spec.UpdateStrategy.RollingUpdate != nil && ss.Spec.UpdateStrategy.RollingUpdate.Partition != nil {
		partition = *ss.Spec.UpdateStrategy.RollingUpdate.Partition
	}

	s := ss.Status
	revMatch := partition > 0 || s.CurrentRevision == s.UpdateRevision

	return s.ObservedGeneration >= ss.Generation &&
		s.UpdatedReplicas == replicas-partition &&
		s.ReadyReplicas == replicas &&
		revMatch, nil
}

// daemonSetHealthy checks:
//
//	ObservedGeneration >= Generation
//	NumberUnavailable == 0
//	NumberReady == DesiredNumberScheduled
//	UpdatedNumberScheduled == DesiredNumberScheduled
func daemonSetHealthy(obj interface{}) (bool, error) {
	ds, ok := obj.(*appsv1.DaemonSet)
	if !ok {
		return false, fmt.Errorf("expected *appsv1.DaemonSet, got %T", obj)
	}
	s := ds.Status
	return s.ObservedGeneration >= ds.Generation &&
		s.NumberUnavailable == 0 &&
		s.NumberReady == s.DesiredNumberScheduled &&
		s.UpdatedNumberScheduled == s.DesiredNumberScheduled, nil
}

// rolloutHealthy checks status.phase == "Healthy".
func rolloutHealthy(obj interface{}) (bool, error) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return false, fmt.Errorf("expected *unstructured.Unstructured for Rollout, got %T", obj)
	}
	phase, _, _ := unstructured.NestedString(u.Object, "status", "phase")
	return phase == "Healthy", nil
}
