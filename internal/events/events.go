// Package events emits Kubernetes Events against observed objects via
// client-go's record.EventBroadcaster.
package events

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	typedv1core "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/record"
)

// Reason constants matching the spec's Kubernetes Events table.
const (
	ReasonRolloutDetected = "RolloutDetected"
	ReasonResourceHealthy = "ResourceHealthy"
	ReasonHealthTimeout   = "HealthTimeout"
	ReasonScriptSucceeded = "ScriptSucceeded"
	ReasonScriptFailed    = "ScriptFailed"
	ReasonScriptError     = "ScriptError"
)

// Emitter wraps a record.EventRecorder.
type Emitter struct {
	recorder record.EventRecorder
}

// New creates an Emitter backed by broadcaster.
func New(broadcaster record.EventBroadcaster, scheme *runtime.Scheme) *Emitter {
	recorder := broadcaster.NewRecorder(scheme, corev1.EventSource{
		Component: "deploy-observer",
	})
	return &Emitter{recorder: recorder}
}

// NewBroadcaster creates and starts an EventBroadcaster wired to the cluster.
func NewBroadcaster(client kubernetes.Interface) record.EventBroadcaster {
	broadcaster := record.NewBroadcaster()
	broadcaster.StartRecordingToSink(&typedv1core.EventSinkImpl{
		Interface: client.CoreV1().Events(""),
	})
	return broadcaster
}

// objRef builds a corev1.ObjectReference for the observed resource.
func objRef(obj runtime.Object, kind, ns, name string) *corev1.ObjectReference {
	ref := &corev1.ObjectReference{
		Kind:       kind,
		APIVersion: kindAPIVersion(kind),
		Namespace:  ns,
		Name:       name,
	}
	if obj != nil {
		if acc, err := meta.Accessor(obj); err == nil {
			ref.UID = acc.GetUID()
			ref.ResourceVersion = acc.GetResourceVersion()
		}
	}
	return ref
}

func kindAPIVersion(kind string) string {
	switch kind {
	case "Deployment", "StatefulSet", "DaemonSet":
		return "apps/v1"
	case "Rollout":
		return "argoproj.io/v1alpha1"
	}
	return ""
}

// emit sends an event against the object reference.
func (e *Emitter) emit(obj runtime.Object, kind, ns, name, eventType, reason, msg string) {
	ref := objRef(obj, kind, ns, name)
	e.recorder.Event(ref, eventType, reason, msg)
}

// RolloutDetected emits a Normal/RolloutDetected event.
func (e *Emitter) RolloutDetected(obj runtime.Object, kind, ns, name, revisionID string) {
	e.emit(obj, kind, ns, name, corev1.EventTypeNormal, ReasonRolloutDetected,
		fmt.Sprintf("New revision detected: %s", revisionID))
}

// ResourceHealthy emits a Normal/ResourceHealthy event.
func (e *Emitter) ResourceHealthy(obj runtime.Object, kind, ns, name string) {
	e.emit(obj, kind, ns, name, corev1.EventTypeNormal, ReasonResourceHealthy,
		"Resource reached healthy state")
}

// HealthTimeout emits a Warning/HealthTimeout event.
func (e *Emitter) HealthTimeout(obj runtime.Object, kind, ns, name, timeout string) {
	e.emit(obj, kind, ns, name, corev1.EventTypeWarning, ReasonHealthTimeout,
		fmt.Sprintf("Did not reach healthy state within %s", timeout))
}

// ScriptSucceeded emits a Normal/ScriptSucceeded event.
func (e *Emitter) ScriptSucceeded(obj runtime.Object, kind, ns, name string) {
	e.emit(obj, kind, ns, name, corev1.EventTypeNormal, ReasonScriptSucceeded,
		"Playbook script completed successfully")
}

// ScriptFailed emits a Warning/ScriptFailed event with a stderr tail.
func (e *Emitter) ScriptFailed(obj runtime.Object, kind, ns, name string, exitCode int, stderrTail string) {
	tail := stderrTail
	if len(tail) > 256 {
		tail = tail[len(tail)-256:]
	}
	e.emit(obj, kind, ns, name, corev1.EventTypeWarning, ReasonScriptFailed,
		fmt.Sprintf("Script exited %d: %s", exitCode, tail))
}

// ScriptError emits a Warning/ScriptError event.
func (e *Emitter) ScriptError(obj runtime.Object, kind, ns, name, reason, errMsg string) {
	e.emit(obj, kind, ns, name, corev1.EventTypeWarning, ReasonScriptError,
		fmt.Sprintf("%s: %s", reason, errMsg))
}
