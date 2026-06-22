package health_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	"github.com/nice-pink/deploy-observer/internal/health"
	"github.com/nice-pink/deploy-observer/internal/testutil"
)

var tenv *testutil.Env

type fakeT struct {
	skipped  bool
	skipMsg  string
	fatal    bool
	fatalMsg string
}

func (f *fakeT) Helper() {}
func (f *fakeT) Skipf(format string, a ...interface{}) {
	f.skipped = true
	f.skipMsg = fmt.Sprintf(format, a...)
}
func (f *fakeT) Fatalf(format string, a ...interface{}) {
	f.fatal = true
	f.fatalMsg = fmt.Sprintf(format, a...)
	panic(f.fatalMsg)
}

func TestMain(m *testing.M) {
	ft := &fakeT{}
	func() {
		defer func() { recover() }()
		tenv = testutil.StartEnv(ft, testutil.RolloutCRD())
	}()
	if ft.skipped {
		fmt.Println("SKIP:", ft.skipMsg)
		os.Exit(0)
	}
	if ft.fatal {
		fmt.Println("FATAL:", ft.fatalMsg)
		os.Exit(1)
	}
	code := m.Run()
	testutil.StopEnv(tenv)
	os.Exit(code)
}

// ─── helpers ────────────────────────────────────────────────────────────────

func bg() context.Context { return context.Background() }

// nsCounter is a simple atomic counter to make unique names short.
var nsCounter int

func uniqueNS(t *testing.T) string {
	t.Helper()
	nsCounter++
	name := fmt.Sprintf("ht-%04d", nsCounter)
	_, err := tenv.Clientset.CoreV1().Namespaces().Create(bg(),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}},
		metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create ns %q: %v", name, err)
	}
	return name
}

// safeNS creates a namespace from a descriptive label, sanitised to k8s rules.
func safeNS(t *testing.T, label string) string {
	t.Helper()
	// lowercase, keep only [a-z0-9-], collapse/trim dashes, cap at 63 chars.
	s := strings.ToLower(label)
	var b strings.Builder
	prevDash := false
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			prevDash = false
		default:
			if !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
		}
	}
	name := strings.Trim(b.String(), "-")
	if len(name) > 63 {
		name = strings.Trim(name[:63], "-")
	}
	if name == "" {
		name = "ns"
	}
	_, err := tenv.Clientset.CoreV1().Namespaces().Create(bg(),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}},
		metav1.CreateOptions{})
	if err != nil {
		// Fall back to a numeric namespace if name collision.
		return uniqueNS(t)
	}
	return name
}

// ─── Deployment ──────────────────────────────────────────────────────────────

func TestHealth_Deployment(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t)

	r := int32(2)
	d, err := tenv.Clientset.AppsV1().Deployments(ns).Create(bg(), &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dep", Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: &r,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "dep"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "dep"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create deployment: %v", err)
	}

	setter := func(s appsv1.DeploymentStatus) {
		t.Helper()
		d.Status = s
		d2, err := tenv.Clientset.AppsV1().Deployments(ns).UpdateStatus(bg(), d, metav1.UpdateOptions{})
		if err != nil {
			t.Fatalf("UpdateStatus Deployment: %v", err)
		}
		d = d2
	}
	getter := func() (interface{}, error) {
		return tenv.Clientset.AppsV1().Deployments(ns).Get(bg(), "dep", metav1.GetOptions{})
	}

	t.Run("healthy → nil", func(t *testing.T) {
		// apiserver validates: replicas >= updatedReplicas, replicas >= availableReplicas,
		// readyReplicas >= availableReplicas.
		setter(appsv1.DeploymentStatus{
			ObservedGeneration:  d.Generation,
			Replicas:            r,
			ReadyReplicas:       r,
			UpdatedReplicas:     r,
			AvailableReplicas:   r,
			UnavailableReplicas: 0,
		})
		ctx, cancel := context.WithTimeout(bg(), 15*time.Second)
		defer cancel()
		if err := health.WaitHealthy(ctx, "Deployment", 15*time.Second, getter); err != nil {
			t.Fatalf("expected nil, got %v", err)
		}
	})

	t.Run("not healthy + cancel → ctx.Err()", func(t *testing.T) {
		setter(appsv1.DeploymentStatus{
			ObservedGeneration:  d.Generation,
			Replicas:            r,
			ReadyReplicas:       0,
			UpdatedReplicas:     0,
			AvailableReplicas:   0,
			UnavailableReplicas: r,
		})
		ctx, cancel := context.WithCancel(bg())
		cancel()
		err := health.WaitHealthy(ctx, "Deployment", 30*time.Second, getter)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	})
}

// ─── Deployment nil replicas (defaults to 1) ─────────────────────────────────

func TestHealth_Deployment_NilReplicas(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t)

	d, err := tenv.Clientset.AppsV1().Deployments(ns).Create(bg(), &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "dep-nil", Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			// Spec.Replicas nil → health check defaults to 1.
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "dep-nil"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "dep-nil"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create deployment: %v", err)
	}

	d.Status = appsv1.DeploymentStatus{
		ObservedGeneration:  d.Generation,
		Replicas:            1,
		ReadyReplicas:       1,
		UpdatedReplicas:     1,
		AvailableReplicas:   1,
		UnavailableReplicas: 0,
	}
	d2, err := tenv.Clientset.AppsV1().Deployments(ns).UpdateStatus(bg(), d, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}

	getter := func() (interface{}, error) {
		return tenv.Clientset.AppsV1().Deployments(ns).Get(bg(), d2.Name, metav1.GetOptions{})
	}

	ctx, cancel := context.WithTimeout(bg(), 15*time.Second)
	defer cancel()
	if err := health.WaitHealthy(ctx, "Deployment", 15*time.Second, getter); err != nil {
		t.Fatalf("nil-replicas deployment should be healthy with 1 replica: %v", err)
	}
}

// ─── StatefulSet ─────────────────────────────────────────────────────────────

func TestHealth_StatefulSet(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}

	tests := []struct {
		name      string
		replicas  *int32
		partition *int32
		// statusFn receives the Generation so tests can match ObservedGeneration.
		statusFn func(gen int64) appsv1.StatefulSetStatus
		wantOK   bool
	}{
		{
			name:      "partition=0 healthy",
			replicas:  ptr.To[int32](3),
			partition: ptr.To[int32](0),
			statusFn: func(gen int64) appsv1.StatefulSetStatus {
				return appsv1.StatefulSetStatus{
					ObservedGeneration: gen,
					Replicas:           3,
					ReadyReplicas:      3,
					UpdatedReplicas:    3, // replicas - partition = 3
					CurrentRevision:    "rev-1",
					UpdateRevision:     "rev-1",
				}
			},
			wantOK: true,
		},
		{
			name:      "partition=1 healthy",
			replicas:  ptr.To[int32](3),
			partition: ptr.To[int32](1),
			statusFn: func(gen int64) appsv1.StatefulSetStatus {
				return appsv1.StatefulSetStatus{
					ObservedGeneration: gen,
					Replicas:           3,
					ReadyReplicas:      3,
					UpdatedReplicas:    2, // replicas-partition = 2
					CurrentRevision:    "rev-1",
					UpdateRevision:     "rev-2", // differs — OK because partition>0
				}
			},
			wantOK: true,
		},
		{
			name:     "nil replicas defaults to 1",
			replicas: nil,
			statusFn: func(gen int64) appsv1.StatefulSetStatus {
				return appsv1.StatefulSetStatus{
					ObservedGeneration: gen,
					Replicas:           1,
					ReadyReplicas:      1,
					UpdatedReplicas:    1,
					CurrentRevision:    "rev-1",
					UpdateRevision:     "rev-1",
				}
			},
			wantOK: true,
		},
		{
			name:     "not healthy",
			replicas: ptr.To[int32](3),
			statusFn: func(gen int64) appsv1.StatefulSetStatus {
				return appsv1.StatefulSetStatus{
					ObservedGeneration: gen,
					Replicas:           3,
					ReadyReplicas:      3,
					UpdatedReplicas:    1, // not done yet
					CurrentRevision:    "rev-1",
					UpdateRevision:     "rev-2",
				}
			},
			wantOK: false,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			// Use safeNS with a short label derived from the sub-test name.
			ns := safeNS(t, "ss-"+tc.name)

			spec := appsv1.StatefulSetSpec{
				Replicas: tc.replicas,
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "ss"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "ss"}},
					Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}},
				},
			}
			if tc.partition != nil {
				spec.UpdateStrategy = appsv1.StatefulSetUpdateStrategy{
					RollingUpdate: &appsv1.RollingUpdateStatefulSetStrategy{
						Partition: tc.partition,
					},
				}
			}

			ss, err := tenv.Clientset.AppsV1().StatefulSets(ns).Create(bg(), &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{Name: "ss", Namespace: ns},
				Spec:       spec,
			}, metav1.CreateOptions{})
			if err != nil {
				t.Fatalf("create StatefulSet: %v", err)
			}

			ss.Status = tc.statusFn(ss.Generation)
			ss2, err := tenv.Clientset.AppsV1().StatefulSets(ns).UpdateStatus(bg(), ss, metav1.UpdateOptions{})
			if err != nil {
				t.Fatalf("UpdateStatus StatefulSet: %v", err)
			}

			getter := func() (interface{}, error) {
				return tenv.Clientset.AppsV1().StatefulSets(ns).Get(bg(), ss2.Name, metav1.GetOptions{})
			}

			if tc.wantOK {
				ctx, cancel := context.WithTimeout(bg(), 15*time.Second)
				defer cancel()
				if err := health.WaitHealthy(ctx, "StatefulSet", 15*time.Second, getter); err != nil {
					t.Fatalf("expected healthy, got %v", err)
				}
			} else {
				ctx, cancel := context.WithCancel(bg())
				cancel()
				err := health.WaitHealthy(ctx, "StatefulSet", 30*time.Second, getter)
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("want context.Canceled, got %v", err)
				}
			}
		})
	}
}

// ─── DaemonSet ───────────────────────────────────────────────────────────────

func TestHealth_DaemonSet(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t)

	ds, err := tenv.Clientset.AppsV1().DaemonSets(ns).Create(bg(), &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: "ds", Namespace: ns},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "ds"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "ds"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create DaemonSet: %v", err)
	}

	setter := func(s appsv1.DaemonSetStatus) {
		t.Helper()
		ds.Status = s
		d2, err := tenv.Clientset.AppsV1().DaemonSets(ns).UpdateStatus(bg(), ds, metav1.UpdateOptions{})
		if err != nil {
			t.Fatalf("UpdateStatus DaemonSet: %v", err)
		}
		ds = d2
	}
	getter := func() (interface{}, error) {
		return tenv.Clientset.AppsV1().DaemonSets(ns).Get(bg(), "ds", metav1.GetOptions{})
	}

	t.Run("healthy → nil", func(t *testing.T) {
		setter(appsv1.DaemonSetStatus{
			ObservedGeneration:     ds.Generation,
			DesiredNumberScheduled: 3,
			NumberReady:            3,
			UpdatedNumberScheduled: 3,
			NumberUnavailable:      0,
		})
		ctx, cancel := context.WithTimeout(bg(), 15*time.Second)
		defer cancel()
		if err := health.WaitHealthy(ctx, "DaemonSet", 15*time.Second, getter); err != nil {
			t.Fatalf("expected nil, got %v", err)
		}
	})

	t.Run("not healthy + cancel → ctx.Err()", func(t *testing.T) {
		setter(appsv1.DaemonSetStatus{
			ObservedGeneration:     ds.Generation,
			DesiredNumberScheduled: 3,
			NumberReady:            1,
			UpdatedNumberScheduled: 1,
			NumberUnavailable:      2,
		})
		ctx, cancel := context.WithCancel(bg())
		cancel()
		err := health.WaitHealthy(ctx, "DaemonSet", 30*time.Second, getter)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	})
}

// ─── Rollout ─────────────────────────────────────────────────────────────────

func TestHealth_Rollout(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t)

	baseObj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "argoproj.io/v1alpha1",
			"kind":       "Rollout",
			"metadata": map[string]interface{}{
				"name":      "rollout",
				"namespace": ns,
			},
			"spec": map[string]interface{}{},
		},
	}
	created, err := tenv.Dynamic.Resource(testutil.RolloutGVR).Namespace(ns).Create(bg(), baseObj, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create Rollout: %v", err)
	}

	setPhase := func(phase string) {
		t.Helper()
		existing, err := tenv.Dynamic.Resource(testutil.RolloutGVR).Namespace(ns).Get(bg(), created.GetName(), metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Rollout: %v", err)
		}
		if err := unstructured.SetNestedField(existing.Object, phase, "status", "phase"); err != nil {
			t.Fatalf("SetNestedField: %v", err)
		}
		_, err = tenv.Dynamic.Resource(testutil.RolloutGVR).Namespace(ns).UpdateStatus(bg(), existing, metav1.UpdateOptions{})
		if err != nil {
			t.Fatalf("UpdateStatus Rollout: %v", err)
		}
	}

	getter := func() (interface{}, error) {
		obj, err := tenv.Dynamic.Resource(testutil.RolloutGVR).Namespace(ns).Get(bg(), created.GetName(), metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		return obj, nil
	}

	t.Run("phase=Healthy → nil", func(t *testing.T) {
		setPhase("Healthy")
		ctx, cancel := context.WithTimeout(bg(), 15*time.Second)
		defer cancel()
		if err := health.WaitHealthy(ctx, "Rollout", 15*time.Second, getter); err != nil {
			t.Fatalf("expected nil, got %v", err)
		}
	})

	t.Run("phase=Progressing + cancel → ctx.Err()", func(t *testing.T) {
		setPhase("Progressing")
		ctx, cancel := context.WithCancel(bg())
		cancel()
		err := health.WaitHealthy(ctx, "Rollout", 30*time.Second, getter)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	})
}

// ─── ErrTimeout ──────────────────────────────────────────────────────────────

// TestHealth_ErrTimeout verifies that WaitHealthy returns ErrTimeout for a
// never-healthy Deployment with a timeout shorter than pollInterval (5s).
// First tick fires immediately (not healthy); the second tick would fire at ~5s
// but the 1s deadline hits first → ErrTimeout.  Accept ≤10s wall-clock.
func TestHealth_ErrTimeout(t *testing.T) {
	t.Parallel()
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t)

	r := int32(3)
	_, err := tenv.Clientset.AppsV1().Deployments(ns).Create(bg(), &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "never-healthy", Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Replicas: &r,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "nh"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "nh"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create deployment: %v", err)
	}
	// Status deliberately left with zeros (never healthy).

	getter := func() (interface{}, error) {
		return tenv.Clientset.AppsV1().Deployments(ns).Get(bg(), "never-healthy", metav1.GetOptions{})
	}

	// timeout=1s < pollInterval=5s → ErrTimeout on second timer tick (~5s).
	ctx, cancel := context.WithTimeout(bg(), 10*time.Second)
	defer cancel()
	err = health.WaitHealthy(ctx, "Deployment", 1*time.Second, getter)

	var te health.ErrTimeout
	if !errors.As(err, &te) {
		t.Fatalf("want ErrTimeout, got %T: %v", err, err)
	}
}
