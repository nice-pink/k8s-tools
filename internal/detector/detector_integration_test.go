package detector_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"

	"github.com/nice-pink/deploy-observer/internal/detector"
	"github.com/nice-pink/deploy-observer/internal/testutil"
)

// tenv is shared across the whole package.
var tenv *testutil.Env

// fakeT satisfies the minimal interface testutil.StartEnv needs from *testing.T.
type fakeT struct {
	skipped  bool
	skipMsg  string
	fatal    bool
	fatalMsg string
}

func (f *fakeT) Helper()                  {}
func (f *fakeT) Skip(args ...interface{}) { f.skipped = true; f.skipMsg = fmt.Sprint(args...) }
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
		defer func() { recover() }() // catch Fatalf panic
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

func deadline(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return c
}

// uniqueNS returns a unique namespace name (test-scoped) and creates it.
func uniqueNS(t *testing.T, suffix string) string {
	t.Helper()
	name := sanitise("test-" + t.Name() + suffix)
	if len(name) > 63 {
		name = name[:63]
	}
	_, err := tenv.Clientset.CoreV1().Namespaces().Create(
		context.Background(),
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}},
		metav1.CreateOptions{},
	)
	if err != nil {
		t.Fatalf("create namespace %q: %v", name, err)
	}
	return name
}

func sanitise(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-':
			out = append(out, c)
		case c >= 'A' && c <= 'Z':
			out = append(out, c+32)
		default:
			out = append(out, '-')
		}
	}
	// Trim trailing dashes.
	for len(out) > 0 && out[len(out)-1] == '-' {
		out = out[:len(out)-1]
	}
	return string(out)
}

// crInformerForNS builds and starts a ControllerRevision informer scoped to ns.
func crInformerForNS(t *testing.T, c context.Context, ns string) cache.SharedIndexInformer {
	t.Helper()
	factory := informers.NewSharedInformerFactoryWithOptions(
		tenv.Clientset,
		0,
		informers.WithNamespace(ns),
	)
	inf := factory.Apps().V1().ControllerRevisions().Informer()
	factory.Start(c.Done())
	if !cache.WaitForCacheSync(c.Done(), inf.HasSynced) {
		t.Fatal("ControllerRevision informer did not sync")
	}
	return inf
}

func waitInCache(t *testing.T, inf cache.SharedIndexInformer, ns, name string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, exists, _ := inf.GetIndexer().GetByKey(ns + "/" + name)
		if exists {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s/%s not in cache after 5s", ns, name)
}

func setDeployAnnotation(t *testing.T, c context.Context, ns, name, key, value string) *appsv1.Deployment {
	t.Helper()
	d, err := tenv.Clientset.AppsV1().Deployments(ns).Get(c, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get deployment: %v", err)
	}
	if d.Annotations == nil {
		d.Annotations = map[string]string{}
	}
	d.Annotations[key] = value
	updated, err := tenv.Clientset.AppsV1().Deployments(ns).Update(c, d, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("update deployment annotations: %v", err)
	}
	return updated
}

func makeCR(t *testing.T, c context.Context, ns, name string, revision int64, ownerUID types.UID) *appsv1.ControllerRevision {
	t.Helper()
	isController := true
	// apiserver requires data to be non-empty; use a minimal valid RawExtension.
	cr, err := tenv.Clientset.AppsV1().ControllerRevisions(ns).Create(c, &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "DaemonSet",
					Name:       "myds",
					UID:        ownerUID,
					Controller: &isController,
				},
			},
		},
		Revision: revision,
		Data:     runtime.RawExtension{Raw: []byte(`{}`)},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create ControllerRevision %q: %v", name, err)
	}
	return cr
}

// ─── Deployment ─────────────────────────────────────────────────────────────

func TestDetector_Deployment(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t, "")
	c := deadline(t)

	_, err := tenv.Clientset.AppsV1().Deployments(ns).Create(c, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "myapp", Namespace: ns},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "myapp"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "myapp"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create deployment: %v", err)
	}

	store := detector.NewStore()
	det := detector.New(store, nil)
	key := ns + "/Deployment/myapp"

	t.Run("no annotation → OutcomeTransient", func(t *testing.T) {
		dep, err := tenv.Clientset.AppsV1().Deployments(ns).Get(c, "myapp", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := det.Process(c, key, "Deployment", dep)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeTransient {
			t.Fatalf("want OutcomeTransient, got %v", res.Outcome)
		}
	})

	t.Run("revision 1 → OutcomeSeeded", func(t *testing.T) {
		dep := setDeployAnnotation(t, c, ns, "myapp", "deployment.kubernetes.io/revision", "1")
		res, err := det.Process(c, key, "Deployment", dep)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeSeeded {
			t.Fatalf("want OutcomeSeeded, got %v", res.Outcome)
		}
		if res.CurrentID != "1" {
			t.Fatalf("want CurrentID=1, got %q", res.CurrentID)
		}
	})

	t.Run("revision 2 → OutcomeNewRollout", func(t *testing.T) {
		dep := setDeployAnnotation(t, c, ns, "myapp", "deployment.kubernetes.io/revision", "2")
		res, err := det.Process(c, key, "Deployment", dep)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeNewRollout {
			t.Fatalf("want OutcomeNewRollout, got %v", res.Outcome)
		}
		if res.PreviousID != "1" || res.CurrentID != "2" {
			t.Fatalf("want PreviousID=1 CurrentID=2, got %q/%q", res.PreviousID, res.CurrentID)
		}
	})

	t.Run("same revision 2 → OutcomeNoChange", func(t *testing.T) {
		dep, err := tenv.Clientset.AppsV1().Deployments(ns).Get(c, "myapp", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := det.Process(c, key, "Deployment", dep)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeNoChange {
			t.Fatalf("want OutcomeNoChange, got %v", res.Outcome)
		}
	})
}

// ─── StatefulSet ─────────────────────────────────────────────────────────────

func TestDetector_StatefulSet(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t, "")
	c := deadline(t)

	ss, err := tenv.Clientset.AppsV1().StatefulSets(ns).Create(c, &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "myss", Namespace: ns},
		Spec: appsv1.StatefulSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "myss"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "myss"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create statefulset: %v", err)
	}

	store := detector.NewStore()
	det := detector.New(store, nil)
	key := ns + "/StatefulSet/myss"

	setUpdateRevision := func(rev string) *appsv1.StatefulSet {
		t.Helper()
		ss.Status.UpdateRevision = rev
		updated, err := tenv.Clientset.AppsV1().StatefulSets(ns).UpdateStatus(c, ss, metav1.UpdateOptions{})
		if err != nil {
			t.Fatalf("UpdateStatus StatefulSet: %v", err)
		}
		ss = updated
		return updated
	}

	t.Run("UpdateRevision rev-1 → OutcomeSeeded", func(t *testing.T) {
		obj := setUpdateRevision("rev-1")
		res, err := det.Process(c, key, "StatefulSet", obj)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeSeeded {
			t.Fatalf("want OutcomeSeeded, got %v", res.Outcome)
		}
		if res.CurrentID != "rev-1" {
			t.Fatalf("want CurrentID=rev-1, got %q", res.CurrentID)
		}
	})

	t.Run("UpdateRevision rev-2 → OutcomeNewRollout", func(t *testing.T) {
		obj := setUpdateRevision("rev-2")
		res, err := det.Process(c, key, "StatefulSet", obj)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeNewRollout {
			t.Fatalf("want OutcomeNewRollout, got %v", res.Outcome)
		}
		if res.PreviousID != "rev-1" || res.CurrentID != "rev-2" {
			t.Fatalf("want prev=rev-1 cur=rev-2, got %q/%q", res.PreviousID, res.CurrentID)
		}
	})

	t.Run("same rev-2 → OutcomeNoChange", func(t *testing.T) {
		obj, err := tenv.Clientset.AppsV1().StatefulSets(ns).Get(c, "myss", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := det.Process(c, key, "StatefulSet", obj)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeNoChange {
			t.Fatalf("want OutcomeNoChange, got %v", res.Outcome)
		}
	})
}

// ─── DaemonSet ───────────────────────────────────────────────────────────────

func TestDetector_DaemonSet(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t, "")
	c := deadline(t)

	ds, err := tenv.Clientset.AppsV1().DaemonSets(ns).Create(c, &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{Name: "myds", Namespace: ns},
		Spec: appsv1.DaemonSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "myds"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "myds"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "nginx"}}},
			},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create daemonset: %v", err)
	}
	dsUID := ds.UID

	inf := crInformerForNS(t, c, ns)
	crInformers := map[string]cache.SharedIndexInformer{ns: inf}

	// store1/det1 is used for the transient + isolation tests.
	store1 := detector.NewStore()
	det1 := detector.New(store1, crInformers)
	key := ns + "/DaemonSet/myds"

	t.Run("no ControllerRevision → OutcomeTransient", func(t *testing.T) {
		res, err := det1.Process(c, key, "DaemonSet", ds)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeTransient {
			t.Fatalf("want OutcomeTransient, got %v", res.Outcome)
		}
	})

	// Create CRs with revisions 1 and 2, both owned by the DaemonSet.
	cr1 := makeCR(t, c, ns, "myds-cr-1", 1, dsUID)
	cr2 := makeCR(t, c, ns, "myds-cr-2", 2, dsUID)
	_ = cr1
	waitInCache(t, inf, ns, cr2.Name)

	// fresh store so Seeded is tested cleanly.
	store2 := detector.NewStore()
	det2 := detector.New(store2, crInformers)

	t.Run("two CRs (rev1+rev2) → OutcomeSeeded with highest", func(t *testing.T) {
		res, err := det2.Process(c, key, "DaemonSet", ds)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeSeeded {
			t.Fatalf("want OutcomeSeeded, got %v (currentID=%q)", res.Outcome, res.CurrentID)
		}
		if res.CurrentID != cr2.Name {
			t.Fatalf("want CurrentID=%q (highest revision), got %q", cr2.Name, res.CurrentID)
		}
	})

	// Add revision 3.
	cr3 := makeCR(t, c, ns, "myds-cr-3", 3, dsUID)
	waitInCache(t, inf, ns, cr3.Name)

	t.Run("revision 3 added → OutcomeNewRollout", func(t *testing.T) {
		res, err := det2.Process(c, key, "DaemonSet", ds)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeNewRollout {
			t.Fatalf("want OutcomeNewRollout, got %v", res.Outcome)
		}
		if res.CurrentID != cr3.Name {
			t.Fatalf("want CurrentID=%q, got %q", cr3.Name, res.CurrentID)
		}
		if res.PreviousID != cr2.Name {
			t.Fatalf("want PreviousID=%q, got %q", cr2.Name, res.PreviousID)
		}
	})

	t.Run("unrelated CR in same namespace is excluded", func(t *testing.T) {
		// A CR owned by a completely different UID.
		otherUID := types.UID("00000000-0000-0000-0000-ffffffffffff")
		isController := true
		otherCR, err := tenv.Clientset.AppsV1().ControllerRevisions(ns).Create(c, &appsv1.ControllerRevision{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "other-cr-999",
				Namespace: ns,
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "other", UID: otherUID, Controller: &isController},
				},
			},
			Revision: 999,
			Data:     runtime.RawExtension{Raw: []byte(`{}`)},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("create other CR: %v", err)
		}
		waitInCache(t, inf, ns, otherCR.Name)

		// det2 has already seeded rev-3; re-processing must return NoChange.
		res, err := det2.Process(c, key, "DaemonSet", ds)
		if err != nil {
			t.Fatalf("Process after unrelated CR: %v", err)
		}
		if res.Outcome != detector.OutcomeNoChange {
			t.Fatalf("unrelated CR must not change outcome: got %v (currentID=%q)", res.Outcome, res.CurrentID)
		}
		if res.CurrentID != cr3.Name {
			t.Fatalf("currentID must still be %q, got %q", cr3.Name, res.CurrentID)
		}
	})
}

// ─── DaemonSet multi-namespace ───────────────────────────────────────────────

func TestDetector_DaemonSet_MultiNamespace(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	c := deadline(t)

	ns1 := uniqueNS(t, "a")
	ns2 := uniqueNS(t, "b")

	createDS := func(ns string) *appsv1.DaemonSet {
		ds, err := tenv.Clientset.AppsV1().DaemonSets(ns).Create(c, &appsv1.DaemonSet{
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
			t.Fatalf("create DS in %q: %v", ns, err)
		}
		return ds
	}

	ds1 := createDS(ns1)
	ds2 := createDS(ns2)

	inf1 := crInformerForNS(t, c, ns1)
	inf2 := crInformerForNS(t, c, ns2)
	crInformers := map[string]cache.SharedIndexInformer{
		ns1: inf1,
		ns2: inf2,
	}

	createCR := func(ns, crName string, revision int64, ownerUID types.UID, dsName string) *appsv1.ControllerRevision {
		isController := true
		cr, err := tenv.Clientset.AppsV1().ControllerRevisions(ns).Create(c, &appsv1.ControllerRevision{
			ObjectMeta: metav1.ObjectMeta{
				Name:      crName,
				Namespace: ns,
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "apps/v1",
						Kind:       "DaemonSet",
						Name:       dsName,
						UID:        ownerUID,
						Controller: &isController,
					},
				},
			},
			Revision: revision,
			Data:     runtime.RawExtension{Raw: []byte(`{}`)},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatalf("create CR %q in %q: %v", crName, ns, err)
		}
		return cr
	}

	cr1 := createCR(ns1, "ds-cr-1", 1, ds1.UID, "ds")
	cr2 := createCR(ns2, "ds-cr-2", 1, ds2.UID, "ds")
	waitInCache(t, inf1, ns1, cr1.Name)
	waitInCache(t, inf2, ns2, cr2.Name)

	store := detector.NewStore()
	det := detector.New(store, crInformers)
	key1 := ns1 + "/DaemonSet/ds"
	key2 := ns2 + "/DaemonSet/ds"

	res1, err := det.Process(c, key1, "DaemonSet", ds1)
	if err != nil {
		t.Fatalf("Process ns1: %v", err)
	}
	res2, err := det.Process(c, key2, "DaemonSet", ds2)
	if err != nil {
		t.Fatalf("Process ns2: %v", err)
	}

	if res1.Outcome != detector.OutcomeSeeded {
		t.Errorf("ns1: want OutcomeSeeded, got %v", res1.Outcome)
	}
	if res1.CurrentID != cr1.Name {
		t.Errorf("ns1: want currentID=%q, got %q", cr1.Name, res1.CurrentID)
	}
	if res2.Outcome != detector.OutcomeSeeded {
		t.Errorf("ns2: want OutcomeSeeded, got %v", res2.Outcome)
	}
	if res2.CurrentID != cr2.Name {
		t.Errorf("ns2: want currentID=%q, got %q", cr2.Name, res2.CurrentID)
	}
}

// ─── Rollout ─────────────────────────────────────────────────────────────────

func TestDetector_Rollout(t *testing.T) {
	if tenv == nil {
		t.Skip("envtest not available")
	}
	ns := uniqueNS(t, "")
	c := deadline(t)

	store := detector.NewStore()
	det := detector.New(store, nil)
	key := ns + "/Rollout/myrollout"

	makeObj := func(rev string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "argoproj.io/v1alpha1",
				"kind":       "Rollout",
				"metadata": map[string]interface{}{
					"name":      "myrollout",
					"namespace": ns,
					"annotations": map[string]interface{}{
						"rollout.argoproj.io/revision": rev,
					},
				},
				"spec": map[string]interface{}{},
			},
		}
	}

	created, err := tenv.Dynamic.Resource(testutil.RolloutGVR).Namespace(ns).Create(c, makeObj("1"), metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create Rollout: %v", err)
	}

	t.Run("revision 1 → OutcomeSeeded", func(t *testing.T) {
		res, err := det.Process(c, key, "Rollout", created)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeSeeded {
			t.Fatalf("want OutcomeSeeded, got %v", res.Outcome)
		}
		if res.CurrentID != "1" {
			t.Fatalf("want CurrentID=1, got %q", res.CurrentID)
		}
	})

	t.Run("revision 2 → OutcomeNewRollout", func(t *testing.T) {
		existing, err := tenv.Dynamic.Resource(testutil.RolloutGVR).Namespace(ns).Get(c, "myrollout", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Rollout: %v", err)
		}
		anns := existing.GetAnnotations()
		if anns == nil {
			anns = map[string]string{}
		}
		anns["rollout.argoproj.io/revision"] = "2"
		existing.SetAnnotations(anns)
		updated, err := tenv.Dynamic.Resource(testutil.RolloutGVR).Namespace(ns).Update(c, existing, metav1.UpdateOptions{})
		if err != nil {
			t.Fatalf("update Rollout: %v", err)
		}
		res, err := det.Process(c, key, "Rollout", updated)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if res.Outcome != detector.OutcomeNewRollout {
			t.Fatalf("want OutcomeNewRollout, got %v", res.Outcome)
		}
		if res.PreviousID != "1" || res.CurrentID != "2" {
			t.Fatalf("want prev=1 cur=2, got %q/%q", res.PreviousID, res.CurrentID)
		}
	})
}
