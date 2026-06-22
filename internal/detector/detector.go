// Package detector computes per-kind revision IDs and deduplicates rollout
// events within a process lifecycle via RevisionStore.
package detector

import (
	"context"
	"fmt"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/cache"
)

const (
	deployRevisionAnnotation  = "deployment.kubernetes.io/revision"
	rolloutRevisionAnnotation = "rollout.argoproj.io/revision"
)

// revisionRecord holds what we know about a resource's current revision.
type revisionRecord struct {
	revisionID string
	seeded     bool
}

// RevisionStore is an in-memory store keyed by "namespace/kind/name".
type RevisionStore struct {
	m sync.Map
}

// Get returns the stored revision ID and whether the key has been seeded.
func (s *RevisionStore) Get(key string) (revisionID string, seeded bool) {
	v, ok := s.m.Load(key)
	if !ok {
		return "", false
	}
	r := v.(revisionRecord)
	return r.revisionID, r.seeded
}

// Set stores or updates the revision record for a key.
func (s *RevisionStore) Set(key, revisionID string, seeded bool) {
	s.m.Store(key, revisionRecord{revisionID: revisionID, seeded: seeded})
}

// Detector computes revision IDs and decides whether a rollout event should
// be processed.
type Detector struct {
	store *RevisionStore
	// crInformers maps namespace -> ControllerRevision informer for DaemonSet
	// revision lookup.  One entry per namespace that has a configured DaemonSet.
	crInformers map[string]cache.SharedIndexInformer
}

// New creates a Detector backed by the provided RevisionStore.
// crInformers maps namespace to the ControllerRevision informer for that
// namespace; may be nil or empty if no DaemonSets are configured.
func New(store *RevisionStore, crInformers map[string]cache.SharedIndexInformer) *Detector {
	return &Detector{store: store, crInformers: crInformers}
}

// NewStore creates a new RevisionStore.
func NewStore() *RevisionStore { return &RevisionStore{} }

// Outcome describes what the detector decided for a given resource update.
type Outcome int

const (
	// OutcomeNoChange means the revision is the same as stored — no-op.
	OutcomeNoChange Outcome = iota
	// OutcomeSeeded means this is the first observation (startup seed) — store
	// without triggering a rollout event.
	OutcomeSeeded
	// OutcomeNewRollout means a genuinely new revision was detected — trigger
	// the rollout pipeline.
	OutcomeNewRollout
	// OutcomeTransient means the revision cannot yet be determined (e.g.
	// DaemonSet controller lag) — caller should re-enqueue with backoff.
	OutcomeTransient
)

// ProcessResult is returned by Process.
type ProcessResult struct {
	Outcome    Outcome
	PreviousID string
	CurrentID  string
}

// Process evaluates the current state of obj and returns what should happen.
// obj must be the typed object retrieved from the informer cache.
func (d *Detector) Process(_ context.Context, key, kind string, obj interface{}) (ProcessResult, error) {
	currentID, err := d.revisionID(kind, obj)
	if err != nil {
		return ProcessResult{}, err
	}

	// Transient: controller hasn't stamped yet
	if currentID == "" {
		return ProcessResult{Outcome: OutcomeTransient}, nil
	}

	prevID, seeded := d.store.Get(key)

	if !seeded {
		// First observation — seed without firing a rollout event.
		d.store.Set(key, currentID, true)
		return ProcessResult{Outcome: OutcomeSeeded, CurrentID: currentID}, nil
	}

	if currentID == prevID {
		return ProcessResult{Outcome: OutcomeNoChange, CurrentID: currentID, PreviousID: prevID}, nil
	}

	// New revision detected.
	d.store.Set(key, currentID, true)
	return ProcessResult{Outcome: OutcomeNewRollout, CurrentID: currentID, PreviousID: prevID}, nil
}

// revisionID computes the per-kind revision discriminator.
func (d *Detector) revisionID(kind string, obj interface{}) (string, error) {
	switch kind {
	case "Deployment":
		return deploymentRevision(obj)
	case "StatefulSet":
		return statefulSetRevision(obj)
	case "DaemonSet":
		return d.daemonSetRevision(obj)
	case "Rollout":
		return rolloutRevision(obj)
	default:
		return "", fmt.Errorf("unsupported kind: %s", kind)
	}
}

func deploymentRevision(obj interface{}) (string, error) {
	accessor, err := meta.Accessor(obj)
	if err != nil {
		return "", err
	}
	annotations := accessor.GetAnnotations()
	rev := annotations[deployRevisionAnnotation]
	// Empty string is valid transient state (pre-reconcile); caller handles it.
	return rev, nil
}

func statefulSetRevision(obj interface{}) (string, error) {
	ss, ok := obj.(*appsv1.StatefulSet)
	if !ok {
		return "", fmt.Errorf("expected *appsv1.StatefulSet, got %T", obj)
	}
	return ss.Status.UpdateRevision, nil
}

// daemonSetRevision finds the ControllerRevision with the highest .revision
// that is owned by this DaemonSet (by UID match).
func (d *Detector) daemonSetRevision(obj interface{}) (string, error) {
	ds, ok := obj.(*appsv1.DaemonSet)
	if !ok {
		return "", fmt.Errorf("expected *appsv1.DaemonSet, got %T", obj)
	}

	crInformer, ok := d.crInformers[ds.Namespace]
	if !ok || crInformer == nil {
		return "", fmt.Errorf("ControllerRevision informer not available for namespace %q", ds.Namespace)
	}

	// List all ControllerRevisions in the same namespace; filter by ownerRef UID.
	items, err := crInformer.GetIndexer().ByIndex(cache.NamespaceIndex, ds.Namespace)
	if err != nil {
		return "", fmt.Errorf("list ControllerRevisions: %w", err)
	}

	var highest *appsv1.ControllerRevision
	for _, item := range items {
		cr, ok := item.(*appsv1.ControllerRevision)
		if !ok {
			continue
		}
		// Filter to revisions owned by this DaemonSet.
		if !ownedBy(cr, string(ds.UID)) {
			continue
		}
		if highest == nil || cr.Revision > highest.Revision {
			highest = cr
		}
	}

	if highest == nil {
		// Controller lag — no ControllerRevisions yet.
		return "", nil
	}
	return highest.Name, nil
}

// ownedBy returns true if the object's ownerReferences contain the given UID.
func ownedBy(cr *appsv1.ControllerRevision, uid string) bool {
	for _, ref := range cr.OwnerReferences {
		if string(ref.UID) == uid {
			return true
		}
	}
	return false
}

func rolloutRevision(obj interface{}) (string, error) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return "", fmt.Errorf("expected *unstructured.Unstructured for Rollout, got %T", obj)
	}
	annotations := u.GetAnnotations()
	return annotations[rolloutRevisionAnnotation], nil
}

// SeedAll seeds the store from a pre-synced informer cache for all configured
// resources.  It reads each object from the provided lister functions and
// stores the current revision without triggering rollout events.
// Returns a list of keys that were transient (no revision yet) for informational
// purposes.
func (d *Detector) SeedAll(
	ctx context.Context,
	resources []SeedResource,
) []string {
	var transient []string
	for _, r := range resources {
		obj, err := r.getObj()
		if err != nil || obj == nil {
			// Object not found yet; seed with empty so it gets processed on first event.
			d.store.Set(r.key, "", true)
			continue
		}
		result, err := d.Process(ctx, r.key, r.kind, obj)
		if err != nil || result.Outcome == OutcomeTransient {
			d.store.Set(r.key, "", true)
			transient = append(transient, r.key)
			continue
		}
		// OutcomeSeeded was already recorded inside Process.
		_ = result
	}
	return transient
}

// SeedResource packages what SeedAll needs per resource.
type SeedResource struct {
	key    string
	kind   string
	getObj func() (interface{}, error)
}

// NewSeedResource constructs a SeedResource for use with SeedAll.
func NewSeedResource(key, kind string, getObj func() (interface{}, error)) SeedResource {
	return SeedResource{key: key, kind: kind, getObj: getObj}
}
