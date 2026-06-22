// Package watcher creates one SharedIndexInformer per (kind, namespace) pair
// and a dynamic informer for Argo Rollouts.  Handlers only enqueue the resource
// key; no logic runs in handlers.
package watcher

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"github.com/nice-pink/deploy-observer/internal/config"
	ilog "github.com/nice-pink/deploy-observer/internal/log"
	"github.com/nice-pink/deploy-observer/internal/metrics"
)

var rolloutGVR = schema.GroupVersionResource{
	Group:    "argoproj.io",
	Version:  "v1alpha1",
	Resource: "rollouts",
}

// Watcher holds all informers and the work queue.
type Watcher struct {
	queue          workqueue.RateLimitingInterface
	namedInformers []namedInformer

	// factories that need Start(stopCh) called.
	appsFactories []informers.SharedInformerFactory
	dynFactories  []dynamicinformer.DynamicSharedInformerFactory

	// CRInformers maps namespace -> ControllerRevision informer for DaemonSet revision lookup.
	// One entry per namespace that has at least one configured DaemonSet.
	CRInformers map[string]cache.SharedIndexInformer

	// ObjectGetters maps "namespace/kind/name" -> function that retrieves the
	// current object from the appropriate informer cache.
	ObjectGetters map[string]func() (interface{}, error)
}

type namedInformer struct {
	kind      string
	namespace string
	informer  cache.SharedIndexInformer
}

// New builds all informers for the configured resources.
// resyncPeriod is 0 per spec (no resync).
func New(
	client kubernetes.Interface,
	dynClient dynamic.Interface,
	resources []config.ResourceConfig,
	queue workqueue.RateLimitingInterface,
) (*Watcher, error) {
	w := &Watcher{
		queue:         queue,
		ObjectGetters: make(map[string]func() (interface{}, error)),
		CRInformers:   make(map[string]cache.SharedIndexInformer),
	}

	type kindNS struct{ kind, ns string }
	seen := map[kindNS]cache.SharedIndexInformer{}

	appsFactoryByNS := map[string]informers.SharedInformerFactory{}
	dynFactoryByNS := map[string]dynamicinformer.DynamicSharedInformerFactory{}

	daemonSetNamespaces := map[string]bool{}

	for _, r := range resources {
		kns := kindNS{r.Kind, r.Namespace}
		if _, exists := seen[kns]; exists {
			continue
		}

		var inf cache.SharedIndexInformer
		switch r.Kind {
		case "Deployment", "StatefulSet", "DaemonSet":
			factory, ok := appsFactoryByNS[r.Namespace]
			if !ok {
				factory = informers.NewSharedInformerFactoryWithOptions(
					client,
					0,
					informers.WithNamespace(r.Namespace),
				)
				appsFactoryByNS[r.Namespace] = factory
				w.appsFactories = append(w.appsFactories, factory)
			}
			switch r.Kind {
			case "Deployment":
				inf = factory.Apps().V1().Deployments().Informer()
			case "StatefulSet":
				inf = factory.Apps().V1().StatefulSets().Informer()
			case "DaemonSet":
				inf = factory.Apps().V1().DaemonSets().Informer()
				daemonSetNamespaces[r.Namespace] = true
			}
		case "Rollout":
			dynFactory, ok := dynFactoryByNS[r.Namespace]
			if !ok {
				dynFactory = dynamicinformer.NewFilteredDynamicSharedInformerFactory(
					dynClient,
					0,
					r.Namespace,
					nil,
				)
				dynFactoryByNS[r.Namespace] = dynFactory
				w.dynFactories = append(w.dynFactories, dynFactory)
			}
			inf = dynFactory.ForResource(rolloutGVR).Informer()
		default:
			return nil, fmt.Errorf("unsupported kind: %s", r.Kind)
		}

		seen[kns] = inf
		w.namedInformers = append(w.namedInformers, namedInformer{
			kind:      r.Kind,
			namespace: r.Namespace,
			informer:  inf,
		})
	}

	// Register per-resource event handlers and object getters.
	for _, r := range resources {
		kns := kindNS{r.Kind, r.Namespace}
		inf := seen[kns]
		key := r.Key()

		addHandler(inf, r.Kind, r.Namespace, r.Name, key, queue)
		w.ObjectGetters[key] = objectGetterFor(inf, r.Kind, r.Namespace, r.Name)
	}

	// ControllerRevision informers for DaemonSet namespaces — one per namespace.
	for ns := range daemonSetNamespaces {
		factory := appsFactoryByNS[ns]
		crInf := factory.Apps().V1().ControllerRevisions().Informer()
		w.namedInformers = append(w.namedInformers, namedInformer{
			kind:      "ControllerRevision",
			namespace: ns,
			informer:  crInf,
		})
		w.CRInformers[ns] = crInf
	}

	// Initialize informer_synced gauge to 0.
	for _, ni := range w.namedInformers {
		if ni.kind == "ControllerRevision" {
			continue
		}
		metrics.InformerSynced.WithLabelValues(ni.kind, ni.namespace).Set(0)
	}

	return w, nil
}

// Start starts all informer factories using the provided stop channel.
func (w *Watcher) Start(stopCh <-chan struct{}) {
	for _, f := range w.appsFactories {
		f.Start(stopCh)
	}
	for _, f := range w.dynFactories {
		f.Start(stopCh)
	}
}

// WaitForCacheSync blocks until all informer caches are synced.
func (w *Watcher) WaitForCacheSync(stopCh <-chan struct{}) bool {
	hasSyncedFns := make([]cache.InformerSynced, len(w.namedInformers))
	for i, ni := range w.namedInformers {
		hasSyncedFns[i] = ni.informer.HasSynced
	}
	if !cache.WaitForCacheSync(stopCh, hasSyncedFns...) {
		return false
	}
	for _, ni := range w.namedInformers {
		if ni.kind == "ControllerRevision" {
			continue
		}
		metrics.InformerSynced.WithLabelValues(ni.kind, ni.namespace).Set(1)
		ilog.Info("informer_synced", map[string]any{"kind": ni.kind, "namespace": ni.namespace})
	}
	return true
}

// addHandler registers Add/Update/Delete handlers that enqueue the resource key.
func addHandler(inf cache.SharedIndexInformer, kind, ns, name, key string, queue workqueue.RateLimitingInterface) {
	inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if matchesResource(obj, kind, ns, name) {
				queue.Add(key)
			}
		},
		UpdateFunc: func(_, newObj interface{}) {
			if matchesResource(newObj, kind, ns, name) {
				queue.Add(key)
			}
		},
		DeleteFunc: func(obj interface{}) {
			if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = d.Obj
			}
			if matchesResource(obj, kind, ns, name) {
				queue.Add(key)
			}
		},
	})
}

// matchesResource returns true if obj is the named resource.
func matchesResource(obj interface{}, kind, ns, name string) bool {
	type accessor interface {
		GetNamespace() string
		GetName() string
	}
	switch kind {
	case "Deployment":
		if d, ok := obj.(*appsv1.Deployment); ok {
			return d.Namespace == ns && d.Name == name
		}
	case "StatefulSet":
		if ss, ok := obj.(*appsv1.StatefulSet); ok {
			return ss.Namespace == ns && ss.Name == name
		}
	case "DaemonSet":
		if ds, ok := obj.(*appsv1.DaemonSet); ok {
			return ds.Namespace == ns && ds.Name == name
		}
	case "Rollout":
		if a, ok := obj.(accessor); ok {
			return a.GetNamespace() == ns && a.GetName() == name
		}
	}
	return false
}

// objectGetterFor returns a closure that retrieves the named object from the
// informer's store via the namespace index.
func objectGetterFor(inf cache.SharedIndexInformer, kind, ns, name string) func() (interface{}, error) {
	return func() (interface{}, error) {
		items, err := inf.GetIndexer().ByIndex(cache.NamespaceIndex, ns)
		if err != nil {
			return nil, fmt.Errorf("index lookup %s/%s/%s: %w", kind, ns, name, err)
		}
		for _, item := range items {
			if matchesResource(item, kind, ns, name) {
				return item, nil
			}
		}
		return nil, nil // not yet in cache
	}
}
