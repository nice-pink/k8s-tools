// Package testutil provides shared envtest bootstrap helpers for integration tests.
package testutil

import (
	"os"
	"path/filepath"
	"runtime"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// TB is the minimal subset of testing.TB needed by StartEnv so that TestMain
// callers can pass a lightweight stub instead of *testing.T (which is
// unavailable in TestMain).
type TB interface {
	Helper()
	Skipf(format string, a ...interface{})
	Fatalf(format string, a ...interface{})
}

// Env holds the running envtest environment and pre-built clients.
type Env struct {
	Cfg       *rest.Config
	Clientset *kubernetes.Clientset
	Dynamic   dynamic.Interface
	TestEnv   *envtest.Environment
}

// StartEnv starts an envtest environment with the given CRD installed.
// If binaries are unavailable it calls t.Skipf.
// Callers must call StopEnv (typically via defer) after the test run.
func StartEnv(t TB, crd *apiextensionsv1.CustomResourceDefinition) *Env {
	t.Helper()

	assetsDir := os.Getenv("KUBEBUILDER_ASSETS")
	if assetsDir == "" {
		assetsDir = defaultAssetsDir()
	}

	var crds []*apiextensionsv1.CustomResourceDefinition
	if crd != nil {
		crds = append(crds, crd)
	}

	testEnv := &envtest.Environment{
		BinaryAssetsDirectory: assetsDir,
		CRDInstallOptions: envtest.CRDInstallOptions{
			CRDs: crds,
		},
	}

	cfg, err := testEnv.Start()
	if err != nil {
		t.Skipf(
			"envtest binaries unavailable (KUBEBUILDER_ASSETS=%q): %v — install with: go run sigs.k8s.io/controller-runtime/tools/setup-envtest@latest use 1.30.x",
			assetsDir, err,
		)
		return nil // unreachable after Skipf (panic in fakeT)
	}

	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		_ = testEnv.Stop()
		t.Fatalf("build kubernetes clientset: %v", err)
		return nil
	}

	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		_ = testEnv.Stop()
		t.Fatalf("build dynamic client: %v", err)
		return nil
	}

	return &Env{
		Cfg:       cfg,
		Clientset: clientset,
		Dynamic:   dyn,
		TestEnv:   testEnv,
	}
}

// StopEnv shuts down the envtest environment.
func StopEnv(env *Env) {
	if env != nil && env.TestEnv != nil {
		_ = env.TestEnv.Stop()
	}
}

// RolloutCRD returns a minimal Rollout CRD suitable for envtest installation.
func RolloutCRD() *apiextensionsv1.CustomResourceDefinition {
	preserve := true
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{
			Name: "rollouts.argoproj.io",
		},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "argoproj.io",
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   "rollouts",
				Singular: "rollout",
				Kind:     "Rollout",
			},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{
				{
					Name:    "v1alpha1",
					Served:  true,
					Storage: true,
					Subresources: &apiextensionsv1.CustomResourceSubresources{
						Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
					},
					Schema: &apiextensionsv1.CustomResourceValidation{
						OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type:                   "object",
							XPreserveUnknownFields: &preserve,
						},
					},
				},
			},
		},
	}
}

// RolloutGVR is the GroupVersionResource for Argo Rollouts.
var RolloutGVR = schema.GroupVersionResource{
	Group:    "argoproj.io",
	Version:  "v1alpha1",
	Resource: "rollouts",
}

// defaultAssetsDir probes the well-known paths that setup-envtest writes to
// on macOS (~/Library/Application Support) and Linux (~/.local/share).
func defaultAssetsDir() string {
	goos := runtime.GOOS
	goarch := runtime.GOARCH

	var base string
	switch goos {
	case "darwin":
		home, _ := os.UserHomeDir()
		base = filepath.Join(home, "Library", "Application Support", "io.kubebuilder.envtest", "k8s")
	default:
		home, _ := os.UserHomeDir()
		base = filepath.Join(home, ".local", "share", "kubebuilder-envtest", "k8s")
	}

	entries, _ := os.ReadDir(base)
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		name := e.Name()
		// Match 1.30.x-<os>-<arch>
		if len(name) >= 5 && name[:5] == "1.30." {
			suffix := "-" + goos + "-" + goarch
			if len(name) > len(suffix) && name[len(name)-len(suffix):] == suffix {
				return filepath.Join(base, name)
			}
		}
	}
	return ""
}
