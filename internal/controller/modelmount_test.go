/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// modelhubScheme registers the modelhub kinds the reconciler reads as
// unstructured objects, so the fake client can store them without the CRD.
func modelhubScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1.AddToScheme(s))
	for _, kind := range []string{"ModelArtifact", "ModelCache"} {
		s.AddKnownTypeWithName(inferServicGVK(kind), &unstructured.Unstructured{})
		s.AddKnownTypeWithName(inferServicGVK(kind+"List"), &unstructured.UnstructuredList{})
	}
	return s
}

// modelCacheObject builds a ModelCache with the given status mountSpec.
func modelCacheObject(name string, status map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelDockAPIGroup + "/" + modelDockAPIVersion,
		"kind":       "ModelCache",
		"metadata":   map[string]any{"name": name, "namespace": "team-a"},
		"spec": map[string]any{
			"artifactRef": map[string]any{"name": "qwen2"},
		},
		"status": status,
	}}
	obj.SetGroupVersionKind(inferServicGVK("ModelCache"))
	return obj
}

func inferServicGVK(kind string) schema.GroupVersionKind {
	return schema.GroupVersionKind{
		Group: modelDockAPIGroup, Version: modelDockAPIVersion, Kind: kind,
	}
}

// A Ready ModelCache mounts its status.mountSpec claim, not a spec field.
func TestResolveModelMountBindsReadyCacheClaim(t *testing.T) {
	r := mountReconciler(t,
		modelArtifact(),
		modelCacheObject("qwen2-cache", map[string]any{
			"phase": condReady,
			"mountSpec": map[string]any{
				"mode":      "ReadOnlyManyPVC",
				"claimName": "mcache-qwen2-rwx",
				"subPath":   "sha256/abc",
			},
		}),
	)
	svc := modelService()
	mount, ready, msg, err := r.resolveModelMount(context.Background(), svc)
	if err != nil {
		t.Fatalf("resolveModelMount: %v", err)
	}
	if !ready {
		t.Fatalf("ready = false (%s), want the ready cache bound", msg)
	}
	if mount.PVCName != "mcache-qwen2-rwx" || mount.SubPath != "sha256/abc" || mount.BoundCache != "qwen2-cache" {
		t.Fatalf("mount = %+v", mount)
	}
}

// A shared-filesystem cache that has not rendered its mount spec yet falls back
// to the PVC named in spec.sharedFilesystem.
func TestResolveModelMountFallsBackToSpecPVC(t *testing.T) {
	cache := modelCacheObject("qwen2-cache", map[string]any{"phase": condReady})
	cache.Object["spec"].(map[string]any)["sharedFilesystem"] = map[string]any{
		"pvcName": "shared-rwx-models",
	}
	r := mountReconciler(t, modelArtifact(), cache)
	mount, ready, msg, err := r.resolveModelMount(context.Background(), modelService())
	if err != nil {
		t.Fatalf("resolveModelMount: %v", err)
	}
	if !ready || mount.PVCName != "shared-rwx-models" {
		t.Fatalf("mount = %+v ready = %v (%s)", mount, ready, msg)
	}
}

// A cache without any resolved claim must not be mounted.
func TestResolveModelMountWaitsForUnresolvedCache(t *testing.T) {
	r := mountReconciler(t, modelArtifact(),
		modelCacheObject("qwen2-cache", map[string]any{"phase": "WarmingUp"}))
	if _, ready, _, err := r.resolveModelMount(context.Background(), modelService()); err != nil || ready {
		t.Fatalf("ready = %v err = %v, want a pending cache", ready, err)
	}
}

func modelArtifact() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelDockAPIGroup + "/" + modelDockAPIVersion,
		"kind":       "ModelArtifact",
		"metadata":   map[string]any{"name": "qwen2", "namespace": "team-a"},
		"spec":       map[string]any{"ociDigest": "sha256:deadbeef"},
	}}
	obj.SetGroupVersionKind(inferServicGVK("ModelArtifact"))
	return obj
}

func modelService() *v1.InferenceService {
	return &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen2-svc", Namespace: "team-a"},
		Spec: v1.InferenceServiceSpec{
			ModelRef: v1.ModelRef{Name: "qwen2"},
		},
	}
}

func mountReconciler(t *testing.T, objs ...client.Object) *InferenceServiceReconciler {
	t.Helper()
	s := modelhubScheme(t)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
	return &InferenceServiceReconciler{
		Client: c,
		Scheme: s,
		Now:    func() time.Time { return time.Unix(0, 0) },
	}
}
