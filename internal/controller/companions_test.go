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
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// ownerState is one observed revision of a companion, as seen by a watcher.
type ownerState struct {
	resourceVersion string
	owners          int
	controlled      bool
	hasLegacyLabel  bool
}

var _ = Describe("legacy companion adoption never leaves an ownerless window", func() {
	It("keeps at least one ownerReference on every observed revision while adopting", func() {
		const name = "adopt-no-window-41"
		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec:       v1.InferenceServiceSpec{Engine: v1.InferEngineSpec{Image: testEngineImage}},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		// Legacy projection: a non-controller ownerReference to the same UID plus
		// kubeport labels and annotation, as written by the platform gateway.
		legacy := &v1.ModelRoute{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				Labels: map[string]string{
					"kubeport.scclabs.dev/managed-by":  "kp-apiserver",
					"kubeport.scclabs.dev/parent-kind": "InferenceService",
					"kubeport.scclabs.dev/parent-name": name,
				},
				Annotations: map[string]string{"kubeport.scclabs.dev/parent-generation": "1"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: v1.GroupVersion.String(),
					Kind:       "InferenceService",
					Name:       name,
					UID:        svc.UID,
				}},
			},
			Spec: v1.ModelRouteSpec{
				ModelName:  "legacy",
				Visibility: v1.RouteVisibilityTenantPrivate,
				Backends:   []v1.RouteBackend{{ServiceRef: v1.ObjectRef{Name: name}, Weight: 100}},
			},
		}
		Expect(k8sClient.Create(ctx, legacy)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, legacy) })

		// Watch the object through the API server, so every revision the adoption
		// writes is recorded, not only the final state.
		dyn, err := dynamic.NewForConfig(cfg)
		Expect(err).NotTo(HaveOccurred())
		watchCtx, stopWatch := context.WithCancel(ctx)
		DeferCleanup(stopWatch)
		w, err := dyn.Resource(v1.GroupVersion.WithResource("modelroutes")).Namespace("default").
			Watch(watchCtx, metav1.ListOptions{FieldSelector: "metadata.name=" + name})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(w.Stop)

		var mu sync.Mutex
		var states []ownerState
		go func() {
			for ev := range w.ResultChan() {
				if ev.Type != watch.Added && ev.Type != watch.Modified {
					continue
				}
				u, ok := ev.Object.(*unstructured.Unstructured)
				if !ok {
					continue
				}
				st := ownerState{
					resourceVersion: u.GetResourceVersion(),
					owners:          len(u.GetOwnerReferences()),
				}
				for _, ref := range u.GetOwnerReferences() {
					if ref.UID == svc.UID && ref.Controller != nil && *ref.Controller {
						st.controlled = true
					}
				}
				_, st.hasLegacyLabel = u.GetLabels()["kubeport.scclabs.dev/parent-name"]
				mu.Lock()
				states = append(states, st)
				mu.Unlock()
			}
		}()

		// Enabling routing makes the live InferenceService controller adopt the
		// legacy ModelRoute through adoptLegacyCompanion.
		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &cur)).To(Succeed())
			cur.Spec.Routing = &v1.InferRoutingSpec{ModelName: "adopted"}
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(states) > 0 && states[len(states)-1].controlled && !states[len(states)-1].hasLegacyLabel
		}, testTimeout, testInterval).Should(BeTrue())

		mu.Lock()
		defer mu.Unlock()
		Expect(states[0].owners).To(Equal(1), "the watch must start from the legacy state")
		Expect(states[0].controlled).To(BeFalse())
		for _, st := range states {
			Expect(st.owners).To(BeNumerically(">=", 1),
				"ModelRoute revision %s has no ownerReferences during adoption", st.resourceVersion)
		}
	})
})

var _ = Describe("companion adoption keeps the operator's own controller reference", func() {
	It("does not drop or rewrite a companion already controlled by this service", func() {
		const name = "adopt-keeps-controller-ref"
		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.InferenceServiceSpec{
				Engine:  v1.InferEngineSpec{Image: testEngineImage},
				Routing: &v1.InferRoutingSpec{ModelName: "adopt-keep"},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		// The companion already carries this service's controller reference, as
		// it would after a previous successful reconcile.
		owned := inferpack.RenderModelRoute(svc)
		Expect(owned).NotTo(BeNil())
		Expect(controllerutil.SetControllerReference(svc, owned, k8sClient.Scheme())).To(Succeed())
		Expect(k8sClient.Create(ctx, owned)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, owned) })

		// Count only the writes issued by adoptLegacyCompanion itself. The live
		// ModelRoute controller also writes this object, so resourceVersion is
		// not a usable signal here.
		counting := &patchCounter{Client: k8sClient}
		r := &InferenceServiceReconciler{Client: counting, Scheme: k8sClient.Scheme()}
		rendered := inferpack.RenderModelRoute(svc)
		Expect(controllerutil.SetControllerReference(svc, rendered, k8sClient.Scheme())).To(Succeed())
		Expect(r.adoptLegacyCompanion(ctx, svc, rendered)).To(Succeed())
		Expect(counting.patches).To(BeZero())

		var after v1.ModelRoute
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &after)).To(Succeed())
		Expect(metav1.IsControlledBy(&after, svc)).To(BeTrue())
		Expect(after.OwnerReferences).To(HaveLen(1))
	})
})

// patchCounter records Patch calls made through the wrapped client.
type patchCounter struct {
	client.Client
	patches int
}

func (p *patchCounter) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	p.patches++
	return p.Client.Patch(ctx, obj, patch, opts...)
}
