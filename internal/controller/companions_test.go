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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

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
