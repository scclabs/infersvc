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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// Renaming the MultiNode LeaderWorkerSet (#73) leaves the pre-rename object behind
// under the InferenceService name. Its controller reference points at the service,
// so garbage collection never removes it while the service exists, and it keeps
// holding GPUs. The reconciler must delete it, but only when this service owns it.
const legacyTestNamespace = "default"

var _ = Describe("MultiNode legacy LeaderWorkerSet cleanup", func() {
	const ns = legacyTestNamespace

	It("deletes the pre-rename LeaderWorkerSet this service owns", func() {
		const name = "mn-legacy-owned"
		svc := newMultiNodeTestService(name, ns)
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		// The new-name object proves the service has been reconciled at least once.
		getLeaderWorkerSet(inferpack.LeaderWorkerSetName(name), ns)

		By("creating the pre-rename LeaderWorkerSet named after the InferenceService")
		legacy := newTestLeaderWorkerSet(name)
		Expect(controllerutil.SetControllerReference(svc, legacy, k8sClient.Scheme())).To(Succeed())
		Expect(k8sClient.Create(ctx, legacy)).To(Succeed())

		Eventually(func() bool {
			err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, newTestLeaderWorkerSet(name))
			return apierrors.IsNotFound(err)
		}, testTimeout, testInterval).Should(BeTrue(), "the owned legacy LeaderWorkerSet must be deleted")
	})

	It("keeps a same-named LeaderWorkerSet owned by another service", func() {
		const (
			ownerName = "mn-legacy-owner"
			name      = "mn-legacy-foreign"
		)
		owner := newMultiNodeTestService(ownerName, ns)
		Expect(k8sClient.Create(ctx, owner)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, owner) })

		By("creating the foreign LeaderWorkerSet under the future service name")
		foreign := newTestLeaderWorkerSet(name)
		Expect(controllerutil.SetControllerReference(owner, foreign, k8sClient.Scheme())).To(Succeed())
		Expect(k8sClient.Create(ctx, foreign)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, foreign) })

		svc := newMultiNodeTestService(name, ns)
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		getLeaderWorkerSet(inferpack.LeaderWorkerSetName(name), ns)

		By("leaving the foreign object untouched")
		Consistently(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, newTestLeaderWorkerSet(name))
		}, "2s", testInterval).Should(Succeed(), "a same-named LeaderWorkerSet owned by another service must survive")
	})
})

func newMultiNodeTestService(name, namespace string) *v1.InferenceService {
	return &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: v1.InferenceServiceSpec{
			PricePerReplicaHour: "2.00",
			Engine:              v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
			Topology: v1.InferTopologySpec{
				Mode:                 v1.TopologyMultiNode,
				Replicas:             1,
				TensorParallelSize:   4,
				PipelineParallelSize: 2,
				ResourcesPerWorker:   v1.WorkerResources{GPUs: 8},
			},
		},
	}
}

func newTestLeaderWorkerSet(name string) *unstructured.Unstructured {
	lws := &unstructured.Unstructured{}
	lws.SetGroupVersionKind(leaderWorkerSetGVK)
	lws.SetName(name)
	lws.SetNamespace(legacyTestNamespace)
	return lws
}
