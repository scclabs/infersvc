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
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// Issue #65: metering bills the Pods that actually exist, so the status ledger
// must use the same base. The desired count only drives rollout and phase.
var _ = Describe("Billing base counts existing Pods (issue #65)", func() {
	const (
		ns      = "default"
		svcName = "billing-pods"
	)
	key := types.NamespacedName{Name: svcName, Namespace: ns}

	It("bills only existing serving Pods and closes the segment when they are gone", func() {
		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: svcName, Namespace: ns},
			Spec: v1.InferenceServiceSpec{
				PricePerReplicaHour: "3.00",
				Engine:              v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
				Topology: v1.InferTopologySpec{
					Mode:               v1.TopologySingleNode,
					Replicas:           2,
					ResourcesPerWorker: v1.WorkerResources{GPUs: 1},
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		By("charging nothing while desired is 2 but no Pod exists")
		Eventually(func(g Gomega) {
			pokeInferenceService(g, key)
			cur := getInferenceServiceByKey(key)
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(2)))
			g.Expect(cur.Status.Segments).To(BeEmpty(), "desired replicas must not be billed before a Pod exists")
		}, testTimeout, testInterval).Should(Succeed())

		By("opening a segment for one Pending serving Pod")
		createTestPod("billing-pending", svcName, "serving", corev1.PodPending)
		var pendingStart metav1.Time
		Eventually(func(g Gomega) {
			pokeInferenceService(g, key)
			cur := getInferenceServiceByKey(key)
			g.Expect(cur.Status.Segments).To(HaveLen(1))
			last := cur.Status.Segments[len(cur.Status.Segments)-1]
			g.Expect(last.ReplicaCount).To(Equal(int32(1)))
			g.Expect(last.EndTime).To(BeNil())
			pendingStart = last.StartTime
		}, testTimeout, testInterval).Should(Succeed())

		By("keeping the same segment when the Pod turns Running")
		setTestPodPhase("billing-pending", corev1.PodRunning)
		Eventually(func(g Gomega) {
			pokeInferenceService(g, key)
			cur := getInferenceServiceByKey(key)
			g.Expect(cur.Status.Segments).To(HaveLen(1))
			last := cur.Status.Segments[len(cur.Status.Segments)-1]
			g.Expect(last.ReplicaCount).To(Equal(int32(1)))
			g.Expect(last.StartTime).To(Equal(pendingStart), "a phase change must not open a new segment")
			g.Expect(last.EndTime).To(BeNil())
		}, testTimeout, testInterval).Should(Succeed())

		By("ignoring EPP Pods, which carry the service label but serve routing")
		createTestPod("billing-epp", svcName, "epp", corev1.PodRunning)
		Eventually(func(g Gomega) {
			pokeInferenceService(g, key)
			cur := getInferenceServiceByKey(key)
			g.Expect(cur.Status.Segments).To(HaveLen(1))
			g.Expect(cur.Status.Segments[0].ReplicaCount).To(Equal(int32(1)), "EPP Pods must not be billed")
		}, testTimeout, testInterval).Should(Succeed())

		By("closing the active segment when every Pod is gone")
		for _, name := range []string{"billing-pending", "billing-epp"} {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
			Expect(k8sClient.Delete(ctx, pod)).To(Succeed())
		}
		Eventually(func(g Gomega) {
			pokeInferenceService(g, key)
			cur := getInferenceServiceByKey(key)
			g.Expect(cur.Status.Segments).To(HaveLen(1))
			g.Expect(cur.Status.Segments[0].EndTime).NotTo(BeNil(), "no Pods left means no open billing segment")
		}, testTimeout, testInterval).Should(Succeed())
	})
})

// pokeInferenceService writes a unique annotation so the reconciler runs even
// though Pods are not watched.
func pokeInferenceService(g Gomega, key types.NamespacedName) {
	var cur v1.InferenceService
	g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
	if cur.Annotations == nil {
		cur.Annotations = map[string]string{}
	}
	cur.Annotations["test.scclabs.dev/poke"] = fmt.Sprintf("%d", time.Now().UnixNano())
	g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
}

func getInferenceServiceByKey(key types.NamespacedName) *v1.InferenceService {
	var cur v1.InferenceService
	Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
	return &cur
}

func createTestPod(name, service, role string, phase corev1.PodPhase) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			Labels: map[string]string{
				v1.LabelService: service,
				v1.LabelRole:    role,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "engine", Image: testEngineImage}},
		},
	}
	Expect(k8sClient.Create(ctx, pod)).To(Succeed())
	DeferCleanup(func() {
		_ = k8sClient.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}})
	})
	pod.Status.Phase = phase
	Expect(k8sClient.Status().Update(ctx, pod)).To(Succeed())
}

func setTestPodPhase(name string, phase corev1.PodPhase) {
	Eventually(func(g Gomega) {
		var pod corev1.Pod
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &pod)).To(Succeed())
		pod.Status.Phase = phase
		g.Expect(k8sClient.Status().Update(ctx, &pod)).To(Succeed())
	}, testTimeout, testInterval).Should(Succeed())
}
