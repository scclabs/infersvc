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
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// Issue #60: a binding that failed because its base had multiLoRA disabled must
// recover when the base is patched to enable it, without touching the binding.
var _ = Describe("LoRABinding recovery when the base enables multiLoRA", func() {
	It("re-reconciles the binding and projects the base ConfigMap after the base is patched", func() {
		base := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "lora-retry-base", Namespace: "default"},
			Spec: v1.InferenceServiceSpec{
				PoolMode: v1.PoolModeSharedMultiLoRA,
				Engine:   v1.InferEngineSpec{Image: testEngineImage},
				MultiLoRA: &v1.MultiLoRASpec{
					Enabled:                  false,
					MaxActiveLoRAsPerReplica: 8,
					MaxLoRARank:              64,
				},
			},
		}
		Expect(k8sClient.Create(ctx, base)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, base) })

		binding := &v1.LoRABinding{
			ObjectMeta: metav1.ObjectMeta{Name: "lora-retry-binding", Namespace: "default"},
			Spec: v1.LoRABindingSpec{
				ExposedModelName:     "retry/adapter",
				AdapterArtifactRef:   v1.ObjectRef{Name: "lora-retry-adapter"},
				TargetBaseServiceRef: v1.ObjectRef{Name: base.Name},
			},
		}
		Expect(k8sClient.Create(ctx, binding)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, binding) })

		bindingKey := types.NamespacedName{Name: binding.Name, Namespace: binding.Namespace}

		Eventually(func(g Gomega) {
			var got v1.LoRABinding
			g.Expect(k8sClient.Get(ctx, bindingKey, &got)).To(Succeed())
			g.Expect(got.Status.Phase).To(Equal(v1.LoRAPhaseFailed))
			cond := meta.FindStatusCondition(got.Status.Conditions, condReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Reason).To(Equal("MultiLoRADisabled"))
		}, testTimeout, testInterval).Should(Succeed())

		// Enable multiLoRA on the base only. The binding object is not modified.
		baseKey := types.NamespacedName{Name: base.Name, Namespace: base.Namespace}
		Eventually(func(g Gomega) {
			var got v1.InferenceService
			g.Expect(k8sClient.Get(ctx, baseKey, &got)).To(Succeed())
			g.Expect(got.Spec.MultiLoRA).NotTo(BeNil())
			before := got.DeepCopy()
			got.Spec.MultiLoRA.Enabled = true
			g.Expect(k8sClient.Patch(ctx, &got, client.MergeFrom(before))).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var got v1.LoRABinding
			g.Expect(k8sClient.Get(ctx, bindingKey, &got)).To(Succeed())
			g.Expect(got.Status.Phase).To(Equal(v1.LoRAPhaseActive))
			cond := meta.FindStatusCondition(got.Status.Conditions, condReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Reason).To(Equal("Active"))
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cm corev1.ConfigMap
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name: base.Name + "-lora-bindings", Namespace: base.Namespace,
			}, &cm)).To(Succeed())
			var adapters []string
			g.Expect(json.Unmarshal([]byte(cm.Data["adapters.json"]), &adapters)).To(Succeed())
			g.Expect(adapters).To(Equal([]string{"retry/adapter"}))
		}, testTimeout, testInterval).Should(Succeed())
	})
})
