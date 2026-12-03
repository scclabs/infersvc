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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

var _ = Describe("LoRABinding base ConfigMap projection", func() {
	It("drops a deleted binding from the base adapters.json and owns the ConfigMap", func() {
		base := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "lora-cm-base", Namespace: "default"},
			Spec: v1.InferenceServiceSpec{
				PoolMode: v1.PoolModeSharedMultiLoRA,
				Engine:   v1.InferEngineSpec{Image: testEngineImage},
				MultiLoRA: &v1.MultiLoRASpec{
					Enabled:                  true,
					MaxActiveLoRAsPerReplica: 8,
					MaxLoRARank:              64,
				},
			},
		}
		Expect(k8sClient.Create(ctx, base)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, base) })

		newBinding := func(name, model string) *v1.LoRABinding {
			return &v1.LoRABinding{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec: v1.LoRABindingSpec{
					ExposedModelName:     model,
					AdapterArtifactRef:   v1.ObjectRef{Name: name + "-adapter"},
					TargetBaseServiceRef: v1.ObjectRef{Name: base.Name},
				},
			}
		}
		keep := newBinding("lora-cm-keep", "keep/adapter")
		drop := newBinding("lora-cm-drop", "drop/adapter")
		Expect(k8sClient.Create(ctx, keep)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, keep) })
		Expect(k8sClient.Create(ctx, drop)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, drop) })

		cmKey := types.NamespacedName{Name: base.Name + "-lora-bindings", Namespace: "default"}
		readAdapters := func(g Gomega) []string {
			var cm corev1.ConfigMap
			g.Expect(k8sClient.Get(ctx, cmKey, &cm)).To(Succeed())
			var adapters []string
			g.Expect(json.Unmarshal([]byte(cm.Data["adapters.json"]), &adapters)).To(Succeed())
			return adapters
		}

		Eventually(func(g Gomega) {
			g.Expect(readAdapters(g)).To(Equal([]string{"drop/adapter", "keep/adapter"}))
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cm corev1.ConfigMap
			g.Expect(k8sClient.Get(ctx, cmKey, &cm)).To(Succeed())
			ref := metav1.GetControllerOf(&cm)
			g.Expect(ref).NotTo(BeNil())
			g.Expect(ref.Kind).To(Equal("InferenceService"))
			g.Expect(ref.Name).To(Equal(base.Name))
			g.Expect(ref.UID).To(Equal(base.UID))
		}, testTimeout, testInterval).Should(Succeed())

		Expect(k8sClient.Delete(ctx, drop)).To(Succeed())

		Eventually(func(g Gomega) {
			err := k8sClient.Get(ctx, types.NamespacedName{Name: drop.Name, Namespace: drop.Namespace}, &v1.LoRABinding{})
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue(), "deleted LoRABinding should be fully removed")
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(readAdapters(g)).To(Equal([]string{"keep/adapter"}))
		}, testTimeout, testInterval).Should(Succeed())
	})
})
