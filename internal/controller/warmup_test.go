package controller

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// Issue #24: while the ModelCache is not Ready the service is in WarmingCache
// and must neither render workloads nor open a billing segment. Before the fix
// the reconciler rendered the Deployment and billed the desired replica count.
var _ = Describe("Warmup gate (issue #24)", func() {
	const (
		warmNS       = "default"
		warmArtifact = "warmup-artifact"
		warmCache    = "warmup-cache"
		warmSvcName  = "warmup-llm"
	)

	It("renders no workload and bills nothing while a ModelCache is not Ready", func() {
		artifact := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": modelDockAPIGroup + "/" + modelDockAPIVersion,
			"kind":       "ModelArtifact",
			"metadata":   map[string]any{"name": warmArtifact, "namespace": warmNS},
			"spec":       map[string]any{"ociDigest": "sha256:0123456789abcdef"},
		}}
		artifact.SetGroupVersionKind(inferServicGVK("ModelArtifact"))
		Expect(k8sClient.Create(ctx, artifact)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, artifact) })

		cache := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": modelDockAPIGroup + "/" + modelDockAPIVersion,
			"kind":       "ModelCache",
			"metadata":   map[string]any{"name": warmCache, "namespace": warmNS},
			"spec": map[string]any{
				"artifactRef": map[string]any{"name": warmArtifact},
			},
			"status": map[string]any{"phase": "WarmingUp"},
		}}
		cache.SetGroupVersionKind(inferServicGVK("ModelCache"))
		Expect(k8sClient.Create(ctx, cache)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, cache) })

		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: warmSvcName, Namespace: warmNS},
			Spec: v1.InferenceServiceSpec{
				ModelRef:            v1.ModelRef{Name: warmArtifact},
				PoolMode:            v1.PoolModeDedicatedTenant,
				PricePerReplicaHour: "4.50",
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

		key := types.NamespacedName{Name: warmSvcName, Namespace: warmNS}

		// Wait until the reconciler has run far enough to set the cache gate.
		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.ServicePhaseWarmingCache))
		}, testTimeout, testInterval).Should(Succeed())

		var cur v1.InferenceService
		Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())

		// (a) No Deployment is rendered while the cache is not Ready.
		var dep appsv1.Deployment
		err := k8sClient.Get(ctx, key, &dep)
		By(fmt.Sprintf("OBSERVED (a) Deployment get err=%v", err))
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "workload must not be rendered while WarmingCache")

		// (b) No billing segment is opened while not Ready, although desired is 2.
		By(fmt.Sprintf("OBSERVED (b) phase=%s desiredReplicas=%d readyReplicas=%d segments=%+v",
			cur.Status.Phase, cur.Status.DesiredReplicas, cur.Status.ReadyReplicas, cur.Status.Segments))
		Expect(cur.Status.DesiredReplicas).To(Equal(int32(2)))
		Expect(cur.Status.Segments).To(BeEmpty())
	})

	// A service that is already serving must keep its Deployment, keep
	// reconciling it, and keep billing its running replicas when the ModelCache
	// is rebuilt and reports WarmingUp again (Ready -> not Ready).
	It("keeps a running workload reconciled and billed when its ModelCache starts warming again", func() {
		const (
			liveArtifact = "live-artifact"
			liveCache    = "live-cache"
			liveSvcName  = "live-llm"
		)
		artifact := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": modelDockAPIGroup + "/" + modelDockAPIVersion,
			"kind":       "ModelArtifact",
			"metadata":   map[string]any{"name": liveArtifact, "namespace": warmNS},
			"spec":       map[string]any{"ociDigest": "sha256:fedcba9876543210"},
		}}
		artifact.SetGroupVersionKind(inferServicGVK("ModelArtifact"))
		Expect(k8sClient.Create(ctx, artifact)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, artifact) })

		cache := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": modelDockAPIGroup + "/" + modelDockAPIVersion,
			"kind":       "ModelCache",
			"metadata":   map[string]any{"name": liveCache, "namespace": warmNS},
			"spec": map[string]any{
				"artifactRef": map[string]any{"name": liveArtifact},
			},
			"status": map[string]any{
				"phase":     "Ready",
				"mountSpec": map[string]any{"claimName": "live-pvc"},
			},
		}}
		cache.SetGroupVersionKind(inferServicGVK("ModelCache"))
		Expect(k8sClient.Create(ctx, cache)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, cache) })

		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: liveSvcName, Namespace: warmNS},
			Spec: v1.InferenceServiceSpec{
				ModelRef:            v1.ModelRef{Name: liveArtifact},
				PoolMode:            v1.PoolModeDedicatedTenant,
				PricePerReplicaHour: "4.50",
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
		// envtest runs no garbage collector, so the owned Deployment must be removed explicitly.
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: liveSvcName, Namespace: warmNS}})
		})

		key := types.NamespacedName{Name: liveSvcName, Namespace: warmNS}

		// envtest runs no Deployment controller, so the two serving Pods are created here (#65).
		for i := range 2 {
			createTestPod(fmt.Sprintf("%s-%d", liveSvcName, i), liveSvcName, "serving", corev1.PodRunning)
		}
		// Serving: the Deployment exists and reports two ready replicas (envtest has no kubelet).
		Eventually(func(g Gomega) {
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, key, &dep)).To(Succeed())
			dep.Status.Replicas = 2
			dep.Status.ReadyReplicas = 2
			g.Expect(k8sClient.Status().Update(ctx, &dep)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.ServicePhaseReady))
			g.Expect(cur.Status.ReadyReplicas).To(Equal(int32(2)))
		}, testTimeout, testInterval).Should(Succeed())

		// The ModelCache is rebuilt and reports WarmingUp again.
		Eventually(func(g Gomega) {
			var c unstructured.Unstructured
			c.SetGroupVersionKind(inferServicGVK("ModelCache"))
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: warmNS, Name: liveCache}, &c)).To(Succeed())
			g.Expect(unstructured.SetNestedField(c.Object, "WarmingUp", "status", "phase")).To(Succeed())
			g.Expect(k8sClient.Update(ctx, &c)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		// ModelCache is not watched, so bump the desired replicas to trigger a reconcile.
		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			cur.Spec.Topology.Replicas = 3
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.ServicePhaseWarmingCache))
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(3)))
		}, testTimeout, testInterval).Should(Succeed())

		var cur v1.InferenceService
		Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())

		// Running replicas are still reported and still billed: the GPUs are held.
		By(fmt.Sprintf("OBSERVED phase=%s desiredReplicas=%d readyReplicas=%d segments=%+v",
			cur.Status.Phase, cur.Status.DesiredReplicas, cur.Status.ReadyReplicas, cur.Status.Segments))
		Expect(cur.Status.ReadyReplicas).To(Equal(int32(2)), "running replicas must not be zeroed while warming")
		Expect(cur.Status.Segments).NotTo(BeEmpty())
		last := cur.Status.Segments[len(cur.Status.Segments)-1]
		Expect(last.EndTime).To(BeNil(), "billing segment must stay open while the workload runs")
		Expect(last.ReplicaCount).To(Equal(int32(2)))

		// The Deployment is still there and is still reconciled (spec follows desired replicas).
		Eventually(func(g Gomega) {
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, key, &dep)).To(Succeed())
			g.Expect(dep.Status.ReadyReplicas).To(Equal(int32(2)))
			g.Expect(dep.Spec.Replicas).NotTo(BeNil())
			g.Expect(*dep.Spec.Replicas).To(Equal(int32(3)), "the existing Deployment must still be reconciled while warming")
		}, testTimeout, testInterval).Should(Succeed())
	})
})
