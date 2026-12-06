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

package inferpack

import (
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

func makeBenchServices(n int) []*v1.InferenceService {
	svcs := make([]*v1.InferenceService, n)
	for i := range n {
		svc := baseService()
		svc.Name = fmt.Sprintf("bench-svc-%d", i)
		svc.Namespace = fmt.Sprintf("ns-%d", i%50)
		svc.Spec.Engine.ExtraArgs = []string{"--enable-prefix-caching", "--max-num-seqs=128"}
		svc.Spec.Routing = &v1.InferRoutingSpec{ModelName: svc.Name}
		svc.Spec.RateLimit = &v1.InferRateLimitSpec{RequestsPerMinute: 120}
		svc.Spec.LoRAs = []v1.InferLoRASpec{
			{Name: "adapter-a", ArtifactName: "art-a", ExposedModelName: "model-a"},
		}
		svcs[i] = svc
	}
	return svcs
}

func makeBenchMultiNodeServices(n int) []*v1.InferenceService {
	svcs := make([]*v1.InferenceService, n)
	for i := range n {
		svc := baseService()
		svc.Name = fmt.Sprintf("bench-mn-%d", i)
		svc.Namespace = fmt.Sprintf("ns-%d", i%50)
		svc.Spec.Topology.Mode = v1.TopologyMultiNode
		svc.Spec.Topology.TensorParallelSize = 8
		svc.Spec.Topology.PipelineParallelSize = 2
		svc.Spec.Topology.ResourcesPerWorker = v1.WorkerResources{
			GPUs: 8, GPUModel: "H800-80G", CPU: "64", Memory: "256Gi", RDMAHCA: 1,
		}
		svc.Spec.Engine.Env = []corev1.EnvVar{{Name: "HF_HOME", Value: "/models/.hf"}}
		svcs[i] = svc
	}
	return svcs
}

func BenchmarkRenderFullServiceStack_100(b *testing.B) {
	benchmarkRenderFullServiceStack(b, 100)
}

func BenchmarkRenderFullServiceStack_10000(b *testing.B) {
	benchmarkRenderFullServiceStack(b, 10000)
}

func benchmarkRenderFullServiceStack(b *testing.B, n int) {
	svcs := makeBenchServices(n)
	mount := ModelMountSpec{PVCName: "model-cache-pvc", SubPath: "sha256/abc", MountPath: "/models"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, svc := range svcs {
			_ = RenderDeployments(svc, mount)
			_ = RenderServingService(svc)
			_ = RenderEPPServiceAccount(svc)
			_ = RenderEPPRole(svc)
			_ = RenderEPPRoleBinding(svc)
			_ = RenderEPPDeployment(svc)
			_ = RenderEPPService(svc)
			_ = RenderInferencePool(svc)
			_ = RenderModelRoute(svc)
			_ = RenderTokenRateLimitPolicy(svc)
			_ = RenderLoRABindings(svc)
		}
	}
}

func BenchmarkRenderLeaderWorkerSet_100(b *testing.B) {
	benchmarkRenderLeaderWorkerSet(b, 100)
}

func BenchmarkRenderLeaderWorkerSet_10000(b *testing.B) {
	benchmarkRenderLeaderWorkerSet(b, 10000)
}

func benchmarkRenderLeaderWorkerSet(b *testing.B, n int) {
	svcs := makeBenchMultiNodeServices(n)
	mount := ModelMountSpec{PVCName: "model-cache-pvc", SubPath: "sha256/abc", MountPath: "/models"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, svc := range svcs {
			lws, err := RenderLeaderWorkerSet(svc, mount)
			if err != nil {
				b.Fatal(err)
			}
			_ = lws
		}
	}
}

func BenchmarkWorkloadLabels(b *testing.B) {
	svc := baseService()
	svc.Spec.Engine.ExtraArgs = []string{"--enable-prefix-caching", "--max-num-seqs=128"}
	svc.Labels[v1.LabelWorkspaceProject] = "proj-1"
	svc.Labels[v1.LabelQueueName] = "q1"
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = WorkloadLabels(svc, roleServing)
	}
}

func BenchmarkRevisionHash(b *testing.B) {
	svc := baseService()
	svc.Spec.Engine.ExtraArgs = []string{"--enable-prefix-caching", "--max-num-seqs=128"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = RevisionHash(svc)
	}
}

func BenchmarkSyncBillingSegments_64(b *testing.B) {
	segs := make([]v1.BillingSegment, 64)
	base := metav1.Now()
	for i := range segs {
		end := base
		segs[i] = v1.BillingSegment{ReplicaCount: 2, PricePerReplicaHour: "4.00", StartTime: base, EndTime: &end}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_, _ = SyncBillingSegments(segs, 4, "4.00", base)
	}
}
