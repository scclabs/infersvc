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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

func flavorTestObject(spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{"name": "h100-1x"},
		"spec":       spec,
	}}
}

func TestParseInstanceType(t *testing.T) {
	shape, err := ParseInstanceType(flavorTestObject(map[string]any{
		"cpu":          int64(32),
		"memory":       "256Gi",
		"gpu":          int64(1),
		"gpuType":      "h100",
		"sharedMemory": "64Gi",
		"rdma":         true,
		"nodeSelector": map[string]any{"scclabs.dev/pool": "bare-metal"},
		"toleration": map[string]any{
			"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule",
		},
	}))
	if err != nil {
		t.Fatalf("ParseInstanceType: %v", err)
	}
	if shape.CPU != 32 || shape.GPUs != 1 || shape.GPUModel != "h100" || !shape.RDMA {
		t.Fatalf("shape = %+v", shape)
	}
	if shape.Memory != "256Gi" || shape.SharedMemory != "64Gi" {
		t.Fatalf("memory = %q shared = %q", shape.Memory, shape.SharedMemory)
	}
	if shape.NodeSelector["scclabs.dev/pool"] != "bare-metal" {
		t.Fatalf("nodeSelector = %v", shape.NodeSelector)
	}
	if shape.Toleration == nil || shape.Toleration.Key != "nvidia.com/gpu" ||
		shape.Toleration.Operator != corev1.TolerationOpExists || shape.Toleration.Effect != corev1.TaintEffectNoSchedule {
		t.Fatalf("toleration = %+v", shape.Toleration)
	}
}

func TestParseInstanceTypeRejectsInvalidMemory(t *testing.T) {
	if _, err := ParseInstanceType(flavorTestObject(map[string]any{"memory": "lots"})); err == nil {
		t.Fatal("invalid spec.memory accepted")
	}
	if _, err := ParseInstanceType(nil); err == nil {
		t.Fatal("nil object accepted")
	}
}

func TestApplyInstanceTypeShape(t *testing.T) {
	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "team-a"},
		Spec: v1.InferenceServiceSpec{
			Topology: v1.InferTopologySpec{
				ResourcesPerWorker: v1.WorkerResources{CPU: "4", Memory: "8Gi", GPUs: 0},
				PrefillPool:        &v1.InferDisaggRoleSpec{},
				DecodePool:         &v1.InferDisaggRoleSpec{ResourcesPerWorker: v1.WorkerResources{CPU: "64"}},
			},
			Scheduling: v1.InferSchedulingSpec{
				NodeSelector: map[string]string{"scclabs.dev/pool": "explicit", "zone": "z1"},
				Tolerations:  []corev1.Toleration{{Key: "maintenance", Operator: corev1.TolerationOpExists}},
			},
		},
	}
	changed := ApplyInstanceTypeShape(svc, InstanceTypeShape{
		CPU:          32,
		Memory:       "256Gi",
		GPUs:         1,
		GPUModel:     "h100",
		SharedMemory: "64Gi",
		RDMA:         true,
		NodeSelector: map[string]string{"scclabs.dev/pool": "bare-metal", "gpu-class": "h100"},
		Toleration:   &corev1.Toleration{Key: "gpu", Operator: corev1.TolerationOpExists},
	})
	if !changed {
		t.Fatal("shape application reported no change")
	}

	worker := svc.Spec.Topology.ResourcesPerWorker
	if worker.CPU != "32" || worker.Memory != "256Gi" || worker.GPUs != 1 || worker.GPUModel != "h100" {
		t.Fatalf("worker = %+v", worker)
	}
	if worker.RDMAHCA != 1 || worker.ShmRatio != "0.25" {
		t.Fatalf("rdma/shm = %d/%q, want 1/0.25", worker.RDMAHCA, worker.ShmRatio)
	}
	if got := svc.Spec.Topology.PrefillPool.ResourcesPerWorker; got.GPUs != 1 || got.CPU != "32" {
		t.Fatalf("prefill pool = %+v, want the flavor inherited", got)
	}
	if got := svc.Spec.Topology.DecodePool.ResourcesPerWorker; got.CPU != "64" || got.GPUs != 0 {
		t.Fatalf("decode pool = %+v, want the declared shape kept", got)
	}
	// Explicit scheduling entries win; flavor-only keys are added.
	if svc.Spec.Scheduling.NodeSelector["scclabs.dev/pool"] != "explicit" ||
		svc.Spec.Scheduling.NodeSelector["gpu-class"] != "h100" {
		t.Fatalf("nodeSelector = %v", svc.Spec.Scheduling.NodeSelector)
	}
	if len(svc.Spec.Scheduling.Tolerations) != 2 || svc.Spec.Scheduling.Tolerations[0].Key != "gpu" {
		t.Fatalf("tolerations = %+v", svc.Spec.Scheduling.Tolerations)
	}

}

func TestApplyInstanceTypeShapeSkipsPoolsWithTheirOwnShape(t *testing.T) {
	svc := &v1.InferenceService{
		Spec: v1.InferenceServiceSpec{
			Topology: v1.InferTopologySpec{
				// The API server stamps the CRD defaults onto a declared but
				// empty pool, so it must still count as undeclared.
				PrefillPool: &v1.InferDisaggRoleSpec{ResourcesPerWorker: defaultWorkerResources},
				DecodePool: &v1.InferDisaggRoleSpec{
					ResourcesPerWorker: v1.WorkerResources{CPU: "64", Memory: "128Gi", GPUs: 8},
				},
			},
		},
	}
	ApplyInstanceTypeShape(svc, InstanceTypeShape{CPU: 32, Memory: "256Gi", GPUs: 1, GPUModel: "h100"})

	if got := svc.Spec.Topology.PrefillPool.ResourcesPerWorker; got.CPU != "32" || got.Memory != "256Gi" || got.GPUs != 1 {
		t.Fatalf("prefill pool = %+v, want the flavor inherited", got)
	}
	if got := svc.Spec.Topology.DecodePool.ResourcesPerWorker; got.CPU != "64" || got.Memory != "128Gi" || got.GPUs != 8 {
		t.Fatalf("decode pool = %+v, want the declared shape kept", got)
	}
}

func TestApplyInstanceTypeShapeIsIdempotent(t *testing.T) {
	svc := &v1.InferenceService{}
	shape := InstanceTypeShape{
		CPU: 8, Memory: "32Gi", GPUs: 1, GPUModel: "h100",
		NodeSelector: map[string]string{"pool": "a"},
		Toleration:   &corev1.Toleration{Key: "gpu", Operator: corev1.TolerationOpExists},
	}
	if !ApplyInstanceTypeShape(svc, shape) {
		t.Fatal("first application reported no change")
	}
	if ApplyInstanceTypeShape(svc, shape) {
		t.Fatal("second application reported a change")
	}
	if len(svc.Spec.Scheduling.Tolerations) != 1 {
		t.Fatalf("tolerations = %+v, want the flavor entry once", svc.Spec.Scheduling.Tolerations)
	}
}

func TestSchedulingSelector(t *testing.T) {
	svc := &v1.InferenceService{}
	if got := SchedulingSelector(svc, v1.WorkerResources{}); got != nil {
		t.Fatalf("empty scheduling rendered %v, want nil", got)
	}
	svc.Spec.Scheduling.NodeSelector = map[string]string{"zone": "z1", "nvidia.com/gpu.product": "explicit"}
	got := SchedulingSelector(svc, v1.WorkerResources{GPUModel: "h100"})
	if got["zone"] != "z1" || got["nvidia.com/gpu.product"] != "explicit" {
		t.Fatalf("selector = %v, want explicit entries to win", got)
	}
}

func TestWorkerPodsCarryScheduling(t *testing.T) {
	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "team-a"},
		Spec: v1.InferenceServiceSpec{
			Engine: v1.InferEngineSpec{Image: "vllm/vllm-openai:latest"},
			Scheduling: v1.InferSchedulingSpec{
				NodeSelector: map[string]string{"pool": "a"},
				Tolerations:  []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists}},
			},
		},
	}
	svc.Spec.Topology.ResourcesPerWorker.GPUModel = "h100"
	deps := RenderDeployments(svc, ModelMountSpec{})
	if len(deps) == 0 {
		t.Fatal("no deployments rendered")
	}
	pod := deps[0].Spec.Template.Spec
	if pod.NodeSelector["pool"] != "a" || pod.NodeSelector["nvidia.com/gpu.product"] != "h100" {
		t.Fatalf("nodeSelector = %v", pod.NodeSelector)
	}
	if len(pod.Tolerations) != 1 || pod.Tolerations[0].Key != "gpu" {
		t.Fatalf("tolerations = %+v", pod.Tolerations)
	}
}
