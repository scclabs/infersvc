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
	"maps"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// InstanceTypeGVK identifies the cluster-scoped workspace flavor read by
// spec.instanceTypeRef.
var InstanceTypeGVK = schema.GroupVersionKind{
	Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "InstanceType",
}

// InstanceTypeShape is the subset of a workspace InstanceType that an
// InferenceService inherits. A zero field means the flavor does not constrain
// it.
type InstanceTypeShape struct {
	CPU          int64
	Memory       string
	GPUs         int32
	GPUModel     string
	SharedMemory string
	RDMA         bool
	NodeSelector map[string]string
	Toleration   *corev1.Toleration
}

// ParseInstanceType maps a workspace InstanceType object onto the shape an
// InferenceService can apply.
func ParseInstanceType(obj *unstructured.Unstructured) (InstanceTypeShape, error) {
	if obj == nil {
		return InstanceTypeShape{}, fmt.Errorf("instanceType is required")
	}
	spec, _, _ := unstructured.NestedMap(obj.Object, "spec")
	shape := InstanceTypeShape{}
	shape.CPU, _, _ = unstructured.NestedInt64(spec, "cpu")
	shape.Memory, _, _ = unstructured.NestedString(spec, "memory")
	if gpus, found, _ := unstructured.NestedInt64(spec, "gpu"); found {
		shape.GPUs = int32(gpus)
	}
	shape.GPUModel, _, _ = unstructured.NestedString(spec, "gpuType")
	shape.SharedMemory, _, _ = unstructured.NestedString(spec, "sharedMemory")
	shape.RDMA, _, _ = unstructured.NestedBool(spec, "rdma")
	if sel, _, _ := unstructured.NestedStringMap(spec, "nodeSelector"); len(sel) > 0 {
		shape.NodeSelector = sel
	}
	if tol, found, _ := unstructured.NestedMap(spec, "toleration"); found {
		shape.Toleration = parseToleration(tol)
	}
	if shape.Memory != "" {
		if _, err := apiresource.ParseQuantity(shape.Memory); err != nil {
			return InstanceTypeShape{}, fmt.Errorf(
				"InstanceType %s has invalid spec.memory %q: %w", obj.GetName(), shape.Memory, err)
		}
	}
	return shape, nil
}

// parseToleration converts the InstanceType toleration object.
func parseToleration(raw map[string]any) *corev1.Toleration {
	key, _ := raw["key"].(string)
	if strings.TrimSpace(key) == "" {
		return nil
	}
	tol := &corev1.Toleration{Key: key}
	if op, ok := raw["operator"].(string); ok {
		tol.Operator = corev1.TolerationOperator(op)
	}
	tol.Value, _ = raw["value"].(string)
	if effect, ok := raw["effect"].(string); ok {
		tol.Effect = corev1.TaintEffect(effect)
	}
	return tol
}

// defaultWorkerResources mirrors the CRD defaults for WorkerResources. The API
// server stamps these onto a declared pool that omits them, so a pool carrying
// exactly this shape has not really asked for anything and inherits the flavor
// like an empty one does.
var defaultWorkerResources = v1.WorkerResources{GPUs: 1, CPU: "8", Memory: "32Gi"}

// inheritsFlavor reports whether a disaggregated pool left its worker shape
// undeclared, in which case the flavor fills it in.
func inheritsFlavor(res v1.WorkerResources) bool {
	return res == (v1.WorkerResources{}) || res == defaultWorkerResources
}

// ApplyInstanceTypeShape writes the flavor into svc's worker shape and
// scheduling in memory. The flavor wins for worker resources, explicit
// scheduling entries win over the flavor's, and extra entries from both are
// kept. It reports whether anything changed.
func ApplyInstanceTypeShape(svc *v1.InferenceService, shape InstanceTypeShape) bool {
	changed := false
	apply := func(res *v1.WorkerResources) {
		if shape.CPU > 0 && res.CPU != strconv.FormatInt(shape.CPU, 10) {
			res.CPU = strconv.FormatInt(shape.CPU, 10)
			changed = true
		}
		if shape.Memory != "" && res.Memory != shape.Memory {
			res.Memory = shape.Memory
			changed = true
		}
		if res.GPUs != shape.GPUs {
			res.GPUs = shape.GPUs
			changed = true
		}
		if res.GPUModel != shape.GPUModel {
			res.GPUModel = shape.GPUModel
			changed = true
		}
		if shape.RDMA && res.RDMAHCA == 0 {
			res.RDMAHCA = 1
			changed = true
		}
		if shape.SharedMemory != "" && shape.Memory != "" {
			if ratio := shmRatioFor(shape.SharedMemory, shape.Memory); ratio != "" && res.ShmRatio != ratio {
				res.ShmRatio = ratio
				changed = true
			}
		}
	}

	apply(&svc.Spec.Topology.ResourcesPerWorker)
	// Disaggregated pools inherit the flavor only where they did not declare
	// their own shape, so a prefill/decode-specific request still wins.
	if prefill := svc.Spec.Topology.PrefillPool; prefill != nil && inheritsFlavor(prefill.ResourcesPerWorker) {
		apply(&prefill.ResourcesPerWorker)
	}
	if decode := svc.Spec.Topology.DecodePool; decode != nil && inheritsFlavor(decode.ResourcesPerWorker) {
		apply(&decode.ResourcesPerWorker)
	}

	if len(shape.NodeSelector) > 0 {
		merged := make(map[string]string, len(shape.NodeSelector)+len(svc.Spec.Scheduling.NodeSelector))
		maps.Copy(merged, shape.NodeSelector)
		maps.Copy(merged, svc.Spec.Scheduling.NodeSelector)
		if !maps.Equal(merged, svc.Spec.Scheduling.NodeSelector) {
			svc.Spec.Scheduling.NodeSelector = merged
			changed = true
		}
	}
	if shape.Toleration != nil && !containsToleration(svc.Spec.Scheduling.Tolerations, shape.Toleration) {
		inherited := *shape.Toleration.DeepCopy()
		svc.Spec.Scheduling.Tolerations = append(
			[]corev1.Toleration{inherited}, svc.Spec.Scheduling.Tolerations...)
		changed = true
	}
	return changed
}

// shmRatioFor renders sharedMemory/memory as a shmRatio within (0,1], rounded
// down to two decimals so the derived /dev/shm never exceeds the flavor's
// recommendation. It returns "" when the ratio is unusable.
func shmRatioFor(shared, memory string) string {
	shm, shmErr := apiresource.ParseQuantity(shared)
	mem, memErr := apiresource.ParseQuantity(memory)
	if shmErr != nil || memErr != nil {
		return ""
	}
	if shm.Value() <= 0 || mem.Value() <= 0 {
		return ""
	}
	ratio := float64(shm.Value()) / float64(mem.Value())
	if ratio > 1 {
		ratio = 1
	}
	out := strconv.FormatFloat(ratio, 'f', 2, 64)
	if out == "0.00" {
		return ""
	}
	return out
}

func containsToleration(existing []corev1.Toleration, want *corev1.Toleration) bool {
	for i := range existing {
		got := &existing[i]
		if got.Key == want.Key && got.Operator == want.Operator && got.Value == want.Value && got.Effect == want.Effect {
			return true
		}
	}
	return false
}

// SchedulingSelector merges the explicit scheduling selector with the GPU
// model implied by the worker resources. Explicit entries win on conflict.
func SchedulingSelector(svc *v1.InferenceService, res v1.WorkerResources) map[string]string {
	var out map[string]string
	if len(svc.Spec.Scheduling.NodeSelector) > 0 {
		out = maps.Clone(svc.Spec.Scheduling.NodeSelector)
	}
	if res.GPUModel != "" {
		if out == nil {
			out = map[string]string{}
		}
		if _, explicit := out["nvidia.com/gpu.product"]; !explicit {
			out["nvidia.com/gpu.product"] = res.GPUModel
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
