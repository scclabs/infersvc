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
	"math"
	"reflect"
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
	// CPU is a Kubernetes quantity string, inherited verbatim. The workspace
	// API stores spec.cpu as int-or-string, so an integer becomes its decimal
	// form and a quantity such as "2250m" stays as written.
	CPU          string
	Memory       string
	GPUs         int32
	GPUModel     string
	RDMA         bool
	RDMAHCA      int32
	NodeSelector map[string]string
	Tolerations  []corev1.Toleration
}

// ParseInstanceType maps a workspace InstanceType object onto the shape an
// InferenceService can apply. It reads the current workspace schema (string
// cpu, gpuModel, an rdma object, a tolerations list) and falls back to the
// legacy fields (gpuType, boolean rdma, singular toleration).
func ParseInstanceType(obj *unstructured.Unstructured) (InstanceTypeShape, error) {
	if obj == nil {
		return InstanceTypeShape{}, fmt.Errorf("instanceType is required")
	}
	spec, _, _ := unstructured.NestedMap(obj.Object, "spec")
	name := obj.GetName()
	shape := InstanceTypeShape{}

	cpu, err := parseFlavorCPU(name, spec)
	if err != nil {
		return InstanceTypeShape{}, err
	}
	shape.CPU = cpu
	shape.Memory, _, _ = unstructured.NestedString(spec, "memory")
	if gpus, found, _ := unstructured.NestedInt64(spec, "gpu"); found {
		shape.GPUs = int32(gpus)
	}
	shape.GPUModel, _, _ = unstructured.NestedString(spec, "gpuModel")
	if shape.GPUModel == "" {
		shape.GPUModel, _, _ = unstructured.NestedString(spec, "gpuType")
	}
	shape.RDMA, shape.RDMAHCA, err = parseFlavorRDMA(name, spec)
	if err != nil {
		return InstanceTypeShape{}, err
	}
	if sel, _, _ := unstructured.NestedStringMap(spec, "nodeSelector"); len(sel) > 0 {
		shape.NodeSelector = sel
	}
	shape.Tolerations = parseFlavorTolerations(spec)
	if shape.Memory != "" {
		if _, err := apiresource.ParseQuantity(shape.Memory); err != nil {
			return InstanceTypeShape{}, fmt.Errorf(
				"InstanceType %s has invalid spec.memory %q: %w", name, shape.Memory, err)
		}
	}
	return shape, nil
}

// parseFlavorCPU reads the int-or-string spec.cpu and returns it verbatim. A
// missing, empty, or non-positive value means the flavor does not constrain
// CPU.
func parseFlavorCPU(name string, spec map[string]any) (string, error) {
	raw, found, err := unstructured.NestedFieldNoCopy(spec, "cpu")
	if err != nil {
		return "", fmt.Errorf("InstanceType %s has invalid spec.cpu: %w", name, err)
	}
	if !found || raw == nil {
		return "", nil
	}
	switch v := raw.(type) {
	case int64:
		if v <= 0 {
			return "", nil
		}
		return strconv.FormatInt(v, 10), nil
	case float64:
		if v <= 0 {
			return "", nil
		}
		return strconv.FormatInt(int64(v), 10), nil
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return "", nil
		}
		q, err := apiresource.ParseQuantity(s)
		if err != nil {
			return "", fmt.Errorf("InstanceType %s has invalid spec.cpu %q: %w", name, s, err)
		}
		if q.Sign() <= 0 {
			return "", nil
		}
		return s, nil
	default:
		return "", fmt.Errorf("InstanceType %s has invalid spec.cpu %v", name, raw)
	}
}

// parseFlavorRDMA reads spec.rdma, which is an object in the current workspace
// schema and a boolean in the legacy one. An object always enables RDMA; its
// rdma/hca resource count, when declared, is passed through.
func parseFlavorRDMA(name string, spec map[string]any) (bool, int32, error) {
	raw, found, err := unstructured.NestedFieldNoCopy(spec, "rdma")
	if err != nil {
		return false, 0, fmt.Errorf("InstanceType %s has invalid spec.rdma: %w", name, err)
	}
	if !found || raw == nil {
		return false, 0, nil
	}
	switch v := raw.(type) {
	case bool:
		return v, 0, nil
	case map[string]any:
		hca, err := parseRDMAHCA(name, v)
		return true, hca, err
	default:
		return false, 0, fmt.Errorf("InstanceType %s has invalid spec.rdma %v", name, raw)
	}
}

// parseRDMAHCA reads spec.rdma.resources["rdma/hca"], the extended resource
// the workload requests per pod. Zero means the flavor did not declare a count.
func parseRDMAHCA(name string, rdma map[string]any) (int32, error) {
	resources, ok := rdma["resources"].(map[string]any)
	if !ok {
		return 0, nil
	}
	raw, ok := resources["rdma/hca"]
	if !ok || raw == nil {
		return 0, nil
	}
	q, err := apiresource.ParseQuantity(fmt.Sprint(raw))
	if err != nil {
		return 0, fmt.Errorf(
			"InstanceType %s has invalid spec.rdma.resources[rdma/hca] %v: %w", name, raw, err)
	}
	n, ok := q.AsInt64()
	if !ok || n < 0 || n > math.MaxInt32 {
		return 0, fmt.Errorf(
			"InstanceType %s has invalid spec.rdma.resources[rdma/hca] %v: want a non-negative integer",
			name, raw)
	}
	return int32(n), nil
}

// parseFlavorTolerations reads the tolerations list, falling back to the legacy
// singular toleration. Duplicates collapse and entries without a key (which
// would tolerate every taint) are dropped.
func parseFlavorTolerations(spec map[string]any) []corev1.Toleration {
	var out []corev1.Toleration
	if items, found, _ := unstructured.NestedSlice(spec, "tolerations"); found {
		for _, item := range items {
			raw, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if tol := parseToleration(raw); tol != nil {
				out = append(out, *tol)
			}
		}
	}
	if len(out) == 0 {
		if raw, found, _ := unstructured.NestedMap(spec, "toleration"); found {
			if tol := parseToleration(raw); tol != nil {
				out = append(out, *tol)
			}
		}
	}
	return dedupeTolerations(out)
}

// parseToleration converts one InstanceType toleration object.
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

// dedupeTolerations keeps the first occurrence of each distinct toleration.
func dedupeTolerations(in []corev1.Toleration) []corev1.Toleration {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Toleration, 0, len(in))
	for i := range in {
		if !containsToleration(out, &in[i]) {
			out = append(out, in[i])
		}
	}
	return out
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
		if shape.CPU != "" && res.CPU != shape.CPU {
			res.CPU = shape.CPU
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
			res.RDMAHCA = max(shape.RDMAHCA, 1)
			changed = true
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
	// Explicit tolerations come first and win on duplicates; flavor-only
	// entries are appended.
	merged := dedupeTolerations(svc.Spec.Scheduling.Tolerations)
	for i := range shape.Tolerations {
		if !containsToleration(merged, &shape.Tolerations[i]) {
			merged = append(merged, *shape.Tolerations[i].DeepCopy())
		}
	}
	if !tolerationsEqual(merged, svc.Spec.Scheduling.Tolerations) {
		svc.Spec.Scheduling.Tolerations = merged
		changed = true
	}
	return changed
}

func containsToleration(existing []corev1.Toleration, want *corev1.Toleration) bool {
	for i := range existing {
		got := &existing[i]
		// An empty operator means Equal, the API server's default.
		gotOp, wantOp := got.Operator, want.Operator
		if gotOp == "" {
			gotOp = corev1.TolerationOpEqual
		}
		if wantOp == "" {
			wantOp = corev1.TolerationOpEqual
		}
		if got.Key == want.Key && gotOp == wantOp && got.Value == want.Value && got.Effect == want.Effect {
			return true
		}
	}
	return false
}

func tolerationsEqual(a, b []corev1.Toleration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !reflect.DeepEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}

// SchedulingSelector merges the explicit scheduling selector with the GPU
// model implied by the worker resources. Explicit entries win on conflict, and
// a flavor's nodeSelector is already part of the explicit set by the time
// workers render.
func SchedulingSelector(svc *v1.InferenceService, res v1.WorkerResources) map[string]string {
	var out map[string]string
	if len(svc.Spec.Scheduling.NodeSelector) > 0 {
		out = maps.Clone(svc.Spec.Scheduling.NodeSelector)
	}
	if looksLikeGPUProductLabel(res.GPUModel) {
		if out == nil {
			out = map[string]string{}
		}
		if _, explicit := out[gpuProductLabel]; !explicit {
			out[gpuProductLabel] = res.GPUModel
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// gpuProductLabel is the node label NFD stamps with the full accelerator
// product name.
const gpuProductLabel = "nvidia.com/gpu.product"

// looksLikeGPUProductLabel reports whether model can stand as an NFD product
// label value. NFD keeps the vendor's capitalization ("NVIDIA-GeForce-RTX-4090",
// "Tesla-T4"), while workspace flavor slugs are lowercase kebab-case
// ("rtx-4090"). Pinning workers to a slug would produce a selector no node
// carries, so only product-shaped names are derived; otherwise the flavor's own
// nodeSelector, or the user's, decides placement.
func looksLikeGPUProductLabel(model string) bool {
	if model == "" || strings.ContainsAny(model, " \t") {
		return false
	}
	return model != strings.ToLower(model)
}
