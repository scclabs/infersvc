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
	CPU      string
	Memory   string
	GPUs     int32
	GPUModel string
	// RDMA reports whether the flavor requires the RDMA fabric. RDMAMode says
	// how Pods attach it (HostNetwork, Multus, or IB) and RDMAAnnotations
	// carries the secondary-CNI annotations Multus needs.
	RDMA            bool
	RDMAHCA         int32
	RDMAMode        string
	RDMAAnnotations map[string]string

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
	rdma, err := parseFlavorRDMA(name, spec)
	if err != nil {
		return InstanceTypeShape{}, err
	}
	shape.RDMA, shape.RDMAHCA = rdma.enabled, rdma.hca
	shape.RDMAMode, shape.RDMAAnnotations = rdma.mode, rdma.annotations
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

// flavorRDMA is the RDMA half of a workspace InstanceType: whether the fabric
// is required, how Pods attach it, and the extended resource they request.
type flavorRDMA struct {
	enabled     bool
	hca         int32
	mode        string
	annotations map[string]string
}

// parseFlavorRDMA reads spec.rdma, which is an object in the current workspace
// schema and a boolean in the legacy one. An object always enables RDMA; its
// rdma/hca resource count, mode, and Multus annotations are passed through. The
// legacy boolean predates modes, so it falls back to HostNetwork.
func parseFlavorRDMA(name string, spec map[string]any) (flavorRDMA, error) {
	raw, found, err := unstructured.NestedFieldNoCopy(spec, "rdma")
	if err != nil {
		return flavorRDMA{}, fmt.Errorf("InstanceType %s has invalid spec.rdma: %w", name, err)
	}
	if !found || raw == nil {
		return flavorRDMA{}, nil
	}
	switch v := raw.(type) {
	case bool:
		if !v {
			return flavorRDMA{}, nil
		}
		return flavorRDMA{enabled: true, mode: v1.RDMAModeHostNetwork}, nil
	case map[string]any:
		mode, err := parseRDMAMode(name, v)
		if err != nil {
			return flavorRDMA{}, err
		}
		hca, err := parseRDMAHCA(name, v)
		if err != nil {
			return flavorRDMA{}, err
		}
		annotations, err := parseRDMAAnnotations(name, v)
		if err != nil {
			return flavorRDMA{}, err
		}
		return flavorRDMA{enabled: true, hca: hca, mode: mode, annotations: annotations}, nil
	default:
		return flavorRDMA{}, fmt.Errorf("InstanceType %s has invalid spec.rdma %v", name, raw)
	}
}

// parseRDMAMode reads spec.rdma.mode, defaulting to HostNetwork when omitted.
// The workspace CRD documents HostNetwork, Multus, and IB; anything else would
// render a Pod networking shape this operator cannot honor.
func parseRDMAMode(name string, rdma map[string]any) (string, error) {
	raw, _, err := unstructured.NestedString(rdma, "mode")
	if err != nil {
		return "", fmt.Errorf("InstanceType %s has invalid spec.rdma.mode: %w", name, err)
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", strings.ToLower(v1.RDMAModeHostNetwork):
		return v1.RDMAModeHostNetwork, nil
	case strings.ToLower(v1.RDMAModeMultus):
		return v1.RDMAModeMultus, nil
	case strings.ToLower(v1.RDMAModeIB):
		return v1.RDMAModeIB, nil
	default:
		return "", fmt.Errorf(
			"InstanceType %s has invalid spec.rdma.mode %q: want %s, %s, or %s",
			name, raw, v1.RDMAModeHostNetwork, v1.RDMAModeMultus, v1.RDMAModeIB)
	}
}

// parseRDMAAnnotations reads spec.rdma.annotations, which the workspace schema
// only allows for Multus. Rendering ignores them for the other modes.
func parseRDMAAnnotations(name string, rdma map[string]any) (map[string]string, error) {
	if _, found, _ := unstructured.NestedFieldNoCopy(rdma, "annotations"); !found {
		return nil, nil
	}
	annotations, found, err := unstructured.NestedStringMap(rdma, "annotations")
	if err != nil {
		return nil, fmt.Errorf("InstanceType %s has invalid spec.rdma.annotations: %w", name, err)
	}
	if !found || len(annotations) == 0 {
		return nil, nil
	}
	return annotations, nil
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
	// encoding/json decodes numbers as float64 and the API server's unstructured
	// conversion as int64; both carry the same integer. A malformed value is
	// ignored rather than guessed at, which keeps the toleration itself.
	switch seconds := raw["tolerationSeconds"].(type) {
	case int64:
		tol.TolerationSeconds = &seconds
	case float64:
		if seconds == math.Trunc(seconds) {
			n := int64(seconds)
			tol.TolerationSeconds = &n
		}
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
// undeclared, in which case the flavor fills it in. WorkerResources carries a
// map, so it is compared deeply.
func inheritsFlavor(res v1.WorkerResources) bool {
	return reflect.DeepEqual(res, v1.WorkerResources{}) || reflect.DeepEqual(res, defaultWorkerResources)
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

	// The RDMA mode and its Multus annotations describe the flavor's fabric,
	// not a pool's compute shape, so every worker gets them even when a pool
	// declared its own resources. Explicit values still win.
	targets := []*v1.WorkerResources{&svc.Spec.Topology.ResourcesPerWorker}
	if prefill := svc.Spec.Topology.PrefillPool; prefill != nil {
		targets = append(targets, &prefill.ResourcesPerWorker)
	}
	if decode := svc.Spec.Topology.DecodePool; decode != nil {
		targets = append(targets, &decode.ResourcesPerWorker)
	}
	for _, res := range targets {
		if shape.RDMAMode != "" && res.RDMAMode == "" {
			res.RDMAMode = shape.RDMAMode
			changed = true
		}
		merged := mergeRDMAAnnotations(res.RDMAAnnotations, shape.RDMAAnnotations)
		if !maps.Equal(merged, res.RDMAAnnotations) {
			res.RDMAAnnotations = merged
			changed = true
		}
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

// mergeRDMAAnnotations lays the flavor's Multus annotations under the ones
// already on the worker shape, which win on conflict.
func mergeRDMAAnnotations(existing, flavor map[string]string) map[string]string {
	if len(flavor) == 0 {
		return existing
	}
	merged := make(map[string]string, len(flavor)+len(existing))
	maps.Copy(merged, flavor)
	maps.Copy(merged, existing)
	return merged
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
