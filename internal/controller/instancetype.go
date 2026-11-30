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
	"context"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// resolveInstanceType seeds the worker shape and scheduling constraints from
// spec.instanceTypeRef. The spec is mutated in memory only: the stored object
// keeps the user's bytes, and status records the applied flavor.
func (r *InferenceServiceReconciler) resolveInstanceType(ctx context.Context, svc *v1.InferenceService) error {
	ref := strings.TrimSpace(svc.Spec.InstanceTypeRef)
	if ref == "" {
		svc.Status.InstanceType = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, conditionInstanceTypeReady)
		return nil
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(inferpack.InstanceTypeGVK)
	err := r.reader().Get(ctx, types.NamespacedName{Name: ref}, obj)
	if meta.IsNoMatchError(err) {
		return fmt.Errorf("InstanceType API (workspace.scclabs.dev/v1alpha1) is not installed; "+
			"install the workspace operator or clear spec.instanceTypeRef for %s", ref)
	}
	if err != nil {
		return fmt.Errorf("read InstanceType %s: %w", ref, err)
	}
	shape, err := inferpack.ParseInstanceType(obj)
	if err != nil {
		return err
	}
	inferpack.ApplyInstanceTypeShape(svc, shape)
	svc.Status.InstanceType = ref
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: conditionInstanceTypeReady, Status: metav1.ConditionTrue,
		Reason: "InstanceTypeResolved", Message: "InstanceType " + ref + " applied",
		ObservedGeneration: svc.Generation,
	})
	return nil
}

// conditionInstanceTypeReady reports whether spec.instanceTypeRef resolved.
const conditionInstanceTypeReady = "InstanceTypeReady"

// markInstanceTypeFailed records an unresolvable reference so clients see the
// configuration error instead of a workload rendered from zero values.
func (r *InferenceServiceReconciler) markInstanceTypeFailed(svc *v1.InferenceService, err error) {
	svc.Status.Phase = v1.ServicePhaseDegraded
	svc.Status.Message = err.Error()
	svc.Status.ObservedGeneration = svc.Generation
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: conditionInstanceTypeReady, Status: metav1.ConditionFalse,
		Reason: "InstanceTypeUnavailable", Message: err.Error(), ObservedGeneration: svc.Generation,
	})
}

// servicesForInstanceType maps a flavor change to the InferenceServices that
// reference it. Flavor changes are rare, so a cluster-wide list is cheap.
func (r *InferenceServiceReconciler) servicesForInstanceType(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1.InferenceServiceList{}
	if err := r.List(ctx, list); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		svc := &list.Items[i]
		if strings.TrimSpace(svc.Spec.InstanceTypeRef) != obj.GetName() {
			continue
		}
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: svc.Namespace, Name: svc.Name,
		}})
	}
	return out
}

// reader prefers the direct API reader when one is injected, matching the
// model-resolution path.
func (r *InferenceServiceReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}
