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

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// legacyProjectionLabels are ownership labels written by the platform gateway
// before the operator managed companions itself. Adoption strips them so the
// legacy projector no longer treats the companion as its own.
var legacyProjectionLabels = []string{
	"kubeport.scclabs.dev/managed-by",
	"kubeport.scclabs.dev/parent-kind",
	"kubeport.scclabs.dev/parent-name",
}

const legacyParentGenerationAnnotation = "kubeport.scclabs.dev/parent-generation"

// reconcileCompanions converges the ModelRoute, TokenRateLimitPolicy, and
// LoRABinding companions declared in the InferenceService spec, removes
// companions this service no longer declares, and returns the applied names.
func (r *InferenceServiceReconciler) reconcileCompanions(ctx context.Context, svc *v1.InferenceService) ([]string, error) {
	var applied []string
	if route := inferpack.RenderModelRoute(svc); route != nil {
		if err := r.applyCompanion(ctx, svc, route); err != nil {
			return nil, err
		}
		applied = append(applied, route.Name)
	} else if err := r.deleteCompanion(ctx, svc, &v1.ModelRoute{}, inferpack.ModelRouteCompanionName(svc.Name)); err != nil {
		return nil, err
	}

	if policy := inferpack.RenderTokenRateLimitPolicy(svc); policy != nil {
		if err := r.applyCompanion(ctx, svc, policy); err != nil {
			return nil, err
		}
		applied = append(applied, policy.Name)
	} else if err := r.deleteCompanion(ctx, svc, &v1.TokenRateLimitPolicy{}, inferpack.TokenRateLimitPolicyCompanionName(svc.Name)); err != nil {
		return nil, err
	}

	for _, binding := range inferpack.RenderLoRABindings(svc) {
		if err := r.applyCompanion(ctx, svc, binding); err != nil {
			return nil, err
		}
		applied = append(applied, binding.Name)
	}
	if err := r.deleteStaleLoRABindings(ctx, svc); err != nil {
		return nil, err
	}
	return applied, nil
}

// applyCompanion takes ownership of an existing companion when necessary and
// then server-side applies the rendered object.
func (r *InferenceServiceReconciler) applyCompanion(ctx context.Context, svc *v1.InferenceService, obj client.Object) error {
	if err := r.adoptLegacyCompanion(ctx, svc, obj); err != nil {
		return err
	}
	if err := controllerutil.SetControllerReference(svc, obj, r.Scheme); err != nil {
		return err
	}
	return serverSideApply(ctx, r.Client, obj)
}

// adoptLegacyCompanion converts a companion projected by the platform gateway
// into an operator-owned object. Such objects carry a non-controller
// ownerReference to the same parent and kubeport ownership labels. Kubernetes
// rejects two owner references to the same UID, so the stale entry must be
// removed before the controller reference is set.
//
// The stale entry is replaced by the controller reference in the same patch,
// so the object never becomes visible without an owner. The optimistic lock
// keeps a concurrent writer's ownerReferences from being overwritten by the
// wholesale list replacement of a merge patch.
func (r *InferenceServiceReconciler) adoptLegacyCompanion(ctx context.Context, svc *v1.InferenceService, rendered client.Object) error {
	existing := rendered.DeepCopyObject().(client.Object)
	err := r.Get(ctx, client.ObjectKeyFromObject(rendered), existing)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	before := existing.DeepCopyObject().(client.Object)

	refs := existing.GetOwnerReferences()
	kept := make([]metav1.OwnerReference, 0, len(refs))
	for _, ref := range refs {
		// Only the stale non-controller projection is dropped. The controller
		// reference this service wrote on a previous reconcile is kept, so an
		// already-owned companion never loses its owner between reconciles.
		if ref.UID == svc.UID && (ref.Controller == nil || !*ref.Controller) {
			continue
		}
		kept = append(kept, ref)
	}
	staleDropped := len(kept) != len(refs)
	if staleDropped {
		existing.SetOwnerReferences(kept)
		// Re-add the controller reference in this same write. Dropping the stale
		// entry alone would leave the object ownerless until the server-side
		// apply that follows.
		if err := controllerutil.SetControllerReference(svc, existing, r.Scheme); err != nil {
			return err
		}
	}

	labels := existing.GetLabels()
	if labels != nil {
		for _, key := range legacyProjectionLabels {
			delete(labels, key)
		}
		existing.SetLabels(labels)
	}
	annotations := existing.GetAnnotations()
	if _, ok := annotations[legacyParentGenerationAnnotation]; ok {
		delete(annotations, legacyParentGenerationAnnotation)
		existing.SetAnnotations(annotations)
	}

	if equality.Semantic.DeepEqual(before, existing) {
		return nil
	}
	return r.Patch(ctx, existing, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

// deleteCompanion removes a companion the service no longer declares. Only
// objects this service controls are removed, so user-authored objects with the
// same name survive.
func (r *InferenceServiceReconciler) deleteCompanion(ctx context.Context, svc *v1.InferenceService, obj client.Object, name string) error {
	existing := obj.DeepCopyObject().(client.Object)
	existing.SetName(name)
	existing.SetNamespace(svc.Namespace)
	err := r.Get(ctx, client.ObjectKeyFromObject(existing), existing)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(existing, svc) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, existing))
}

// deleteStaleLoRABindings removes operator-owned bindings whose adapter is no
// longer declared in spec.loras.
func (r *InferenceServiceReconciler) deleteStaleLoRABindings(ctx context.Context, svc *v1.InferenceService) error {
	desired := inferpack.LoRABindingCompanionNames(svc)
	list := &v1.LoRABindingList{}
	key := svc.Namespace + "/" + svc.Name
	if err := r.List(ctx, list, client.MatchingFields{loRABindingBaseIndex: key}); err != nil {
		if !isFieldSelectorUnsupported(err) {
			return err
		}
		if err := r.List(ctx, list, client.InNamespace(svc.Namespace)); err != nil {
			return err
		}
	}
	for i := range list.Items {
		binding := &list.Items[i]
		if _, ok := desired[binding.Name]; ok {
			continue
		}
		if binding.Namespace != svc.Namespace || !metav1.IsControlledBy(binding, svc) ||
			binding.Spec.TargetBaseServiceRef.Name != svc.Name {
			continue
		}
		if err := client.IgnoreNotFound(r.Delete(ctx, binding)); err != nil {
			return err
		}
	}
	return nil
}
