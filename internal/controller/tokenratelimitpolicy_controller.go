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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	rateLimitGatewayIndex   = "spec.targetGatewayRef"
	rateLimitGatewayNSIndex = "spec.targetGatewayNamespace"
)

// TokenRateLimitPolicyReconciler validates rate-limit tiers and materializes ConfigMaps.
type TokenRateLimitPolicyReconciler struct {
	client.Client
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	MaxConcurrentReconciles int
}

func (r *TokenRateLimitPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var policy v1.TokenRateLimitPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !policy.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	origStatus := policy.Status.DeepCopy()
	policy.Status.ObservedGeneration = policy.Generation

	gwNS := defaultNamespace(policy.Spec.TargetGatewayRef.Namespace, policy.Namespace)
	if gwNS != policy.Namespace {
		allowed, err := authorizeCrossNamespaceGateway(ctx, directReader(r.APIReader, r.Client), &policy)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !allowed {
			return ctrl.Result{}, r.markInvalid(ctx, &policy, origStatus, crossNamespaceDeniedReason,
				fmt.Sprintf("Cross-namespace TargetGatewayRef %s/%s is not authorized by target policy",
					gwNS, policy.Spec.TargetGatewayRef.Name))
		}
	}

	cm, err := inferpack.RenderRateLimitConfigMap(&policy)
	if err != nil {
		return ctrl.Result{}, r.markInvalid(ctx, &policy, origStatus, "InvalidPolicy", err.Error())
	}
	if err := applyConfigMapIfChanged(ctx, r.Client, r.Scheme, &policy, cm); err != nil {
		return ctrl.Result{}, err
	}

	policy.Status.Phase = v1.RateLimitPhaseActive
	policy.Status.Message = ""
	policy.Status.ConfigMapName = cm.Name
	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: "Active",
		Message: "Token rate limit policy active", ObservedGeneration: policy.Generation,
	})
	if !equality.Semantic.DeepEqual(origStatus, &policy.Status) {
		return ctrl.Result{}, r.Status().Update(ctx, &policy)
	}
	return ctrl.Result{}, nil
}

func (r *TokenRateLimitPolicyReconciler) markInvalid(
	ctx context.Context,
	policy *v1.TokenRateLimitPolicy,
	origStatus *v1.TokenRateLimitPolicyStatus,
	reason, msg string,
) error {
	var existing corev1.ConfigMap
	err := r.Get(ctx, types.NamespacedName{
		Namespace: policy.Namespace, Name: inferpack.RateLimitConfigMapName(policy.Name),
	}, &existing)
	if err == nil && metav1.IsControlledBy(&existing, policy) {
		if delErr := client.IgnoreNotFound(r.Delete(ctx, &existing)); delErr != nil {
			return delErr
		}
	} else if err != nil && !apierrors.IsNotFound(err) {
		return err
	}

	policy.Status.Phase = v1.RateLimitPhaseInvalid
	policy.Status.Message = msg
	policy.Status.ConfigMapName = ""
	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse, Reason: reason,
		Message: msg, ObservedGeneration: policy.Generation,
	})
	if !equality.Semantic.DeepEqual(origStatus, &policy.Status) {
		return r.Status().Update(ctx, policy)
	}
	return nil
}

func indexRateLimitGateway(obj client.Object) []string {
	policy, ok := obj.(*v1.TokenRateLimitPolicy)
	if !ok {
		return nil
	}
	gwNS := defaultNamespace(policy.Spec.TargetGatewayRef.Namespace, policy.Namespace)
	return []string{gwNS + "/" + policy.Spec.TargetGatewayRef.Name}
}

func indexRateLimitGatewayNamespace(obj client.Object) []string {
	policy, ok := obj.(*v1.TokenRateLimitPolicy)
	if !ok {
		return nil
	}
	gwNS := defaultNamespace(policy.Spec.TargetGatewayRef.Namespace, policy.Namespace)
	if gwNS == policy.Namespace {
		return nil
	}
	return []string{gwNS}
}

func (r *TokenRateLimitPolicyReconciler) policiesForIndex(ctx context.Context, field, value string) []reconcile.Request {
	policies := &v1.TokenRateLimitPolicyList{}
	if err := r.List(ctx, policies, client.MatchingFields{field: value}); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(policies.Items))
	for i := range policies.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: policies.Items[i].Namespace, Name: policies.Items[i].Name,
		}})
	}
	return reqs
}

func (r *TokenRateLimitPolicyReconciler) policiesForGateway(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.policiesForIndex(ctx, rateLimitGatewayIndex, obj.GetNamespace()+"/"+obj.GetName())
}

func (r *TokenRateLimitPolicyReconciler) policiesForReferenceGrant(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.policiesForIndex(ctx, rateLimitGatewayNSIndex, obj.GetNamespace())
}

func (r *TokenRateLimitPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.TokenRateLimitPolicy{}, rateLimitGatewayIndex, indexRateLimitGateway); err != nil {
		return err
	}
	if err := ensureFieldIndex(mgr, &v1.TokenRateLimitPolicy{}, rateLimitGatewayNSIndex, indexRateLimitGatewayNamespace); err != nil {
		return err
	}
	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&v1.TokenRateLimitPolicy{}, builder.WithPredicates(specOrMetaChangedPredicate())).
		Owns(&corev1.ConfigMap{}, builder.WithPredicates(configMapChangedPredicate()))
	bldr = watchFirstInstalledGVK(mgr, bldr, referenceGrantObjectGVKs, r.policiesForReferenceGrant)
	bldr = watchFirstInstalledGVK(mgr, bldr, gatewayGVKs, r.policiesForGateway)
	return bldr.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("tokenratelimitpolicy").
		Complete(r)
}
