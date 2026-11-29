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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// TokenRateLimitPolicyReconciler validates rate-limit tiers and materializes ConfigMaps.
type TokenRateLimitPolicyReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

func (r *TokenRateLimitPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var policy v1.TokenRateLimitPolicy
	if err := r.Get(ctx, req.NamespacedName, &policy); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !policy.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	policy.Status.ObservedGeneration = policy.Generation
	cm, err := inferpack.RenderRateLimitConfigMap(&policy)
	if err != nil {
		policy.Status.Phase = v1.RateLimitPhaseInvalid
		policy.Status.Message = err.Error()
		meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "InvalidPolicy",
			Message: err.Error(), ObservedGeneration: policy.Generation,
		})
		return ctrl.Result{}, r.Status().Update(ctx, &policy)
	}
	if err := controllerutil.SetControllerReference(&policy, cm, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}
	if err := serverSideApply(ctx, r.Client, cm); err != nil {
		return ctrl.Result{}, err
	}

	policy.Status.Phase = v1.RateLimitPhaseActive
	policy.Status.Message = ""
	policy.Status.ConfigMapName = cm.Name
	meta.SetStatusCondition(&policy.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: "Active",
		Message: "Token rate limit policy active", ObservedGeneration: policy.Generation,
	})
	return ctrl.Result{}, r.Status().Update(ctx, &policy)
}

func (r *TokenRateLimitPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.TokenRateLimitPolicy{}).
		Owns(&corev1.ConfigMap{}).
		Named("tokenratelimitpolicy").
		Complete(r)
}
