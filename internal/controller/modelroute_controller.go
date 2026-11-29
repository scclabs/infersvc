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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// ModelRouteReconciler compiles ModelRoute resources into Gateway API HTTPRoutes.
type ModelRouteReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

func (r *ModelRouteReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var route v1.ModelRoute
	if err := r.Get(ctx, req.NamespacedName, &route); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !route.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	route.Status.ObservedGeneration = route.Generation
	route.Status.HTTPRouteName = inferpack.HTTPRouteName(route.Name)
	httpRoute := inferpack.RenderHTTPRoute(&route)
	applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, &route, httpRoute)
	if err != nil {
		return ctrl.Result{}, err
	}

	route.Status.Phase = v1.ModelRouteReady
	reason := "HTTPRouteSynced"
	msg := "Gateway HTTPRoute synchronized"
	if !applied {
		reason = "GatewayAPIAbsent"
		msg = "Gateway API HTTPRoute CRD absent; route metadata validated"
	}
	meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: reason,
		Message: msg, ObservedGeneration: route.Generation,
	})
	return ctrl.Result{}, r.Status().Update(ctx, &route)
}

func (r *ModelRouteReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.ModelRoute{}).
		Named("modelroute").
		Complete(r)
}
