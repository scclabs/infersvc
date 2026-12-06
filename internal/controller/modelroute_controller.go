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

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// ModelRouteReconciler compiles ModelRoute resources into Gateway API HTTPRoutes.
type ModelRouteReconciler struct {
	client.Client
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	MaxConcurrentReconciles int
}

func (r *ModelRouteReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var route v1.ModelRoute
	if err := r.Get(ctx, req.NamespacedName, &route); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !route.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	origStatus := route.Status.DeepCopy()
	route.Status.ObservedGeneration = route.Generation
	route.Status.HTTPRouteName = inferpack.HTTPRouteName(route.Name)

	if err := r.validateCrossNamespaceBackends(ctx, &route); err != nil {
		if delErr := r.deleteOwnedHTTPRoute(ctx, &route); delErr != nil {
			return ctrl.Result{}, delErr
		}
		route.Status.Phase = v1.ModelRouteDegraded
		route.Status.Message = err.Error()
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: crossNamespaceDeniedReason,
			Message: err.Error(), ObservedGeneration: route.Generation,
		})
		if !equality.Semantic.DeepEqual(origStatus, &route.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &route)
		}
		return ctrl.Result{}, nil
	}

	httpRoute := inferpack.RenderHTTPRoute(&route)
	applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, &route, httpRoute)
	if err != nil {
		return ctrl.Result{}, err
	}

	route.Status.Phase = v1.ModelRouteReady
	route.Status.Message = ""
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
	if !equality.Semantic.DeepEqual(origStatus, &route.Status) {
		return ctrl.Result{}, r.Status().Update(ctx, &route)
	}
	return ctrl.Result{}, nil
}

func (r *ModelRouteReconciler) validateCrossNamespaceBackends(ctx context.Context, route *v1.ModelRoute) error {
	checkRef := func(ref v1.ObjectRef, role string) error {
		refNS := defaultNamespace(ref.Namespace, route.Namespace)
		if refNS == route.Namespace {
			return nil
		}
		reader := r.reader()
		var targetSvc v1.InferenceService
		var targetObj client.Object
		err := r.Get(ctx, types.NamespacedName{Namespace: refNS, Name: ref.Name}, &targetSvc)
		switch {
		case err == nil:
			targetObj = &targetSvc
		case !apierrors.IsNotFound(err):
			return err
		}
		allowed, authErr := authorizeCrossNamespace(ctx, reader, route.Namespace, v1.GroupVersion.Group,
			"ModelRoute", targetObj, v1.GroupVersion.Group, "InferenceService", refNS, ref.Name)
		if authErr != nil {
			return authErr
		}
		if !allowed {
			// Also accept standard Gateway API ReferenceGrant (HTTPRoute -> Service).
			allowed, authErr = checkReferenceGrants(ctx, reader, route.Namespace, gatewayAPIGroup,
				"HTTPRoute", "", "Service", refNS, ref.Name)
			if authErr != nil {
				return authErr
			}
		}
		if !allowed {
			return fmt.Errorf("cross-namespace %s %s/%s is not authorized by target policy", role, refNS, ref.Name)
		}
		return nil
	}

	for _, b := range route.Spec.Backends {
		if err := checkRef(b.ServiceRef, "backend"); err != nil {
			return err
		}
	}
	if fb := route.Spec.FallbackServiceRef; fb != nil && fb.Name != "" {
		if err := checkRef(*fb, "fallbackServiceRef"); err != nil {
			return err
		}
	}
	return nil
}

func (r *ModelRouteReconciler) deleteOwnedHTTPRoute(ctx context.Context, route *v1.ModelRoute) error {
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(schema.GroupVersionKind{
		Group: gatewayAPIGroup, Version: "v1", Kind: "HTTPRoute",
	})
	err := r.Get(ctx, types.NamespacedName{
		Namespace: route.Namespace, Name: inferpack.HTTPRouteName(route.Name),
	}, existing)
	if isCRDNotInstalled(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(existing, route) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, existing))
}

func (r *ModelRouteReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
}

func (r *ModelRouteReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.ModelRoute{}, builder.WithPredicates(specOrMetaChangedPredicate())).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("modelroute").
		Complete(r)
}
