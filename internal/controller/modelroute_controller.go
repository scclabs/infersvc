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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/metrics"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	modelRouteServiceIndex  = "spec.referencedServices"
	modelRouteTargetNSIndex = "spec.targetNamespaces"
)

// ModelRouteReconciler compiles ModelRoute resources into Gateway API HTTPRoutes.
type ModelRouteReconciler struct {
	client.Client
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	Recorder                events.EventRecorder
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

	if err := inferpack.ValidateModelRoute(&route); err != nil {
		if delErr := r.deleteOwnedHTTPRoute(ctx, &route); delErr != nil {
			return ctrl.Result{}, delErr
		}
		route.Status.Phase = v1.ModelRouteDegraded
		route.Status.Message = err.Error()
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "InvalidSpec",
			Message: err.Error(), ObservedGeneration: route.Generation,
		})
		recordEvent(r.Recorder, &route, corev1.EventTypeWarning, "InvalidSpec", "ValidateSpec", err.Error())
		metrics.ReconcileErrors.WithLabelValues("modelroute", "InvalidSpec").Inc()
		if !equality.Semantic.DeepEqual(origStatus, &route.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &route)
		}
		return ctrl.Result{}, nil
	}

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
		recordEvent(r.Recorder, &route, corev1.EventTypeWarning, crossNamespaceDeniedReason, "Authorize", err.Error())
		metrics.ReconcileErrors.WithLabelValues("modelroute", crossNamespaceDeniedReason).Inc()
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
			// Also accept standard Gateway API ReferenceGrant (HTTPRoute -> Service or InferencePool).
			allowed, authErr = checkReferenceGrants(ctx, reader, route.Namespace, gatewayAPIGroup,
				"HTTPRoute", "", "Service", refNS, ref.Name)
			if authErr != nil {
				return authErr
			}
		}
		if !allowed {
			allowed, authErr = checkReferenceGrants(ctx, reader, route.Namespace, gatewayAPIGroup,
				"HTTPRoute", inferpack.InferencePoolGroup, "InferencePool", refNS, inferpack.InferencePoolName(ref.Name))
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

func indexModelRouteServices(obj client.Object) []string {
	route, ok := obj.(*v1.ModelRoute)
	if !ok {
		return nil
	}
	seen := make(map[string]struct{}, len(route.Spec.Backends)+1)
	keys := make([]string, 0, len(route.Spec.Backends)+1)
	addRef := func(ref v1.ObjectRef) {
		if ref.Name == "" {
			return
		}
		key := defaultNamespace(ref.Namespace, route.Namespace) + "/" + ref.Name
		if _, exists := seen[key]; !exists {
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	for _, b := range route.Spec.Backends {
		addRef(b.ServiceRef)
	}
	if fb := route.Spec.FallbackServiceRef; fb != nil {
		addRef(*fb)
	}
	return keys
}

func indexModelRouteTargetNamespaces(obj client.Object) []string {
	route, ok := obj.(*v1.ModelRoute)
	if !ok {
		return nil
	}
	seen := make(map[string]struct{}, len(route.Spec.Backends)+1)
	namespaces := make([]string, 0, len(route.Spec.Backends)+1)
	addNS := func(ref v1.ObjectRef) {
		if ref.Name == "" {
			return
		}
		ns := defaultNamespace(ref.Namespace, route.Namespace)
		if ns == route.Namespace {
			return
		}
		if _, exists := seen[ns]; !exists {
			seen[ns] = struct{}{}
			namespaces = append(namespaces, ns)
		}
	}
	for _, b := range route.Spec.Backends {
		addNS(b.ServiceRef)
	}
	if fb := route.Spec.FallbackServiceRef; fb != nil {
		addNS(*fb)
	}
	return namespaces
}

func (r *ModelRouteReconciler) routesForIndex(ctx context.Context, field, value string) []reconcile.Request {
	routes := &v1.ModelRouteList{}
	if err := r.List(ctx, routes, client.MatchingFields{field: value}); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(routes.Items))
	for i := range routes.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: routes.Items[i].Namespace, Name: routes.Items[i].Name,
		}})
	}
	return reqs
}

func (r *ModelRouteReconciler) routesForService(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.routesForIndex(ctx, modelRouteServiceIndex, obj.GetNamespace()+"/"+obj.GetName())
}

func (r *ModelRouteReconciler) routesForReferenceGrant(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.routesForIndex(ctx, modelRouteTargetNSIndex, obj.GetNamespace())
}

func (r *ModelRouteReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.ModelRoute{}, modelRouteServiceIndex, indexModelRouteServices); err != nil {
		return err
	}
	if err := ensureFieldIndex(mgr, &v1.ModelRoute{}, modelRouteTargetNSIndex, indexModelRouteTargetNamespaces); err != nil {
		return err
	}
	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&v1.ModelRoute{}, builder.WithPredicates(specOrMetaChangedPredicate())).
		Watches(&v1.InferenceService{},
			handler.EnqueueRequestsFromMapFunc(r.routesForService),
			builder.WithPredicates(specOrMetaChangedPredicate()))
	bldr = watchFirstInstalledGVK(mgr, bldr, referenceGrantObjectGVKs, r.routesForReferenceGrant)
	return bldr.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("modelroute").
		Complete(r)
}
