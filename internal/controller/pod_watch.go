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
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// CacheOptions restricts the manager's Pod informer to Pods carrying
// LabelManagedBy. The controller watches Pods so billing segments open and
// close when Pods appear or disappear without a workload status change (#70);
// without the selector every Pod in the cluster would be listed and cached.
// Presence of the label is enough: the operator writes it on every Pod it
// renders. Billing counts still come from APIReader, so a Pod that somehow
// lacks the label is not miscounted, only unable to trigger a reconcile.
func CacheOptions() cache.Options {
	return cache.Options{
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}: {Label: managedPodSelector()},
		},
	}
}

// managedPodSelector matches any Pod carrying LabelManagedBy. The key is a
// constant with valid label syntax, so NewRequirement cannot fail.
func managedPodSelector() labels.Selector {
	requirement, err := labels.NewRequirement(v1.LabelManagedBy, selection.Exists, nil)
	if err != nil {
		panic("build managed Pod selector: " + err.Error())
	}
	return labels.NewSelector().Add(*requirement)
}

// billingPodPredicate keeps Pod event noise out of the reconcile queue. Only a
// Pod that metering could bill (a billing role carrying the service label) is
// interesting, and an update matters only when the phase changed, because the
// count depends on Running or Pending (#70).
func billingPodPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return isBillingPod(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return isBillingPod(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return isBillingPod(e.ObjectNew) && podPhaseChanged(e.ObjectOld, e.ObjectNew)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// isBillingPod reports whether this Pod can change a service's billing base.
// EPP Pods share the service label but only route traffic, and unlabelled Pods
// cannot be mapped back to an InferenceService.
func isBillingPod(obj client.Object) bool {
	podLabels := obj.GetLabels()
	return podLabels[v1.LabelService] != "" && inferpack.IsBillingRole(podLabels[v1.LabelRole])
}

func podPhaseChanged(oldObject, newObject client.Object) bool {
	oldPod, ok := oldObject.(*corev1.Pod)
	if !ok {
		return false
	}
	newPod, ok := newObject.(*corev1.Pod)
	if !ok {
		return false
	}
	return oldPod.Status.Phase != newPod.Status.Phase
}

// servicesForPod maps a Pod back to the InferenceService in its namespace that
// carries its name in LabelService.
func (r *InferenceServiceReconciler) servicesForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	name := obj.GetLabels()[v1.LabelService]
	if name == "" {
		return nil
	}
	log := logf.FromContext(ctx)
	log.V(1).Info("Queued InferenceService for billing Pod event",
		"namespace", obj.GetNamespace(), "pod", obj.GetName(), "service", name)
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name},
	}}
}
