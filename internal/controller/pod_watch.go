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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

const lastAppliedConfigAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

// CacheOptions restricts the manager's informers to operator-managed workload
// objects (Pods, Deployments, Services, ConfigMaps) and strips ManagedFields,
// last-applied-configuration annotations, and heavy unused Pod/Deployment fields
// to minimize cluster-scale RSS (#70).
func CacheOptions() cache.Options {
	managedSelector := managedPodSelector()
	return cache.Options{
		DefaultTransform: stripCacheMetadata,
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}: {
				Label:     managedSelector,
				Transform: transformCachedPod,
			},
			&appsv1.Deployment{}: {
				Label:     managedSelector,
				Transform: transformCachedDeployment,
			},
			&corev1.Service{}: {
				Label:     managedSelector,
				Transform: stripCacheMetadata,
			},
			&corev1.ConfigMap{}: {
				Label:     managedSelector,
				Transform: stripCacheMetadata,
			},
		},
	}
}

func stripCacheMetadata(obj any) (any, error) {
	if metaObj, ok := obj.(metav1.Object); ok {
		metaObj.SetManagedFields(nil)
		if ann := metaObj.GetAnnotations(); len(ann) > 0 {
			if _, hasLastApplied := ann[lastAppliedConfigAnnotation]; hasLastApplied {
				delete(ann, lastAppliedConfigAnnotation)
				if len(ann) == 0 {
					metaObj.SetAnnotations(nil)
				} else {
					metaObj.SetAnnotations(ann)
				}
			}
		}
	}
	return obj, nil
}

// transformCachedPod discards Spec, Annotations, ManagedFields, and Status
// details other than Phase, retaining only what billingPodPredicate and
// servicesForPod inspect.
func transformCachedPod(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return stripCacheMetadata(obj)
	}
	pod.ManagedFields = nil
	pod.Annotations = nil
	pod.OwnerReferences = nil
	pod.Finalizers = nil
	pod.Spec = corev1.PodSpec{}
	pod.Status = corev1.PodStatus{Phase: pod.Status.Phase}
	return pod, nil
}

// transformCachedDeployment discards the heavy PodTemplateSpec from cached
// Deployments, keeping only metadata, Replicas, and Status.ReadyReplicas.
func transformCachedDeployment(obj any) (any, error) {
	dep, ok := obj.(*appsv1.Deployment)
	if !ok {
		return stripCacheMetadata(obj)
	}
	_, _ = stripCacheMetadata(dep)
	dep.Spec.Template = corev1.PodTemplateSpec{}
	return dep, nil
}

// managedPodSelector matches objects carrying app.kubernetes.io/managed-by=infersvc.
// The key and value are constants with valid label syntax, so NewRequirement cannot fail.
func managedPodSelector() labels.Selector {
	requirement, err := labels.NewRequirement(v1.LabelManagedBy, selection.Equals, []string{v1.ManagedBy})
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
