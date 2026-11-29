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
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// RolloutChannelReconciler coordinates RL actor-to-inference rollout weight barriers.
type RolloutChannelReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

func (r *RolloutChannelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var ch v1.RolloutChannel
	if err := r.Get(ctx, req.NamespacedName, &ch); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !ch.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	ch.Status.ObservedGeneration = ch.Generation
	svcNS := ch.Spec.RolloutServiceRef.Namespace
	if svcNS == "" {
		svcNS = ch.Namespace
	}

	var targetSvc v1.InferenceService
	if err := r.Get(ctx, types.NamespacedName{Namespace: svcNS, Name: ch.Spec.RolloutServiceRef.Name}, &targetSvc); err != nil {
		ch.Status.Phase = v1.RolloutChannelFaulted
		ch.Status.Message = fmt.Sprintf("Rollout InferenceService %s/%s not found", svcNS, ch.Spec.RolloutServiceRef.Name)
		meta.SetStatusCondition(&ch.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "TargetNotFound",
			Message: ch.Status.Message, ObservedGeneration: ch.Generation,
		})
		return ctrl.Result{}, r.Status().Update(ctx, &ch)
	}
	if targetSvc.Spec.PoolMode != v1.PoolModeRLRollout {
		ch.Status.Phase = v1.RolloutChannelFaulted
		ch.Status.Message = "Target InferenceService poolMode must be RLRollout"
		meta.SetStatusCondition(&ch.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "InvalidPoolMode",
			Message: ch.Status.Message, ObservedGeneration: ch.Generation,
		})
		return ctrl.Result{}, r.Status().Update(ctx, &ch)
	}

	if ch.Spec.TargetPolicyVersion != "" && ch.Spec.TargetPolicyVersion != ch.Status.ActivePolicyVersion {
		ch.Status.ActivePolicyVersion = ch.Spec.TargetPolicyVersion
		ch.Status.TotalSyncCount++
	}

	payload, _ := json.Marshal(map[string]any{
		"trainTask":     ch.Spec.TrainTaskRef,
		"rolloutPool":   ch.Spec.RolloutServiceRef,
		"protocol":      ch.Spec.Transport.Protocol,
		"policyVersion": ch.Status.ActivePolicyVersion,
	})
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ch.Name + "-rollout",
			Namespace: ch.Namespace,
			Labels:    map[string]string{v1.LabelManagedBy: v1.ManagedBy},
		},
		Data: map[string]string{"channel.json": string(payload)},
	}
	if err := controllerutil.SetControllerReference(&ch, cm, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}
	if err := serverSideApply(ctx, r.Client, cm); err != nil {
		return ctrl.Result{}, err
	}

	ch.Status.Phase = v1.RolloutChannelServing
	ch.Status.Message = ""
	meta.SetStatusCondition(&ch.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: "Serving",
		Message: "Rollout channel synchronized", ObservedGeneration: ch.Generation,
	})
	return ctrl.Result{}, r.Status().Update(ctx, &ch)
}

func (r *RolloutChannelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.RolloutChannel{}).
		Owns(&corev1.ConfigMap{}).
		Named("rolloutchannel").
		Complete(r)
}
