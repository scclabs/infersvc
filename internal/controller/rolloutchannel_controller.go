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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/metrics"
	"github.com/scclabs/infersvc/internal/rollout"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	rolloutChannelServiceIndex = "spec.rolloutServiceRef"
	rolloutProtocolNCCL        = "nccl-rdma"
	rolloutProtocolNIXL        = "nixl-rdma"
)

// RolloutChannelReconciler coordinates RL actor-to-inference rollout weight barriers.
type RolloutChannelReconciler struct {
	client.Client
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	Recorder                events.EventRecorder
	Coordinator             rollout.Coordinator
	MaxConcurrentReconciles int
}

func (r *RolloutChannelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var ch v1.RolloutChannel
	if err := r.Get(ctx, req.NamespacedName, &ch); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !ch.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	origStatus := ch.Status.DeepCopy()
	ch.Status.ObservedGeneration = ch.Generation

	if ch.Spec.Transport.DrainTimeoutSeconds < 0 {
		return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, "InvalidTransport",
			"spec.transport.drainTimeoutSeconds must be non-negative")
	}
	if p := ch.Spec.Transport.Protocol; p != "" && p != rolloutProtocolNCCL && p != rolloutProtocolNIXL {
		return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, "InvalidTransport",
			fmt.Sprintf("Unsupported rollout transport protocol %q", p))
	}

	trainNS := defaultNamespace(ch.Spec.TrainTaskRef.Namespace, ch.Namespace)
	if trainNS != ch.Namespace {
		trainGroup := ch.Spec.TrainTaskAPIGroup
		if trainGroup == "" {
			trainGroup = trainJobAPIGroup
		}
		trainKind := ch.Spec.TrainTaskKind
		if trainKind == "" {
			trainKind = "TrainTask"
		}
		allowed, err := checkReferenceGrants(ctx, r.reader(), ch.Namespace, v1.GroupVersion.Group,
			"RolloutChannel", trainGroup, trainKind, trainNS, ch.Spec.TrainTaskRef.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !allowed {
			return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, crossNamespaceDeniedReason,
				fmt.Sprintf("Cross-namespace TrainTaskRef %s/%s is not authorized by target policy",
					trainNS, ch.Spec.TrainTaskRef.Name))
		}
	}

	svcNS := defaultNamespace(ch.Spec.RolloutServiceRef.Namespace, ch.Namespace)
	var targetSvc v1.InferenceService
	if err := r.Get(ctx, types.NamespacedName{Namespace: svcNS, Name: ch.Spec.RolloutServiceRef.Name}, &targetSvc); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		if svcNS != ch.Namespace {
			allowed, authErr := checkReferenceGrants(ctx, r.reader(), ch.Namespace, v1.GroupVersion.Group,
				"RolloutChannel", v1.GroupVersion.Group, "InferenceService", svcNS, ch.Spec.RolloutServiceRef.Name)
			if authErr != nil {
				return ctrl.Result{}, authErr
			}
			if !allowed {
				return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, crossNamespaceDeniedReason,
					fmt.Sprintf("Cross-namespace RolloutServiceRef %s/%s is not authorized by target policy",
						svcNS, ch.Spec.RolloutServiceRef.Name))
			}
		}
		return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, "TargetNotFound",
			fmt.Sprintf("Rollout InferenceService %s/%s not found", svcNS, ch.Spec.RolloutServiceRef.Name))
	}

	if svcNS != ch.Namespace {
		allowed, err := authorizeCrossNamespace(ctx, r.reader(), ch.Namespace, v1.GroupVersion.Group,
			"RolloutChannel", &targetSvc, v1.GroupVersion.Group, "InferenceService", svcNS, targetSvc.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !allowed {
			return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, crossNamespaceDeniedReason,
				fmt.Sprintf("Cross-namespace RolloutServiceRef %s/%s is not authorized by target policy",
					svcNS, targetSvc.Name))
		}
	}

	if targetSvc.Spec.PoolMode != v1.PoolModeRLRollout {
		return ctrl.Result{}, r.faultChannel(ctx, &ch, origStatus, "InvalidPoolMode",
			"Target InferenceService poolMode must be RLRollout")
	}

	protocol := ch.Spec.Transport.Protocol
	if protocol == "" {
		protocol = rolloutProtocolNCCL
	}

	if ch.Spec.TargetPolicyVersion != "" && ch.Spec.TargetPolicyVersion != ch.Status.ActivePolicyVersion {
		res, done, err := r.advanceRolloutSync(ctx, &ch, origStatus, svcNS, protocol)
		if err != nil || !done {
			return res, err
		}
	}

	payload, _ := json.Marshal(map[string]any{
		"trainTask":     v1.ObjectRef{Namespace: trainNS, Name: ch.Spec.TrainTaskRef.Name},
		"rolloutPool":   v1.ObjectRef{Namespace: svcNS, Name: ch.Spec.RolloutServiceRef.Name},
		"protocol":      protocol,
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
	if err := applyConfigMapIfChanged(ctx, r.Client, r.Scheme, &ch, cm); err != nil {
		return ctrl.Result{}, err
	}

	ch.Status.Phase = v1.RolloutChannelServing
	ch.Status.Message = ""
	meta.SetStatusCondition(&ch.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: "Serving",
		Message: "Rollout channel synchronized", ObservedGeneration: ch.Generation,
	})
	if !equality.Semantic.DeepEqual(origStatus, &ch.Status) {
		return ctrl.Result{}, r.Status().Update(ctx, &ch)
	}
	return ctrl.Result{}, nil
}

func (r *RolloutChannelReconciler) advanceRolloutSync(
	ctx context.Context,
	ch *v1.RolloutChannel,
	origStatus *v1.RolloutChannelStatus,
	svcNS, protocol string,
) (ctrl.Result, bool, error) {
	coord := r.Coordinator
	if coord == nil {
		coord = rollout.NoopCoordinator{}
	}
	flushKV := true
	if ch.Spec.Transport.FlushEPPAndEngineKVCache != nil {
		flushKV = *ch.Spec.Transport.FlushEPPAndEngineKVCache
	}
	syncReq := rollout.SyncRequest{
		Namespace:                svcNS,
		RolloutServiceName:       ch.Spec.RolloutServiceRef.Name,
		EngineEndpoint:           fmt.Sprintf("http://%s.%s.svc:%d", ch.Spec.RolloutServiceRef.Name, svcNS, inferpack.DefaultServingPort),
		Protocol:                 protocol,
		TargetPolicyVersion:      ch.Spec.TargetPolicyVersion,
		DrainTimeout:             time.Duration(ch.Spec.Transport.DrainTimeoutSeconds) * time.Second,
		AbortInFlightOnTimeout:   ch.Spec.Transport.AbortInFlightOnTimeout,
		FlushEPPAndEngineKVCache: flushKV,
	}
	started := time.Now()
	_, isNoop := coord.(rollout.NoopCoordinator)
	if !isNoop {
		switch ch.Status.Phase {
		case "", v1.RolloutChannelIdle, v1.RolloutChannelServing, v1.RolloutChannelFaulted:
			ch.Status.Phase = v1.RolloutChannelDraining
			ch.Status.Message = "Draining in-flight requests"
			if err := coord.Drain(ctx, syncReq); err != nil {
				return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "DrainFailed", err.Error())
			}
			ch.Status.Phase = v1.RolloutChannelSyncingWeights
			ch.Status.Message = "Syncing weights to rollout pool"
			if !equality.Semantic.DeepEqual(origStatus, &ch.Status) {
				if err := r.Status().Update(ctx, ch); err != nil {
					return ctrl.Result{}, false, err
				}
			}
			return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, false, nil
		case v1.RolloutChannelDraining, v1.RolloutChannelSyncingWeights:
			if err := coord.SyncWeights(ctx, syncReq); err != nil {
				return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "WeightSyncFailed", err.Error())
			}
			ch.Status.Phase = v1.RolloutChannelFlushingCache
			ch.Status.Message = "Flushing engine and EPP KV cache"
			if !equality.Semantic.DeepEqual(origStatus, &ch.Status) {
				if err := r.Status().Update(ctx, ch); err != nil {
					return ctrl.Result{}, false, err
				}
			}
			return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, false, nil
		case v1.RolloutChannelFlushingCache:
			if err := coord.FlushCache(ctx, syncReq); err != nil {
				return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "CacheFlushFailed", err.Error())
			}
		}
	} else {
		if err := coord.Drain(ctx, syncReq); err != nil {
			return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "DrainFailed", err.Error())
		}
		if err := coord.SyncWeights(ctx, syncReq); err != nil {
			return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "WeightSyncFailed", err.Error())
		}
		if err := coord.FlushCache(ctx, syncReq); err != nil {
			return ctrl.Result{}, false, r.faultChannel(ctx, ch, origStatus, "CacheFlushFailed", err.Error())
		}
	}
	ch.Status.ActivePolicyVersion = ch.Spec.TargetPolicyVersion
	ch.Status.TotalSyncCount++
	ch.Status.LastSyncDurationMilliseconds = time.Since(started).Milliseconds()
	recordEvent(r.Recorder, ch, corev1.EventTypeNormal, "PolicySynced", "SyncWeights",
		fmt.Sprintf("Synchronized rollout policy version %s", ch.Status.ActivePolicyVersion))
	return ctrl.Result{}, true, nil
}

func (r *RolloutChannelReconciler) faultChannel(
	ctx context.Context,
	ch *v1.RolloutChannel,
	origStatus *v1.RolloutChannelStatus,
	reason, msg string,
) error {
	var existing corev1.ConfigMap
	err := r.Get(ctx, types.NamespacedName{Namespace: ch.Namespace, Name: ch.Name + "-rollout"}, &existing)
	if err == nil && metav1.IsControlledBy(&existing, ch) {
		if delErr := client.IgnoreNotFound(r.Delete(ctx, &existing)); delErr != nil {
			return delErr
		}
	} else if err != nil && !apierrors.IsNotFound(err) {
		return err
	}

	ch.Status.Phase = v1.RolloutChannelFaulted
	ch.Status.Message = msg
	meta.SetStatusCondition(&ch.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse, Reason: reason,
		Message: msg, ObservedGeneration: ch.Generation,
	})
	recordEvent(r.Recorder, ch, corev1.EventTypeWarning, reason, "Reconcile", msg)
	metrics.ReconcileErrors.WithLabelValues("rolloutchannel", reason).Inc()
	if !equality.Semantic.DeepEqual(origStatus, &ch.Status) {
		return r.Status().Update(ctx, ch)
	}
	return nil
}

func (r *RolloutChannelReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
}

func indexRolloutChannelService(obj client.Object) []string {
	ch, ok := obj.(*v1.RolloutChannel)
	if !ok {
		return nil
	}
	ns := defaultNamespace(ch.Spec.RolloutServiceRef.Namespace, ch.Namespace)
	return []string{ns + "/" + ch.Spec.RolloutServiceRef.Name}
}

func (r *RolloutChannelReconciler) channelsForService(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1.RolloutChannelList{}
	key := obj.GetNamespace() + "/" + obj.GetName()
	if err := r.List(ctx, list, client.MatchingFields{rolloutChannelServiceIndex: key}); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: list.Items[i].Namespace, Name: list.Items[i].Name,
		}})
	}
	return reqs
}

func (r *RolloutChannelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.RolloutChannel{}, rolloutChannelServiceIndex, indexRolloutChannelService); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.RolloutChannel{}, builder.WithPredicates(specOrMetaChangedPredicate())).
		Owns(&corev1.ConfigMap{}, builder.WithPredicates(configMapChangedPredicate())).
		Watches(&v1.InferenceService{},
			handler.EnqueueRequestsFromMapFunc(r.channelsForService),
			builder.WithPredicates(specOrMetaChangedPredicate())).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("rolloutchannel").
		Complete(r)
}
