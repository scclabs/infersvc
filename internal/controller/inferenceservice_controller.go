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
	"slices"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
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
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// InferenceServiceReconciler compiles InferenceService objects into workloads, llm-d objects, and autoscalers.
type InferenceServiceReconciler struct {
	client.Client
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	Now                     func() time.Time
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=infer.scclabs.dev,resources=inferenceservices;rolloutchannels,verbs=get;list;watch
// +kubebuilder:rbac:groups=infer.scclabs.dev,resources=lorabindings;modelroutes;tokenratelimitpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infer.scclabs.dev,resources=inferenceservices/status;lorabindings/status;rolloutchannels/status;modelroutes/status;tokenratelimitpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.x-k8s.io,resources=inferenceobjectives;inferencemodelrewrites,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods;namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=autoscaling,resources=horizontalpodautoscalers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=leaderworkerset.x-k8s.io,resources=leaderworkersets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.k8s.io,resources=inferencepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=keda.sh,resources=scaledobjects,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways;referencegrants,verbs=get;list;watch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=modelartifacts;modelcaches,verbs=get;list;watch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch

func (r *InferenceServiceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var svc v1.InferenceService
	if err := r.Get(ctx, req.NamespacedName, &svc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !svc.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	origStatus := svc.Status.DeepCopy()
	now := r.now()

	// The flavor seeds the worker shape and scheduling in memory only, so an
	// unresolvable reference degrades the service instead of rendering workers
	// with default sizes that ignore the requested hardware.
	if err := r.resolveInstanceType(ctx, &svc); err != nil {
		r.markInstanceTypeFailed(&svc, err)
		if !equalServiceStatus(origStatus, &svc.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &svc)
		}
		return ctrl.Result{}, nil
	}

	if err := inferpack.ValidateInferenceService(&svc); err != nil {
		svc.Status.Phase = v1.ServicePhaseDegraded
		svc.Status.Message = err.Error()
		svc.Status.ObservedGeneration = svc.Generation
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "InvalidSpec",
			Message: err.Error(), ObservedGeneration: svc.Generation,
		})
		if !equalServiceStatus(origStatus, &svc.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &svc)
		}
		return ctrl.Result{}, nil
	}

	resolved, err := r.resolveModelMount(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	mount, cacheReady, cacheReason, cacheMsg := resolved.Mount, resolved.Ready, resolved.Reason, resolved.Message

	svc.Status.ObservedGeneration = svc.Generation
	svc.Status.ActiveModelDigest = mount.ActiveDigest
	svc.Status.BoundModelCache = mount.BoundCache
	svc.Status.InferencePoolName = inferpack.InferencePoolName(svc.Name)
	svc.Status.EPPServiceEndpoint = inferpack.EPPServiceEndpoint(&svc)
	svc.Status.CurrentRevision = inferpack.RevisionHash(&svc)

	// Status and metering count Pods, not workload replicas: a MultiNode
	// LeaderWorkerSet replica is a whole group of Pods (#64).
	desiredPods := inferpack.ComputeDesiredPods(&svc)
	svc.Status.DesiredReplicas = desiredPods

	topo := inferpack.EffectiveTopology(svc.Spec.Topology)
	// A service that has never started must not hold GPUs while its model is
	// still warming up, so its workloads are rendered only once the ModelCache
	// is Ready (issue #24). A service that is already running keeps its
	// workloads reconciled and billed when the cache is rebuilt.
	hasWorkloads := false
	if !cacheReady {
		hasWorkloads, err = r.hasServingWorkloads(ctx, &svc, topo, mount)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	var readyReplicas int32
	if cacheReady || hasWorkloads {
		readyReplicas, err = r.reconcileWorkloads(ctx, &svc, topo, mount)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	poolApplied, poolErr, err := r.reconcileEPPAndAutoscaling(ctx, &svc, topo, now)
	if err != nil {
		return ctrl.Result{}, err
	}

	companions, err := r.reconcileCompanions(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: "CompanionsReady", Status: metav1.ConditionTrue, Reason: "CompanionsSynced",
		Message: companionSummary(companions), ObservedGeneration: svc.Generation,
	})

	activeLoRAs, err := r.countActiveLoRAs(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	svc.Status.ActiveLoRABindings = activeLoRAs
	svc.Status.ReadyReplicas = readyReplicas

	// Billing follows the Pods metering charges for: the ones that actually
	// exist and hold GPUs (#65). A stopped service bills nothing even while its
	// Pods are still terminating.
	var billingPods int32
	if svc.Spec.DesiredState != v1.DesiredStateStopped {
		billingPods, err = r.countBillingPods(ctx, &svc)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	r.updateServiceStatus(&svc, poolApplied, poolErr, cacheReady, cacheReason, cacheMsg, readyReplicas, desiredPods, billingPods, now)

	if !equalServiceStatus(origStatus, &svc.Status) {
		if err := r.Status().Update(ctx, &svc); err != nil {
			return ctrl.Result{}, err
		}
		log.V(1).Info("Updated InferenceService status", "name", svc.Name, "phase", svc.Status.Phase)
	}
	// The status already records the failure; returning it requeues with backoff.
	if poolErr != nil {
		return ctrl.Result{}, fmt.Errorf("apply InferencePool %s: %w", inferpack.InferencePoolName(svc.Name), poolErr)
	}
	return ctrl.Result{}, nil
}

func (r *InferenceServiceReconciler) reconcileWorkloads(
	ctx context.Context,
	svc *v1.InferenceService,
	topo v1.TopologyMode,
	mount inferpack.ModelMountSpec,
) (int32, error) {
	if topo == v1.TopologyMultiNode {
		// Drop the pre-rename object before applying the new one: it still holds
		// the GPUs the new group needs (#73).
		if err := r.deleteLegacyLeaderWorkerSet(ctx, svc); err != nil {
			return 0, err
		}
		lws, err := inferpack.RenderLeaderWorkerSet(svc, mount)
		if err != nil {
			return 0, err
		}
		applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, lws)
		if err != nil {
			return 0, err
		}
		if !applied {
			return 0, nil
		}
		groups, err := r.leaderWorkerSetReadyGroups(ctx, lws)
		if err != nil {
			return 0, err
		}
		// LeaderWorkerSet counts ready groups; status and billing count Pods.
		return groups * inferpack.LeaderWorkerGroupSize(svc), nil
	}

	var readyReplicas int32
	for _, dep := range inferpack.RenderDeployments(svc, mount) {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, dep); err != nil {
			return 0, err
		}
		var cur appsv1.Deployment
		if err := r.Get(ctx, types.NamespacedName{Namespace: dep.Namespace, Name: dep.Name}, &cur); err == nil {
			readyReplicas += cur.Status.ReadyReplicas
		}
	}
	if svc.Spec.Rollout == nil || svc.Spec.Rollout.Strategy != v1.RolloutCanary ||
		svc.Spec.Rollout.CanaryWeight == 0 || svc.Spec.Rollout.Action == "rollback" {
		var canary appsv1.Deployment
		if err := r.Get(ctx, types.NamespacedName{Name: svc.Name + "-canary", Namespace: svc.Namespace}, &canary); err == nil {
			if metav1.IsControlledBy(&canary, svc) {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, &canary)); delErr != nil {
					return 0, delErr
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return 0, err
		}
		svc.Status.CanaryRevision = ""
	} else {
		svc.Status.CanaryRevision = inferpack.RevisionHash(svc) + "-canary"
	}
	return readyReplicas, nil
}

// reconcileEPPAndAutoscaling applies the serving Service, EPP, the InferencePool
// and the autoscaler. An InferencePool apply failure is returned as poolErr, not
// err, so the caller can record it in InferencePoolReady; err is reserved for
// failures that stop the reconcile.
func (r *InferenceServiceReconciler) reconcileEPPAndAutoscaling(
	ctx context.Context,
	svc *v1.InferenceService,
	topo v1.TopologyMode,
	now time.Time,
) (poolApplied bool, poolErr error, err error) {
	servingSvc := inferpack.RenderServingService(svc)
	if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, servingSvc); err != nil {
		return false, nil, err
	}

	// The EPP runs as its own ServiceAccount with a namespaced read-only Role (#49). Apply
	// them before the Deployment that references the ServiceAccount.
	eppSA := inferpack.RenderEPPServiceAccount(svc)
	eppRole := inferpack.RenderEPPRole(svc)
	eppRB := inferpack.RenderEPPRoleBinding(svc)
	for _, obj := range []client.Object{eppSA, eppRole, eppRB} {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, obj); err != nil {
			return false, nil, err
		}
	}

	eppDep := inferpack.RenderEPPDeployment(svc)
	if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, eppDep); err != nil {
		return false, nil, err
	}

	eppSvc := inferpack.RenderEPPService(svc)
	if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, eppSvc); err != nil {
		return false, nil, err
	}

	poolApplied, poolErr = inferencePoolApplyResult(
		applyOwned(ctx, r.Client, r.Scheme, svc, inferpack.RenderInferencePool(svc)))

	if so := inferpack.RenderScaledObject(svc, svc.Name, now); so != nil {
		kedaApplied, kedaErr := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, so)
		if kedaErr != nil {
			return poolApplied, poolErr, kedaErr
		}
		if !kedaApplied && topo == v1.TopologySingleNode {
			if err := r.applyHPAFallback(ctx, svc, now); err != nil {
				return poolApplied, poolErr, err
			}
		}
	} else if topo == v1.TopologySingleNode {
		if err := r.applyHPAFallback(ctx, svc, now); err != nil {
			return poolApplied, poolErr, err
		}
	}
	return poolApplied, poolErr, nil
}

func (r *InferenceServiceReconciler) applyHPAFallback(ctx context.Context, svc *v1.InferenceService, now time.Time) error {
	hpa := inferpack.RenderHPA(svc, svc.Name, now)
	if hpa == nil {
		return nil
	}
	return applyOwnedTyped(ctx, r.Client, r.Scheme, svc, hpa)
}

// leaderWorkerSetReadyGroups reads the applied LeaderWorkerSet's
// .status.readyReplicas, which counts groups ("number of groups that are in ready
// state"), not Pods. The direct reader bypasses the informer cache so a value
// written right after apply is observed.
func (r *InferenceServiceReconciler) leaderWorkerSetReadyGroups(
	ctx context.Context,
	lws *unstructured.Unstructured,
) (int32, error) {
	cur := &unstructured.Unstructured{}
	cur.SetGroupVersionKind(lws.GroupVersionKind())
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(lws), cur); err != nil {
		// An LWS that disappeared between apply and read has no ready groups yet.
		if isCRDNotInstalled(err) {
			return 0, nil
		}
		return 0, err
	}
	groups, _, err := unstructured.NestedInt64(cur.Object, "status", "readyReplicas")
	if err != nil {
		return 0, err
	}
	return int32(groups), nil
}

// hasServingWorkloads reports whether the workloads this service renders already
// exist. A service without them has never started; one with them is running and
// must keep being reconciled and billed while its ModelCache is not Ready.
func (r *InferenceServiceReconciler) hasServingWorkloads(
	ctx context.Context,
	svc *v1.InferenceService,
	topo v1.TopologyMode,
	mount inferpack.ModelMountSpec,
) (bool, error) {
	if topo == v1.TopologyMultiNode {
		lws, err := inferpack.RenderLeaderWorkerSet(svc, mount)
		if err != nil {
			return false, err
		}
		cur := &unstructured.Unstructured{}
		cur.SetGroupVersionKind(lws.GroupVersionKind())
		err = r.Get(ctx, client.ObjectKeyFromObject(lws), cur)
		if err == nil {
			return true, nil
		}
		if meta.IsNoMatchError(err) {
			return false, nil
		}
		if !apierrors.IsNotFound(err) {
			return false, err
		}
		// A LeaderWorkerSet rendered before #73 under the service name still
		// counts as running: it must be reconciled, and therefore deleted.
		legacy := &unstructured.Unstructured{}
		legacy.SetGroupVersionKind(lws.GroupVersionKind())
		err = r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name}, legacy)
		if err == nil {
			return true, nil
		}
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return false, nil
		}
		return false, err
	}
	for _, dep := range inferpack.RenderDeployments(svc, mount) {
		var cur appsv1.Deployment
		err := r.Get(ctx, types.NamespacedName{Namespace: dep.Namespace, Name: dep.Name}, &cur)
		if err == nil {
			return true, nil
		}
		if !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return false, nil
}

// deleteLegacyLeaderWorkerSet removes a LeaderWorkerSet that releases before #73
// rendered under the InferenceService name. That name now belongs to the serving
// Service, and LeaderWorkerSet refuses to create its headless Pod-DNS Service
// under a name already held by another controller. Only an object this service
// controls is deleted: a same-named object owned by someone else is left alone.
// An absent CRD or object is not an error.
func (r *InferenceServiceReconciler) deleteLegacyLeaderWorkerSet(
	ctx context.Context,
	svc *v1.InferenceService,
) error {
	legacy := &unstructured.Unstructured{}
	legacy.SetGroupVersionKind(schema.GroupVersionKind{
		Group: "leaderworkerset.x-k8s.io", Version: "v1", Kind: "LeaderWorkerSet",
	})
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name}, legacy)
	if isCRDNotInstalled(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(legacy, svc) {
		return nil
	}
	if err := r.Delete(ctx, legacy); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete legacy LeaderWorkerSet %s/%s: %w", svc.Namespace, svc.Name, err)
	}
	logf.FromContext(ctx).Info("Deleted legacy MultiNode LeaderWorkerSet",
		"leaderworkerset", svc.Name, "namespace", svc.Namespace)
	return nil
}

// countBillingPods counts the Pods metering charges for: the Pods of this
// service that already exist and are Running or Pending. EPP Pods share the
// service label but only route traffic, so they are excluded by role. Pods from
// an older revision still hold GPUs during a rollout and are still metered, so
// there is no revision filter (#65).
func (r *InferenceServiceReconciler) countBillingPods(ctx context.Context, svc *v1.InferenceService) (int32, error) {
	// A direct read avoids a cluster-wide Pod informer and sees Pods created
	// moments ago, which the cache may still lack.
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods,
		client.InNamespace(svc.Namespace),
		client.MatchingLabels{v1.LabelService: svc.Name},
	); err != nil {
		return 0, fmt.Errorf("list billing Pods for InferenceService %s: %w", svc.Name, err)
	}
	var count int32
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !inferpack.IsBillingRole(pod.Labels[v1.LabelRole]) {
			continue
		}
		if pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending {
			count++
		}
	}
	return count, nil
}

func (r *InferenceServiceReconciler) updateServiceStatus(
	svc *v1.InferenceService,
	poolApplied bool,
	poolErr error,
	cacheReady bool,
	cacheReason string,
	cacheMsg string,
	readyReplicas, desiredPods, billingPods int32,
	now time.Time,
) {
	billReplicas := billingPods
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		// Nothing is billed while stopped.
		billReplicas = 0
	}
	segments, dropped := inferpack.SyncBillingSegments(
		svc.Status.Segments, billReplicas, svc.Spec.PricePerReplicaHour, metav1.NewTime(now))
	svc.Status.Segments = segments
	// Accumulate, never overwrite: the segments counted here are already gone
	// from the ledger, so a repeated reconcile over the trimmed window reports
	// a zero delta and the stored total stays correct.
	svc.Status.BillingTotals.ReplicaSeconds += dropped.ReplicaSeconds
	svc.Status.BillingTotals.DroppedSegments += dropped.DroppedSegments

	switch {
	case svc.Spec.DesiredState == v1.DesiredStateStopped:
		svc.Status.Phase = v1.ServicePhaseStopped
		svc.Status.Message = "Stopped by user"
	case !cacheReady && (cacheReason == modelSourceUnavailableReason || cacheReason == crossNamespaceDeniedReason):
		// Retrying cannot fix an unresolvable or unauthorized model reference, so report a
		// user-actionable failure instead of a warming state (#77).
		svc.Status.Phase = v1.ServicePhaseDegraded
		svc.Status.Message = cacheMsg
	case !cacheReady:
		svc.Status.Phase = v1.ServicePhaseWarmingCache
		svc.Status.Message = cacheMsg
	case readyReplicas >= desiredPods && desiredPods > 0:
		svc.Status.Phase = v1.ServicePhaseReady
		svc.Status.Message = ""
	default:
		svc.Status.Phase = v1.ServicePhaseStarting
		svc.Status.Message = "Waiting for serving replicas"
	}

	cacheCondStatus := metav1.ConditionTrue
	if cacheReason == "" {
		cacheReason = "ModelReady"
	}
	if !cacheReady {
		cacheCondStatus = metav1.ConditionFalse
		if cacheReason == "ModelReady" {
			cacheReason = "WaitingForCache"
		}
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: "CacheReady", Status: cacheCondStatus, Reason: cacheReason,
		Message: cacheMsg, ObservedGeneration: svc.Generation,
	})

	setInferencePoolCondition(&svc.Status.Conditions, svc.Generation, poolApplied, poolErr)
}

// setInferencePoolCondition records InferencePoolReady. Only an absent kind is
// the documented fallback (True, EPP Service used directly); any other apply
// failure is False and carries its real cause.
func setInferencePoolCondition(conds *[]metav1.Condition, generation int64, applied bool, applyErr error) {
	cond := metav1.Condition{
		Type: "InferencePoolReady", Status: metav1.ConditionTrue,
		Reason: "InferencePoolSynced", Message: "llm-d InferencePool and EPP synchronized",
		ObservedGeneration: generation,
	}
	switch {
	case applyErr != nil:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "InferencePoolApplyFailed"
		cond.Message = fmt.Sprintf("InferencePool apply failed: %v", applyErr)
	case !applied:
		cond.Reason = "InferencePoolCRDAbsent"
		cond.Message = "InferencePool CRD absent; EPP Service ready directly"
	}
	meta.SetStatusCondition(conds, cond)
}

func (r *InferenceServiceReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// modelMountResult is the resolution of spec.modelRef into a mount. Reason is
// the CacheReady condition reason to record when Ready is false; Message is the
// human-readable explanation either way.
type modelMountResult struct {
	Mount   inferpack.ModelMountSpec
	Ready   bool
	Reason  string
	Message string
}

func (r *InferenceServiceReconciler) resolveModelMount(
	ctx context.Context,
	svc *v1.InferenceService,
) (modelMountResult, error) {
	mount := inferpack.ModelMountSpec{
		PVCName:   svc.Spec.ModelRef.PVCName,
		SubPath:   svc.Spec.ModelRef.SubPath,
		MountPath: svc.Spec.ModelRef.MountPath,
	}
	if mount.MountPath == "" {
		mount.MountPath = inferpack.DefaultModelMountPath
	}
	if svc.Spec.ModelRef.Name == "" {
		return modelMountResult{Mount: mount, Ready: true,
			Message: "Direct PVC or container model path configured"}, nil
	}

	refNS := defaultNamespace(svc.Spec.ModelRef.Namespace, svc.Namespace)
	reader := r.reader()

	art := &unstructured.Unstructured{}
	art.SetGroupVersionKind(schema.GroupVersionKind{
		Group: modelDockAPIGroup, Version: modelDockAPIVersion, Kind: "ModelArtifact",
	})
	err := reader.Get(ctx, types.NamespacedName{Namespace: refNS, Name: svc.Spec.ModelRef.Name}, art)
	switch {
	case meta.IsNoMatchError(err):
		// The ModelHub API is not served. A configured pvcName is a direct
		// source, so keep rendering; without one there is nothing to mount and
		// the Pod would CrashLoop on an empty /models (#77).
		if mount.PVCName != "" {
			return modelMountResult{Mount: mount, Ready: true,
				Message: "ModelHub CRD absent or artifact external; proceeding with direct configuration"}, nil
		}
		if refNS != svc.Namespace {
			allowed, authErr := checkReferenceGrants(ctx, reader, svc.Namespace, v1.GroupVersion.Group,
				"InferenceService", modelDockAPIGroup, "ModelArtifact", refNS, svc.Spec.ModelRef.Name)
			if authErr != nil {
				return modelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
			}
			if !allowed {
				return modelMountResult{Mount: mount, Ready: false, Reason: crossNamespaceDeniedReason,
					Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
						refNS, svc.Spec.ModelRef.Name)}, nil
			}
		}
		return modelMountResult{Mount: mount, Ready: false, Reason: modelSourceUnavailableReason,
			Message: fmt.Sprintf("ModelHub API %s/%s is not installed and spec.modelRef.pvcName is empty; "+
				"ModelArtifact %q cannot be resolved, so no model volume can be mounted",
				modelDockAPIGroup, modelDockAPIVersion, svc.Spec.ModelRef.Name)}, nil
	case apierrors.IsNotFound(err):
		if refNS != svc.Namespace {
			allowed, authErr := checkReferenceGrants(ctx, reader, svc.Namespace, v1.GroupVersion.Group,
				"InferenceService", modelDockAPIGroup, "ModelArtifact", refNS, svc.Spec.ModelRef.Name)
			if authErr != nil {
				return modelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
			}
			if !allowed {
				return modelMountResult{Mount: mount, Ready: false, Reason: crossNamespaceDeniedReason,
					Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
						refNS, svc.Spec.ModelRef.Name)}, nil
			}
		}
		// ModelHub is installed but the referenced artifact does not exist.
		if mount.PVCName != "" {
			return modelMountResult{Mount: mount, Ready: true,
				Message: "ModelHub CRD absent or artifact external; proceeding with direct configuration"}, nil
		}
		return modelMountResult{Mount: mount, Ready: false, Reason: modelSourceUnavailableReason,
			Message: fmt.Sprintf("ModelArtifact %s/%s does not exist and spec.modelRef.pvcName is empty; "+
				"nothing can be mounted for modelRef.name %q",
				refNS, svc.Spec.ModelRef.Name, svc.Spec.ModelRef.Name)}, nil
	case err != nil:
		return modelMountResult{Mount: mount, Ready: false, Message: err.Error()}, err
	}

	if refNS != svc.Namespace {
		allowed, authErr := authorizeCrossNamespace(ctx, reader, svc.Namespace, v1.GroupVersion.Group,
			"InferenceService", art, modelDockAPIGroup, "ModelArtifact", refNS, svc.Spec.ModelRef.Name)
		if authErr != nil {
			return modelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
		}
		if !allowed {
			return modelMountResult{Mount: mount, Ready: false, Reason: crossNamespaceDeniedReason,
				Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
					refNS, svc.Spec.ModelRef.Name)}, nil
		}
	}

	digest, _, _ := unstructured.NestedString(art.Object, "spec", "ociDigest")
	mount.ActiveDigest = digest

	caches := &unstructured.UnstructuredList{}
	caches.SetGroupVersionKind(schema.GroupVersionKind{
		Group: modelDockAPIGroup, Version: modelDockAPIVersion, Kind: "ModelCacheList",
	})
	if err := reader.List(ctx, caches, client.InNamespace(refNS)); err == nil {
		for i := range caches.Items {
			c := &caches.Items[i]
			artRef, _, _ := unstructured.NestedString(c.Object, "spec", "artifactRef", "name")
			if artRef != svc.Spec.ModelRef.Name {
				continue
			}
			mount.BoundCache = c.GetName()
			phase, _, _ := unstructured.NestedString(c.Object, "status", "phase")
			claimName, _, _ := unstructured.NestedString(c.Object, "status", "mountSpec", "claimName")
			subPath, _, _ := unstructured.NestedString(c.Object, "status", "mountSpec", "subPath")
			if claimName == "" {
				// A cache on a shared filesystem names its PVC in the spec
				// until the mount spec is rendered.
				claimName, _, _ = unstructured.NestedString(c.Object, "spec", "sharedFilesystem", "pvcName")
			}
			if phase == condReady && claimName != "" {
				mount.PVCName = claimName
				mount.SubPath = subPath
				return modelMountResult{Mount: mount, Ready: true,
					Message: "Bound ready ModelCache " + c.GetName()}, nil
			}
			return modelMountResult{Mount: mount, Ready: false,
				Message: "Waiting for ModelCache " + c.GetName() + " to become Ready"}, nil
		}
	}
	return modelMountResult{Mount: mount, Ready: true, Message: "ModelArtifact resolved"}, nil
}

func (r *InferenceServiceReconciler) countActiveLoRAs(ctx context.Context, svc *v1.InferenceService) (int32, error) {
	list := &v1.LoRABindingList{}
	key := svc.Namespace + "/" + svc.Name
	indexed := true
	if err := r.List(ctx, list, client.MatchingFields{loRABindingBaseIndex: key}); err != nil {
		if !isFieldSelectorUnsupported(err) {
			return 0, err
		}
		indexed = false
		if err := r.List(ctx, list); err != nil {
			return 0, err
		}
	}
	var count int32
	for i := range list.Items {
		b := &list.Items[i]
		if !indexed {
			targetNS := defaultNamespace(b.Spec.TargetBaseServiceRef.Namespace, b.Namespace)
			if targetNS != svc.Namespace || b.Spec.TargetBaseServiceRef.Name != svc.Name {
				continue
			}
		}
		if b.Status.Phase == v1.LoRAPhaseActive {
			count++
		}
	}
	return count, nil
}

func (r *InferenceServiceReconciler) serviceForLoRABinding(_ context.Context, obj client.Object) []reconcile.Request {
	b, ok := obj.(*v1.LoRABinding)
	if !ok {
		return nil
	}
	targetNS := defaultNamespace(b.Spec.TargetBaseServiceRef.Namespace, b.Namespace)
	if b.Spec.TargetBaseServiceRef.Name == "" {
		return nil
	}
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Namespace: targetNS, Name: b.Spec.TargetBaseServiceRef.Name},
	}}
}

func equalServiceStatus(a, b *v1.InferenceServiceStatus) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Phase != b.Phase ||
		a.Message != b.Message ||
		a.ObservedGeneration != b.ObservedGeneration ||
		a.ActiveModelDigest != b.ActiveModelDigest ||
		a.InstanceType != b.InstanceType ||
		a.BoundModelCache != b.BoundModelCache ||
		a.InferencePoolName != b.InferencePoolName ||
		a.EPPServiceEndpoint != b.EPPServiceEndpoint ||
		a.ReadyReplicas != b.ReadyReplicas ||
		a.DesiredReplicas != b.DesiredReplicas ||
		a.ActiveLoRABindings != b.ActiveLoRABindings ||
		a.CurrentRevision != b.CurrentRevision ||
		a.CanaryRevision != b.CanaryRevision ||
		a.BillingTotals != b.BillingTotals {
		return false
	}
	if !slices.EqualFunc(a.Segments, b.Segments, equalBillingSegment) {
		return false
	}
	return slices.EqualFunc(a.Conditions, b.Conditions, equalCondition)
}

func equalBillingSegment(a, b v1.BillingSegment) bool {
	if a.ReplicaCount != b.ReplicaCount ||
		a.PricePerReplicaHour != b.PricePerReplicaHour ||
		!a.StartTime.Equal(&b.StartTime) {
		return false
	}
	if (a.EndTime == nil) != (b.EndTime == nil) {
		return false
	}
	return a.EndTime == nil || a.EndTime.Equal(b.EndTime)
}

func equalCondition(a, b metav1.Condition) bool {
	return a.Type == b.Type &&
		a.Status == b.Status &&
		a.ObservedGeneration == b.ObservedGeneration &&
		a.Reason == b.Reason &&
		a.Message == b.Message &&
		a.LastTransitionTime.Equal(&b.LastTransitionTime)
}

func (r *InferenceServiceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.InferenceService{}, instanceTypeIndex, indexInferenceServiceInstanceType); err != nil {
		return err
	}
	if err := ensureFieldIndex(mgr, &v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase); err != nil {
		return err
	}
	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&v1.InferenceService{}, builder.WithPredicates(specOrMetaChangedPredicate())).
		Owns(&appsv1.Deployment{}, builder.WithPredicates(deploymentChangedPredicate())).
		Owns(&corev1.Service{}, builder.WithPredicates(serviceChangedPredicate())).
		Owns(&v1.ModelRoute{}, builder.WithPredicates(specOrMetaChangedPredicate())).
		Owns(&v1.TokenRateLimitPolicy{}, builder.WithPredicates(specOrMetaChangedPredicate())).
		Watches(&v1.LoRABinding{},
			handler.EnqueueRequestsFromMapFunc(r.serviceForLoRABinding),
			builder.WithPredicates(loRABindingChangedPredicate())).
		// Billing counts the Pods that exist, so Pod appearance, phase change
		// and deletion must reconcile even when no workload status changes (#70).
		// The manager cache only holds Pods carrying LabelManagedBy, and the
		// predicate drops EPP and unlabelled Pods.
		Watches(&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForPod),
			builder.WithPredicates(billingPodPredicate()))
	// spec.instanceTypeRef is optional: watch flavors only when the workspace
	// API is installed, because an informer for an absent CRD never syncs.
	if _, err := mgr.GetRESTMapper().RESTMapping(inferpack.InstanceTypeGVK.GroupKind()); err == nil {
		flavor := &unstructured.Unstructured{}
		flavor.SetGroupVersionKind(inferpack.InstanceTypeGVK)
		bldr = bldr.Watches(flavor, handler.EnqueueRequestsFromMapFunc(r.servicesForInstanceType))
	}
	// MultiNode readiness comes from the LeaderWorkerSet status, so watch it
	// (and requeue on group readiness changes) when its API is installed.
	lwsGVK := schema.GroupVersionKind{Group: "leaderworkerset.x-k8s.io", Version: "v1", Kind: "LeaderWorkerSet"}
	if _, err := mgr.GetRESTMapper().RESTMapping(lwsGVK.GroupKind(), lwsGVK.Version); err == nil {
		lws := &unstructured.Unstructured{}
		lws.SetGroupVersionKind(lwsGVK)
		bldr = bldr.Owns(lws, builder.WithPredicates(lwsChangedPredicate()))
	}
	return bldr.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("inferenceservice").
		Complete(r)
}

// companionSummary renders the applied companion names for the status condition.
func companionSummary(names []string) string {
	if len(names) == 0 {
		return "No companions declared"
	}
	return "Companions synced: " + strings.Join(names, ", ")
}
