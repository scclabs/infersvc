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
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// LoRABindingReconciler validates adapter compatibility and registers active LoRAs for SharedMultiLoRA pools.
type LoRABindingReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme
}

func (r *LoRABindingReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var binding v1.LoRABinding
	if err := r.Get(ctx, req.NamespacedName, &binding); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		// A deleted binding can no longer be read, so its target base is unknown.
		log.V(1).Info("Resyncing base LoRA ConfigMaps after LoRABinding removal", "name", req.Name)
		return ctrl.Result{}, r.resyncAllBases(ctx)
	}
	if !binding.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.resyncAllBases(ctx)
	}

	binding.Status.ObservedGeneration = binding.Generation
	targetNS := binding.Spec.TargetBaseServiceRef.Namespace
	if targetNS == "" {
		targetNS = binding.Namespace
	}

	var baseSvc v1.InferenceService
	if err := r.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: binding.Spec.TargetBaseServiceRef.Name}, &baseSvc); err != nil {
		binding.Status.Phase = v1.LoRAPhaseFailed
		binding.Status.Message = fmt.Sprintf("Target InferenceService %s/%s not found", targetNS, binding.Spec.TargetBaseServiceRef.Name)
		meta.SetStatusCondition(&binding.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "TargetNotFound",
			Message: binding.Status.Message, ObservedGeneration: binding.Generation,
		})
		return ctrl.Result{}, r.Status().Update(ctx, &binding)
	}

	if baseSvc.Spec.PoolMode != v1.PoolModeSharedMultiLoRA || baseSvc.Spec.MultiLoRA == nil || !baseSvc.Spec.MultiLoRA.Enabled {
		binding.Status.Phase = v1.LoRAPhaseFailed
		binding.Status.Message = "Target InferenceService does not have SharedMultiLoRA enabled"
		meta.SetStatusCondition(&binding.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "MultiLoRADisabled",
			Message: binding.Status.Message, ObservedGeneration: binding.Generation,
		})
		return ctrl.Result{}, r.Status().Update(ctx, &binding)
	}

	if err := r.validateArtifactRankAndBase(ctx, &binding, &baseSvc); err != nil {
		binding.Status.Phase = v1.LoRAPhaseFailed
		binding.Status.Message = err.Error()
		meta.SetStatusCondition(&binding.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "IncompatibleAdapter",
			Message: binding.Status.Message, ObservedGeneration: binding.Generation,
		})
		return ctrl.Result{}, r.Status().Update(ctx, &binding)
	}

	if err := r.syncLoRAConfigMap(ctx, &baseSvc); err != nil {
		return ctrl.Result{}, err
	}

	binding.Status.Phase = v1.LoRAPhaseActive
	binding.Status.Message = ""
	binding.Status.LoadedReplicas = baseSvc.Status.ReadyReplicas
	binding.Status.RegisteredInEPP = true
	meta.SetStatusCondition(&binding.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: "Active",
		Message: "LoRA adapter registered with base pool", ObservedGeneration: binding.Generation,
	})
	if err := r.Status().Update(ctx, &binding); err != nil {
		return ctrl.Result{}, err
	}
	log.V(1).Info("Reconciled LoRABinding", "name", binding.Name, "model", binding.Spec.ExposedModelName)
	return ctrl.Result{}, nil
}

func (r *LoRABindingReconciler) validateArtifactRankAndBase(
	ctx context.Context,
	binding *v1.LoRABinding,
	baseSvc *v1.InferenceService,
) error {
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}
	art, err := lookupAdapterArtifact(ctx, reader, binding)
	if err != nil || art == nil {
		return err
	}
	return checkAdapterRank(art, baseSvc)
}

// lookupAdapterArtifact returns the ModelArtifact named by the binding's
// adapterArtifactRef. It returns (nil, nil) when ModelHub is not installed or
// the artifact does not exist; callers treat that as nothing to validate.
// The reconciler and the admission webhook share this so they agree on it.
func lookupAdapterArtifact(ctx context.Context, reader client.Reader, binding *v1.LoRABinding) (*unstructured.Unstructured, error) {
	artNS := binding.Spec.AdapterArtifactRef.Namespace
	if artNS == "" {
		artNS = binding.Namespace
	}
	art := &unstructured.Unstructured{}
	art.SetGroupVersionKind(schema.GroupVersionKind{
		Group: modelDockAPIGroup, Version: modelDockAPIVersion, Kind: "ModelArtifact",
	})
	err := reader.Get(ctx, types.NamespacedName{Namespace: artNS, Name: binding.Spec.AdapterArtifactRef.Name}, art)
	if isCRDNotInstalled(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return art, nil
}

// checkAdapterRank rejects an adapter whose spec.loraSpec.rank exceeds the
// base's multiLoRA.maxLoRARank. A zero maxLoRARank means no limit.
func checkAdapterRank(art *unstructured.Unstructured, baseSvc *v1.InferenceService) error {
	if maxRank := baseSvc.Spec.MultiLoRA.MaxLoRARank; maxRank > 0 {
		rank, found, _ := unstructured.NestedInt64(art.Object, "spec", "loraSpec", "rank")
		if found && int32(rank) > maxRank {
			return fmt.Errorf("adapter lora rank %d exceeds base maxLoRARank %d", rank, maxRank)
		}
	}
	return nil
}

// resyncAllBases re-renders adapters.json for every SharedMultiLoRA base. It is
// used when a binding is gone, because the removed object no longer records
// which base it targeted. The apply is idempotent, and the InferenceService
// list is served from the informer cache, so recomputing all bases is cheap.
func (r *LoRABindingReconciler) resyncAllBases(ctx context.Context) error {
	list := &v1.InferenceServiceList{}
	if err := r.List(ctx, list); err != nil {
		return err
	}
	for i := range list.Items {
		base := &list.Items[i]
		if base.Spec.PoolMode != v1.PoolModeSharedMultiLoRA || base.Spec.MultiLoRA == nil || !base.Spec.MultiLoRA.Enabled {
			continue
		}
		if err := r.syncLoRAConfigMap(ctx, base); err != nil {
			return err
		}
	}
	return nil
}

func (r *LoRABindingReconciler) syncLoRAConfigMap(ctx context.Context, baseSvc *v1.InferenceService) error {
	list := &v1.LoRABindingList{}
	if err := r.List(ctx, list); err != nil {
		return err
	}
	var models []string
	for i := range list.Items {
		b := &list.Items[i]
		if !b.DeletionTimestamp.IsZero() {
			continue
		}
		ns := b.Spec.TargetBaseServiceRef.Namespace
		if ns == "" {
			ns = b.Namespace
		}
		if ns == baseSvc.Namespace && b.Spec.TargetBaseServiceRef.Name == baseSvc.Name {
			models = append(models, b.Spec.ExposedModelName)
		}
	}
	slices.Sort(models)
	raw, _ := json.Marshal(models)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      baseSvc.Name + "-lora-bindings",
			Namespace: baseSvc.Namespace,
			Labels: map[string]string{
				v1.LabelManagedBy: v1.ManagedBy,
				v1.LabelService:   baseSvc.Name,
			},
		},
		Data: map[string]string{"adapters.json": string(raw)},
	}
	if err := controllerutil.SetControllerReference(baseSvc, cm, r.Scheme); err != nil {
		return err
	}
	return serverSideApply(ctx, r.Client, cm)
}

func (r *LoRABindingReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.LoRABinding{}).
		Named("lorabinding").
		Complete(r)
}
