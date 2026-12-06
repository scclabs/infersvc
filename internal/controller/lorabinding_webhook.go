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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// +kubebuilder:webhook:path=/validate-infer-scclabs-dev-v1alpha1-lorabinding,mutating=false,failurePolicy=ignore,sideEffects=None,groups=infer.scclabs.dev,resources=lorabindings,verbs=create;update,versions=v1alpha1,name=vlorabinding.kb.io,admissionReviewVersions=v1

// LoRABindingValidator rejects, at admission time, a LoRABinding whose adapter
// cannot run on its target base: unauthorized cross-namespace references,
// adapter rank exceeding maxLoRARank, or adapter base digest mismatch.
//
// A same-namespace target that does not exist, is not SharedMultiLoRA, or whose
// adapter ModelArtifact cannot be read is admitted, and the reconciler reports
// it in status.
type LoRABindingValidator struct {
	// Reader should bypass the informer cache (mgr.GetAPIReader()) so that
	// ModelArtifact, which is not watched, can be read.
	Reader client.Reader
}

var _ admission.Validator[*v1.LoRABinding] = &LoRABindingValidator{}

// ValidateCreate implements admission.Validator.
func (v *LoRABindingValidator) ValidateCreate(ctx context.Context, b *v1.LoRABinding) (admission.Warnings, error) {
	return nil, v.validate(ctx, b)
}

// ValidateUpdate implements admission.Validator. The new object is validated
// in full, so changing the adapter or the target is checked again.
func (v *LoRABindingValidator) ValidateUpdate(ctx context.Context, _, b *v1.LoRABinding) (admission.Warnings, error) {
	return nil, v.validate(ctx, b)
}

// ValidateDelete implements admission.Validator. Deletion is never blocked.
func (v *LoRABindingValidator) ValidateDelete(_ context.Context, _ *v1.LoRABinding) (admission.Warnings, error) {
	return nil, nil
}

func (v *LoRABindingValidator) validate(ctx context.Context, b *v1.LoRABinding) error {
	baseNS := defaultNamespace(b.Spec.TargetBaseServiceRef.Namespace, b.Namespace)
	var base v1.InferenceService
	err := v.Reader.Get(ctx, types.NamespacedName{Namespace: baseNS, Name: b.Spec.TargetBaseServiceRef.Name}, &base)
	if apierrors.IsNotFound(err) {
		if baseNS != b.Namespace {
			allowed, authErr := checkReferenceGrants(ctx, v.Reader, b.Namespace, v1.GroupVersion.Group,
				"LoRABinding", v1.GroupVersion.Group, "InferenceService", baseNS, b.Spec.TargetBaseServiceRef.Name)
			if authErr != nil {
				return authErr
			}
			if !allowed {
				return v.invalid(b, field.Forbidden(field.NewPath("spec", "targetBaseServiceRef"),
					fmt.Sprintf("cross-namespace TargetBaseServiceRef %s/%s is not authorized", baseNS, b.Spec.TargetBaseServiceRef.Name)))
			}
		}
		return nil
	}
	if err != nil {
		return err
	}
	if baseNS != b.Namespace {
		allowed, authErr := authorizeCrossNamespace(ctx, v.Reader, b.Namespace, v1.GroupVersion.Group,
			"LoRABinding", &base, v1.GroupVersion.Group, "InferenceService", baseNS, base.Name)
		if authErr != nil {
			return authErr
		}
		if !allowed {
			return v.invalid(b, field.Forbidden(field.NewPath("spec", "targetBaseServiceRef"),
				fmt.Sprintf("cross-namespace TargetBaseServiceRef %s/%s is not authorized by target policy", baseNS, base.Name)))
		}
	}

	artNS := defaultNamespace(b.Spec.AdapterArtifactRef.Namespace, b.Namespace)
	art, err := lookupAdapterArtifact(ctx, v.Reader, b)
	if err != nil {
		return err
	}
	if artNS != b.Namespace {
		allowed, authErr := authorizeCrossNamespace(ctx, v.Reader, b.Namespace, v1.GroupVersion.Group,
			"LoRABinding", art, modelDockAPIGroup, "ModelArtifact", artNS, b.Spec.AdapterArtifactRef.Name)
		if authErr != nil {
			return authErr
		}
		if !allowed {
			return v.invalid(b, field.Forbidden(field.NewPath("spec", "adapterArtifactRef"),
				fmt.Sprintf("cross-namespace AdapterArtifactRef %s/%s is not authorized by target policy", artNS, b.Spec.AdapterArtifactRef.Name)))
		}
	}

	if base.Spec.PoolMode != v1.PoolModeSharedMultiLoRA || base.Spec.MultiLoRA == nil || !base.Spec.MultiLoRA.Enabled {
		return nil
	}
	if art == nil {
		return nil
	}

	path := field.NewPath("spec", "adapterArtifactRef")
	value := b.Spec.AdapterArtifactRef.Name
	if err := checkAdapterRank(art, &base); err != nil {
		return v.invalid(b, field.Invalid(path, value, err.Error()))
	}
	if err := checkAdapterBaseDigest(art, &base); err != nil {
		return v.invalid(b, field.Invalid(path, value, err.Error()))
	}
	return nil
}

func (v *LoRABindingValidator) invalid(b *v1.LoRABinding, fe *field.Error) error {
	gk := schema.GroupKind{Group: v1.SchemeGroupVersion.Group, Kind: "LoRABinding"}
	return apierrors.NewInvalid(gk, b.Name, field.ErrorList{fe})
}

// checkAdapterBaseDigest rejects an adapter whose spec.baseModelRef.ociDigest
// differs from the digest the target base is running (status.activeModelDigest).
// Either side being empty means there is nothing to compare, so the check passes.
func checkAdapterBaseDigest(art *unstructured.Unstructured, baseSvc *v1.InferenceService) error {
	adapterDigest, _, _ := unstructured.NestedString(art.Object, "spec", "baseModelRef", "ociDigest")
	running := baseSvc.Status.ActiveModelDigest
	if adapterDigest == "" || running == "" || adapterDigest == running {
		return nil
	}
	return fmt.Errorf("adapter base digest %s does not match base running digest %s", adapterDigest, running)
}
