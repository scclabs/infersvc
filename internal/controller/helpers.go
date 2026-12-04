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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	fieldOwner          = "infersvc"
	condReady           = "Ready"
	modelDockAPIGroup   = "modelhub.scclabs.dev"
	modelDockAPIVersion = "v1alpha1"
	// modelSourceUnavailableReason is the CacheReady reason for a modelRef.name
	// that resolves to no ModelArtifact while no pvcName fallback is configured
	// (#77). It is distinct from WaitingForCache: retrying will not help until
	// the user fixes the reference or installs ModelHub.
	modelSourceUnavailableReason = "ModelSourceUnavailable"
)

func serverSideApply(ctx context.Context, c client.Client, obj client.Object) error {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return err
	}
	u := &unstructured.Unstructured{Object: m}
	if obj.GetObjectKind().GroupVersionKind().Empty() {
		gvk, gvkErr := c.GroupVersionKindFor(obj)
		if gvkErr == nil {
			u.SetGroupVersionKind(gvk)
		}
	}
	unstructured.RemoveNestedField(u.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(u.Object, "status")
	return c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u),
		client.FieldOwner(fieldOwner), client.ForceOwnership)
}

func serverSideApplyOwned(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	owner client.Object,
	u *unstructured.Unstructured,
) (bool, error) {
	err := applyOwned(ctx, c, scheme, owner, u)
	if isCRDNotInstalled(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// applyOwned server-side applies u with owner as its controller and returns the
// raw apply error, so callers decide which failures mean "kind not served".
func applyOwned(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	owner client.Object,
	u *unstructured.Unstructured,
) error {
	if err := controllerutil.SetControllerReference(owner, u, scheme); err != nil {
		return err
	}
	unstructured.RemoveNestedField(u.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(u.Object, "status")
	return c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u),
		client.FieldOwner(fieldOwner), client.ForceOwnership)
}

// inferencePoolApplyResult maps an InferencePool apply error onto (applied, err).
// Only a missing kind (the GAIE CRD is absent or does not serve the rendered
// version) is reported as applied=false with no error; any other failure is
// returned so InferencePoolReady can carry its real cause.
func inferencePoolApplyResult(applyErr error) (bool, error) {
	if applyErr == nil {
		return true, nil
	}
	if meta.IsNoMatchError(applyErr) {
		return false, nil
	}
	return false, applyErr
}

func isCRDNotInstalled(err error) bool {
	return meta.IsNoMatchError(err) || apierrors.IsNotFound(err)
}
