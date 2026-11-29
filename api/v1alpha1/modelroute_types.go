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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// +kubebuilder:validation:Enum=Public;TenantPrivate
type RouteVisibility string

const (
	RouteVisibilityPublic        RouteVisibility = "Public"
	RouteVisibilityTenantPrivate RouteVisibility = "TenantPrivate"
)

// ModelRoutePhase summarizes gateway route readiness.
type ModelRoutePhase string

const (
	ModelRoutePending  ModelRoutePhase = "Pending"
	ModelRouteReady    ModelRoutePhase = "Ready"
	ModelRouteDegraded ModelRoutePhase = "Degraded"
)

// ModelPricingSpec holds per-million token pricing metadata published for billing.
type ModelPricingSpec struct {
	InputPricePerMillion       string `json:"inputPricePerMillion,omitempty"`
	CachedInputPricePerMillion string `json:"cachedInputPricePerMillion,omitempty"`
	OutputPricePerMillion      string `json:"outputPricePerMillion,omitempty"`
}

// RouteBackend assigns traffic weight to a target InferenceService.
type RouteBackend struct {
	ServiceRef ObjectRef `json:"serviceRef"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	Weight int32 `json:"weight"`
}

// ModelRouteSpec exposes a logical model name over Gateway API HTTPRoute + weighted pools.
type ModelRouteSpec struct {
	// +kubebuilder:validation:MinLength=1
	ModelName string `json:"modelName"`
	// +kubebuilder:default=TenantPrivate
	// +optional
	Visibility RouteVisibility `json:"visibility,omitempty"`
	// +optional
	GatewayRef *ObjectRef `json:"gatewayRef,omitempty"`
	// +optional
	Pricing *ModelPricingSpec `json:"pricing,omitempty"`
	// +kubebuilder:validation:MinItems=1
	Backends []RouteBackend `json:"backends"`
	// +optional
	FallbackServiceRef *ObjectRef `json:"fallbackServiceRef,omitempty"`
}

// ModelRouteStatus reports HTTPRoute sync status.
type ModelRouteStatus struct {
	Phase              ModelRoutePhase    `json:"phase,omitempty"`
	Message            string             `json:"message,omitempty"`
	HTTPRouteName      string             `json:"httpRouteName,omitempty"`
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mroute
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.spec.modelName`
// +kubebuilder:printcolumn:name="Visibility",type=string,JSONPath=`.spec.visibility`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ModelRoute exposes logical models over Gateway API HTTPRoutes with weighted canary backends.
type ModelRoute struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ModelRouteSpec   `json:"spec,omitempty"`
	Status ModelRouteStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ModelRouteList contains a list of ModelRoute.
type ModelRouteList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ModelRoute `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &ModelRoute{}, &ModelRouteList{})
		return nil
	})
}
