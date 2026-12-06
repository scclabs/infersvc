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

// RateLimitPolicyPhase tracks policy compilation status.
type RateLimitPolicyPhase string

const (
	RateLimitPhasePending RateLimitPolicyPhase = "Pending"
	RateLimitPhaseActive  RateLimitPolicyPhase = "Active"
	RateLimitPhaseInvalid RateLimitPolicyPhase = "Invalid"
)

// UserRateLimits configures per-user RPM, TPM, concurrent stream, and max_tokens caps.
type UserRateLimits struct {
	// +kubebuilder:validation:Minimum=0
	RequestsPerMinute int32 `json:"requestsPerMinute,omitempty"`
	// +kubebuilder:validation:Minimum=0
	TokensPerMinute int64 `json:"tokensPerMinute,omitempty"`
	// +kubebuilder:validation:Minimum=0
	MaxConcurrentStreams int32 `json:"maxConcurrentStreams,omitempty"`
	// +kubebuilder:validation:Minimum=0
	MaxOutputTokensPerRequest int32 `json:"maxOutputTokensPerRequest,omitempty"`
}

// RateLimitTier defines one named subscription tier and its EPP scheduling priority.
type RateLimitTier struct {
	Name string `json:"name"`
	// +kubebuilder:validation:Minimum=0
	EPPPriorityLevel int32 `json:"eppPriorityLevel,omitempty"`
	// +kubebuilder:validation:Minimum=0
	FairnessWeight int32          `json:"fairnessWeight,omitempty"`
	LimitsPerUser  UserRateLimits `json:"limitsPerUser"`
}

// TokenRateLimitPolicySpec defines MaaS RPM/TPM limits and EPP priority mappings.
type TokenRateLimitPolicySpec struct {
	TargetGatewayRef ObjectRef `json:"targetGatewayRef"`
	// +kubebuilder:default=free
	// +optional
	DefaultTier string `json:"defaultTier,omitempty"`
	// +kubebuilder:default=true
	// +optional
	EnforceStreamIncludeUsage *bool `json:"enforceStreamIncludeUsage,omitempty"`
	// +kubebuilder:default=true
	// +optional
	EnableAbortedStreamFallbackMetering *bool `json:"enableAbortedStreamFallbackMetering,omitempty"`
	// +kubebuilder:validation:MinItems=1
	Tiers []RateLimitTier `json:"tiers"`
}

// TokenRateLimitPolicyStatus reports ConfigMap materialization and validation state.
type TokenRateLimitPolicyStatus struct {
	Phase              RateLimitPolicyPhase `json:"phase,omitempty"`
	Message            string               `json:"message,omitempty"`
	ConfigMapName      string               `json:"configMapName,omitempty"`
	ObservedGeneration int64                `json:"observedGeneration,omitempty"`
	Conditions         []metav1.Condition   `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=trlp
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="DefaultTier",type=string,JSONPath=`.spec.defaultTier`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// TokenRateLimitPolicy configures per-user RPM/TPM quotas and EPP priority tiers.
type TokenRateLimitPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TokenRateLimitPolicySpec   `json:"spec,omitempty"`
	Status TokenRateLimitPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TokenRateLimitPolicyList contains a list of TokenRateLimitPolicy.
type TokenRateLimitPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TokenRateLimitPolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &TokenRateLimitPolicy{}, &TokenRateLimitPolicyList{})
		return nil
	})
}
