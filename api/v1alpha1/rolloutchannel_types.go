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

// RolloutChannelPhase tracks atomic weight sync state between RL actors and rollout engines.
type RolloutChannelPhase string

const (
	RolloutChannelIdle           RolloutChannelPhase = "Idle"
	RolloutChannelDraining       RolloutChannelPhase = "Draining"
	RolloutChannelSyncingWeights RolloutChannelPhase = "SyncingWeights"
	RolloutChannelFlushingCache  RolloutChannelPhase = "FlushingCache"
	RolloutChannelServing        RolloutChannelPhase = "Serving"
	RolloutChannelFaulted        RolloutChannelPhase = "Faulted"
)

// RolloutTransportSpec configures drain, RDMA weight broadcast, and KV flush behavior.
type RolloutTransportSpec struct {
	// +kubebuilder:default=nccl-rdma
	// +kubebuilder:validation:Enum=nccl-rdma;nixl-rdma
	// +optional
	Protocol string `json:"protocol,omitempty"`
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	// +optional
	DrainTimeoutSeconds int32 `json:"drainTimeoutSeconds,omitempty"`
	// +optional
	AbortInFlightOnTimeout bool `json:"abortInFlightOnTimeout,omitempty"`
	// +kubebuilder:default=true
	// +optional
	FlushEPPAndEngineKVCache *bool `json:"flushEPPAndEngineKVCache,omitempty"`
}

// RolloutChannelSpec couples an upstream RL actor workload to an RLRollout InferenceService.
type RolloutChannelSpec struct {
	TrainTaskRef ObjectRef `json:"trainTaskRef"`
	// TrainTaskAPIGroup optionally overrides the upstream actor API group (default trainjob.scclabs.dev).
	// +optional
	TrainTaskAPIGroup string `json:"trainTaskAPIGroup,omitempty"`
	// TrainTaskKind optionally overrides the upstream actor Kind (default TrainTask).
	// +optional
	TrainTaskKind     string               `json:"trainTaskKind,omitempty"`
	RolloutServiceRef ObjectRef            `json:"rolloutServiceRef"`
	Transport         RolloutTransportSpec `json:"transport,omitempty"`
	// TargetPolicyVersion triggers a new synchronized policy barrier when updated.
	// +optional
	TargetPolicyVersion string `json:"targetPolicyVersion,omitempty"`
}

// RolloutChannelStatus reports synchronization version and counts.
type RolloutChannelStatus struct {
	Phase                        RolloutChannelPhase `json:"phase,omitempty"`
	Message                      string              `json:"message,omitempty"`
	ActivePolicyVersion          string              `json:"activePolicyVersion,omitempty"`
	LastSyncDurationMilliseconds int64               `json:"lastSyncDurationMilliseconds,omitempty"`
	TotalSyncCount               int64               `json:"totalSyncCount,omitempty"`
	ObservedGeneration           int64               `json:"observedGeneration,omitempty"`
	Conditions                   []metav1.Condition  `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=rchan
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Policy",type=string,JSONPath=`.status.activePolicyVersion`
// +kubebuilder:printcolumn:name="Syncs",type=integer,JSONPath=`.status.totalSyncCount`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// RolloutChannel coordinates RL online sampling drains, RDMA weight broadcasts, and KV flushes.
type RolloutChannel struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RolloutChannelSpec   `json:"spec,omitempty"`
	Status RolloutChannelStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// RolloutChannelList contains a list of RolloutChannel.
type RolloutChannelList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RolloutChannel `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &RolloutChannel{}, &RolloutChannelList{})
		return nil
	})
}
