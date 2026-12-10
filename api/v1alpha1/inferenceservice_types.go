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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// +kubebuilder:validation:Enum=Running;Stopped
type DesiredState string

const (
	DesiredStateRunning DesiredState = "Running"
	DesiredStateStopped DesiredState = "Stopped"
)

// +kubebuilder:validation:Enum=DedicatedTenant;PublicMaaS;SharedMultiLoRA;RLRollout
type PoolMode string

const (
	PoolModeDedicatedTenant PoolMode = "DedicatedTenant"
	PoolModePublicMaaS      PoolMode = "PublicMaaS"
	PoolModeSharedMultiLoRA PoolMode = "SharedMultiLoRA"
	PoolModeRLRollout       PoolMode = "RLRollout"
)

// +kubebuilder:validation:Enum=OnDemand;Spot
type BillingMode string

const (
	BillingModeOnDemand BillingMode = "OnDemand"
	BillingModeSpot     BillingMode = "Spot"
)

// +kubebuilder:validation:Enum=vllm;sglang;triton
type EngineType string

const (
	EngineVLLM   EngineType = "vllm"
	EngineSGLang EngineType = "sglang"
	EngineTriton EngineType = "triton"
)

// +kubebuilder:validation:Enum=Auto;SingleNode;MultiNode;Disaggregated
type TopologyMode string

const (
	TopologyAuto          TopologyMode = "Auto"
	TopologySingleNode    TopologyMode = "SingleNode"
	TopologyMultiNode     TopologyMode = "MultiNode"
	TopologyDisaggregated TopologyMode = "Disaggregated"
)

// +kubebuilder:validation:Enum=Heuristic;PreciseEvents
type KVCacheRoutingMode string

const (
	KVCacheRoutingHeuristic     KVCacheRoutingMode = "Heuristic"
	KVCacheRoutingPreciseEvents KVCacheRoutingMode = "PreciseEvents"
)

// +kubebuilder:validation:Enum=Dedicated;Shared;Disabled
type EPPMode string

const (
	EPPModeDedicated EPPMode = "Dedicated"
	EPPModeShared    EPPMode = "Shared"
	EPPModeDisabled  EPPMode = "Disabled"
)

// +kubebuilder:validation:Enum=RollingUpdate;Canary;ManualBatch
type RolloutStrategy string

const (
	RolloutRollingUpdate RolloutStrategy = "RollingUpdate"
	RolloutCanary        RolloutStrategy = "Canary"
	RolloutManualBatch   RolloutStrategy = "ManualBatch"
)

// ServicePhase represents the reconciled status of an InferenceService.
type ServicePhase string

const (
	ServicePhasePending      ServicePhase = "Pending"
	ServicePhaseWarmingCache ServicePhase = "WarmingCache"
	ServicePhaseStarting     ServicePhase = "Starting"
	ServicePhaseReady        ServicePhase = "Ready"
	ServicePhaseUpdating     ServicePhase = "Updating"
	ServicePhaseDegraded     ServicePhase = "Degraded"
	ServicePhaseStopped      ServicePhase = "Stopped"
	ServicePhaseScaledToZero ServicePhase = "ScaledToZero"
)

// InferProbeSpec configures one HTTP health probe for the engine container.
type InferProbeSpec struct {
	// Enabled toggles this probe. When omitted, defaults depend on probe type.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// Path overrides the default HTTP health endpoint path.
	// +optional
	Path string `json:"path,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	InitialDelaySeconds int32 `json:"initialDelaySeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +optional
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +optional
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
}

// InferProbesSpec groups startup, readiness, and liveness probe overrides.
type InferProbesSpec struct {
	// +optional
	Startup *InferProbeSpec `json:"startup,omitempty"`
	// +optional
	Readiness *InferProbeSpec `json:"readiness,omitempty"`
	// +optional
	Liveness *InferProbeSpec `json:"liveness,omitempty"`
}

// InferPDBSpec configures a PodDisruptionBudget for serving workloads.
type InferPDBSpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// MinAvailable accepts an integer or percentage string (e.g. "1" or "50%").
	// Mutually exclusive with MaxUnavailable.
	// +optional
	MinAvailable string `json:"minAvailable,omitempty"`
	// MaxUnavailable accepts an integer or percentage string (e.g. "1" or "25%").
	// Mutually exclusive with MinAvailable.
	// +optional
	MaxUnavailable string `json:"maxUnavailable,omitempty"`
}

// InferAvailabilitySpec configures PodDisruptionBudget and graceful shutdown behavior.
type InferAvailabilitySpec struct {
	// +optional
	PDB *InferPDBSpec `json:"pdb,omitempty"`
	// TerminationGracePeriodSeconds overrides Pod terminationGracePeriodSeconds (default 120).
	// +kubebuilder:validation:Minimum=0
	// +optional
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// PreStopSleepSeconds injects a preStop sleep hook before SIGTERM (default 15 when >0).
	// +kubebuilder:validation:Minimum=0
	// +optional
	PreStopSleepSeconds *int32 `json:"preStopSleepSeconds,omitempty"`
}

// InferNetworkPolicySpec controls automatic NetworkPolicy generation for tenant isolation.
type InferNetworkPolicySpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// AllowedIngressNamespaces lists namespaces permitted to reach the serving port
	// (in addition to the service's own namespace).
	// +optional
	AllowedIngressNamespaces []string `json:"allowedIngressNamespaces,omitempty"`
	// MonitoringNamespace permits Prometheus scraping on the serving port from this namespace.
	// +optional
	MonitoringNamespace string `json:"monitoringNamespace,omitempty"`
}

// InferEngineSpec configures the model serving engine container.
type InferEngineSpec struct {
	// +kubebuilder:default=vllm
	// +optional
	Type EngineType `json:"type,omitempty"`
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// +optional
	MaxModelLen int32 `json:"maxModelLen,omitempty"`
	// +optional
	GPUMemoryUtilization string `json:"gpuMemoryUtilization,omitempty"`
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// Probes customizes startup, readiness, and liveness probes for the engine container.
	// +optional
	Probes *InferProbesSpec `json:"probes,omitempty"`
}

// InferDisaggRoleSpec configures prefill or decode pools for Disaggregated topology.
type InferDisaggRoleSpec struct {
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	TensorParallelSize int32 `json:"tensorParallelSize,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	PipelineParallelSize int32 `json:"pipelineParallelSize,omitempty"`
	// +optional
	ResourcesPerWorker WorkerResources `json:"resourcesPerWorker,omitempty"`
	// Autoscaling configures independent scaling for this prefill/decode pool.
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
}

// InferTopologySpec declares single-node, multi-node LWS, or P/D-disaggregated topology.
type InferTopologySpec struct {
	// +kubebuilder:default=Auto
	// +optional
	Mode TopologyMode `json:"mode,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	TensorParallelSize int32 `json:"tensorParallelSize,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	PipelineParallelSize int32 `json:"pipelineParallelSize,omitempty"`
	// +optional
	ExpertParallel bool `json:"expertParallel,omitempty"`
	// KVTransferBackend sets the P/D transfer backend ("nixl-rdma" or "mooncake-rdma").
	// +optional
	KVTransferBackend string `json:"kvTransferBackend,omitempty"`
	// +optional
	ResourcesPerWorker WorkerResources `json:"resourcesPerWorker,omitempty"`
	// +optional
	PrefillPool *InferDisaggRoleSpec `json:"prefillPool,omitempty"`
	// +optional
	DecodePool *InferDisaggRoleSpec `json:"decodePool,omitempty"`
}

// RoutingAndCacheSpec configures llm-d EPP routing and multi-tier KV caching.
type RoutingAndCacheSpec struct {
	// +kubebuilder:default=Heuristic
	// +optional
	KVCacheRoutingMode KVCacheRoutingMode `json:"kvCacheRoutingMode,omitempty"`
	// +optional
	EnforceTenantCacheSalt bool `json:"enforceTenantCacheSalt,omitempty"`
	// +optional
	CPUOffloadGiB int32 `json:"cpuOffloadGiB,omitempty"`
	// +optional
	TargetTTFTMilliseconds int32 `json:"targetTTFTMilliseconds,omitempty"`
	// +optional
	TargetTPOTMilliseconds int32 `json:"targetTPOTMilliseconds,omitempty"`
	// EPPImage optionally overrides the Endpoint Picker deployment image.
	// +optional
	EPPImage string `json:"eppImage,omitempty"`
	// EPPMode selects Dedicated (per-service EPP Deployment), Shared (cluster shared EPP),
	// or Disabled (no EPP/InferencePool). When omitted, inherits manager default.
	// +optional
	EPPMode EPPMode `json:"eppMode,omitempty"`
	// SharedEPPServiceRef optionally overrides the shared EPP Service when eppMode is Shared.
	// +optional
	SharedEPPServiceRef *ObjectRef `json:"sharedEPPServiceRef,omitempty"`
}

// MultiLoRASpec declares capacity bounds for dynamically loaded LoRA adapters.
type MultiLoRASpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// +optional
	MaxActiveLoRAsPerReplica int32 `json:"maxActiveLoRAsPerReplica,omitempty"`
	// +optional
	MaxCPULoRAsPerReplica int32 `json:"maxCPULoRAsPerReplica,omitempty"`
	// +optional
	MaxLoRARank int32 `json:"maxLoRARank,omitempty"`
}

// InferCronSchedule overrides autoscaling bounds during a UTC hour window.
type InferCronSchedule struct {
	Name string `json:"name"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=23
	StartHourUTC int32 `json:"startHourUTC"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=23
	EndHourUTC int32 `json:"endHourUTC"`
	// +optional
	MinReplicas *int32 `json:"minReplicas,omitempty"`
	// +optional
	MaxReplicas *int32 `json:"maxReplicas,omitempty"`
	// DaysOfWeek uses Go time.Weekday (0=Sunday .. 6=Saturday). Empty matches every day.
	// +optional
	DaysOfWeek []int32 `json:"daysOfWeek,omitempty"`
}

// AutoscalingSpec configures KEDA/HPA scaling and scheduled windows.
type AutoscalingSpec struct {
	// +optional
	MinReplicas *int32 `json:"minReplicas,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxReplicas int32 `json:"maxReplicas"`
	// +optional
	ScaleUpQueueDepthThreshold int32 `json:"scaleUpQueueDepthThreshold,omitempty"`
	// +optional
	ScaleUpKVCacheThresholdPercent int32 `json:"scaleUpKVCacheThresholdPercent,omitempty"`
	// +optional
	StabilizationWindowSeconds int32 `json:"stabilizationWindowSeconds,omitempty"`
	// +optional
	CronSchedules []InferCronSchedule `json:"cronSchedules,omitempty"`
	// PrometheusAddress overrides the cluster default Prometheus URL used by KEDA triggers.
	// +optional
	PrometheusAddress string `json:"prometheusAddress,omitempty"`
	// CustomMetricQueries overrides default PromQL queries keyed by "queueDepth" or "kvCache".
	// +optional
	CustomMetricQueries map[string]string `json:"customMetricQueries,omitempty"`
	// IdleTimeoutSeconds scales the workload to zero after this many seconds of inactivity
	// when minReplicas is 0.
	// +kubebuilder:validation:Minimum=0
	// +optional
	IdleTimeoutSeconds int32 `json:"idleTimeoutSeconds,omitempty"`
	// ScaleToZeroActivatorService names the activator Service that buffers requests while
	// waking a scaled-to-zero InferenceService.
	// +optional
	ScaleToZeroActivatorService string `json:"scaleToZeroActivatorService,omitempty"`
}

// RolloutSpec configures staged deployment updates or canary splits.
type RolloutSpec struct {
	// +kubebuilder:default=RollingUpdate
	// +optional
	Strategy RolloutStrategy `json:"strategy,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	CanaryWeight int32 `json:"canaryWeight,omitempty"`
	// +optional
	MaxSurge int32 `json:"maxSurge,omitempty"`
	// +optional
	MaxUnavailable int32 `json:"maxUnavailable,omitempty"`
	// Action accepts "promote" or "rollback" for ManualBatch/Canary transitions.
	// +optional
	Action string `json:"action,omitempty"`
}

// InferPort declares an extra container/service port.
type InferPort struct {
	Name     string          `json:"name"`
	Port     int32           `json:"port"`
	Protocol corev1.Protocol `json:"protocol,omitempty"`
}

// InferVolume declares an extra PVC mount into worker containers.
type InferVolume struct {
	Name      string `json:"name"`
	ClaimName string `json:"claimName"`
	MountPath string `json:"mountPath"`
	// +optional
	SubPath string `json:"subPath,omitempty"`
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`
}

// InferRoutingSpec optionally projects a ModelRoute companion that exposes this
// service as a logical model on the platform gateway. Setting the block without
// enabled=false turns the projection on.
type InferRoutingSpec struct {
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// ModelName defaults to the InferenceService name.
	// +optional
	ModelName string `json:"modelName,omitempty"`
	// +kubebuilder:default=TenantPrivate
	// +optional
	Visibility RouteVisibility `json:"visibility,omitempty"`
	// GatewayRef defaults to the platform default gateway in this namespace.
	// +optional
	GatewayRef *ObjectRef `json:"gatewayRef,omitempty"`
	// +optional
	Pricing *ModelPricingSpec `json:"pricing,omitempty"`
	// Hostnames optionally restricts the companion HTTPRoute to these hostnames.
	// +optional
	Hostnames []string `json:"hostnames,omitempty"`
	// BackendKind selects whether the companion ModelRoute targets InferencePool (default) or Service.
	// +optional
	BackendKind RouteBackendKind `json:"backendKind,omitempty"`
	// RequestTimeoutSeconds sets Gateway API HTTPRoute request timeout (in seconds).
	// +kubebuilder:validation:Minimum=0
	// +optional
	RequestTimeoutSeconds int32 `json:"requestTimeoutSeconds,omitempty"`
}

// InferRateLimitSpec optionally projects a TokenRateLimitPolicy companion for
// this service. Setting the block without enabled=false turns it on.
type InferRateLimitSpec struct {
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// +kubebuilder:default=default
	// +optional
	DefaultTier string `json:"defaultTier,omitempty"`
	// TargetGatewayRef defaults to spec.routing.gatewayRef, then to the
	// platform default gateway in this namespace.
	// +optional
	TargetGatewayRef *ObjectRef `json:"targetGatewayRef,omitempty"`
	// +optional
	RequestsPerMinute int32 `json:"requestsPerMinute,omitempty"`
	// +optional
	TokensPerMinute int64 `json:"tokensPerMinute,omitempty"`
	// +optional
	MaxConcurrentStreams int32 `json:"maxConcurrentStreams,omitempty"`
	// +optional
	MaxOutputTokensPerRequest int32 `json:"maxOutputTokensPerRequest,omitempty"`
}

// InferLoRASpec declares one LoRABinding companion managed with this service.
type InferLoRASpec struct {
	// Name identifies the binding in companion names; it defaults to
	// exposedModelName, then artifactName.
	// +optional
	Name string `json:"name,omitempty"`
	// +kubebuilder:validation:MinLength=1
	ArtifactName string `json:"artifactName"`
	// ArtifactNamespace defaults to the InferenceService namespace.
	// +optional
	ArtifactNamespace string `json:"artifactNamespace,omitempty"`
	// +kubebuilder:validation:MinLength=1
	ExposedModelName string `json:"exposedModelName"`
}

// InferenceServiceSpec defines the desired serving pool topology and policies.
type InferenceServiceSpec struct {
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// +kubebuilder:default=Running
	// +optional
	DesiredState DesiredState `json:"desiredState,omitempty"`
	// +kubebuilder:default=DedicatedTenant
	// +optional
	PoolMode PoolMode `json:"poolMode,omitempty"`
	// +kubebuilder:default=OnDemand
	// +optional
	BillingMode BillingMode `json:"billingMode,omitempty"`
	// +optional
	PricePerReplicaHour string `json:"pricePerReplicaHour,omitempty"`
	// +optional
	QueueName string `json:"queueName,omitempty"`
	// +optional
	InstanceType string `json:"instanceType,omitempty"`
	// InstanceTypeRef names a cluster-scoped workspace.scclabs.dev/v1alpha1
	// InstanceType flavor. When set, the flavor seeds
	// topology.resourcesPerWorker (and each disaggregated pool that leaves them
	// unset) and contributes its nodeSelector and toleration to scheduling.
	// +optional
	InstanceTypeRef string `json:"instanceTypeRef,omitempty"`
	// +optional
	ModelRef ModelRef        `json:"modelRef,omitempty"`
	Engine   InferEngineSpec `json:"engine"`
	// +optional
	Topology InferTopologySpec `json:"topology,omitempty"`
	// +optional
	RoutingAndCache RoutingAndCacheSpec `json:"routingAndCache,omitempty"`
	// +optional
	MultiLoRA *MultiLoRASpec `json:"multiLoRA,omitempty"`
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
	// +optional
	Rollout *RolloutSpec `json:"rollout,omitempty"`
	// +optional
	ExtraPorts []InferPort `json:"extraPorts,omitempty"`
	// +optional
	Volumes []InferVolume `json:"volumes,omitempty"`
	// Routing optionally projects a ModelRoute companion that publishes this
	// service as a logical model.
	// +optional
	Routing *InferRoutingSpec `json:"routing,omitempty"`
	// RateLimit optionally projects a TokenRateLimitPolicy companion for the
	// gateway that fronts this service.
	// +optional
	RateLimit *InferRateLimitSpec `json:"rateLimit,omitempty"`
	// LoRAs declares LoRABinding companions managed with this service.
	// +optional
	LoRAs []InferLoRASpec `json:"loras,omitempty"`
	// Scheduling constrains where serving, prefill, and decode workers run.
	// +optional
	Scheduling InferSchedulingSpec `json:"scheduling,omitempty"`
	// Availability configures PodDisruptionBudget and graceful shutdown behavior.
	// +optional
	Availability *InferAvailabilitySpec `json:"availability,omitempty"`
	// NetworkPolicy optionally renders a NetworkPolicy restricting access to serving and internal ports.
	// +optional
	NetworkPolicy *InferNetworkPolicySpec `json:"networkPolicy,omitempty"`
	// FallbackServiceRef optionally names a backup InferenceService for Spot preemption
	// or degraded fallback, projected into the companion ModelRoute.
	// +optional
	FallbackServiceRef *ObjectRef `json:"fallbackServiceRef,omitempty"`
}

// InferSchedulingSpec places workers on matching nodes. A configured
// instanceTypeRef merges its flavor into these fields, with the explicit
// entries winning on conflict.
type InferSchedulingSpec struct {
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// +optional
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`
	// +optional
	RuntimeClassName *string `json:"runtimeClassName,omitempty"`
	// SpreadAcrossZones automatically adds a zone-level TopologySpreadConstraint when true.
	// +optional
	SpreadAcrossZones bool `json:"spreadAcrossZones,omitempty"`
}

// InferenceServiceStatus reports observed compilation, llm-d endpoints, and billing segments.
type InferenceServiceStatus struct {
	Phase               ServicePhase     `json:"phase,omitempty"`
	Message             string           `json:"message,omitempty"`
	ObservedGeneration  int64            `json:"observedGeneration,omitempty"`
	ActiveModelDigest   string           `json:"activeModelDigest,omitempty"`
	InstanceType        string           `json:"instanceType,omitempty"`
	BoundModelCache     string           `json:"boundModelCache,omitempty"`
	InferencePoolName   string           `json:"inferencePoolName,omitempty"`
	EPPServiceEndpoint  string           `json:"eppServiceEndpoint,omitempty"`
	ReadyReplicas       int32            `json:"readyReplicas,omitempty"`
	CanaryReadyReplicas int32            `json:"canaryReadyReplicas,omitempty"`
	DesiredReplicas     int32            `json:"desiredReplicas,omitempty"`
	ActiveLoRABindings  int32            `json:"activeLoRABindings,omitempty"`
	CurrentRevision     string           `json:"currentRevision,omitempty"`
	CanaryRevision      string           `json:"canaryRevision,omitempty"`
	LastActiveTime      *metav1.Time     `json:"lastActiveTime,omitempty"`
	Segments            []BillingSegment `json:"segments,omitempty"`
	// BillingTotals accumulates the segments trimmed from Segments by the
	// 64-segment cap, so no billed time is lost from the CR.
	// +optional
	BillingTotals BillingTotals      `json:"billingTotals,omitempty"`
	Conditions    []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=isvc
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.status.desiredReplicas`
// +kubebuilder:printcolumn:name="EPP",type=string,JSONPath=`.status.eppServiceEndpoint`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// InferenceService declares a distributed inference model pool backed by Deployments/LWS and llm-d.
type InferenceService struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   InferenceServiceSpec   `json:"spec,omitempty"`
	Status InferenceServiceStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// InferenceServiceList contains a list of InferenceService.
type InferenceServiceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []InferenceService `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &InferenceService{}, &InferenceServiceList{})
		return nil
	})
}
