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

// Package inferpack compiles InferSvc CRDs into Kubernetes Deployments,
// Services, LeaderWorkerSets, llm-d InferencePools/EPP, KEDA ScaledObjects,
// Gateway HTTPRoutes, and TokenRateLimitPolicy ConfigMaps without performing I/O.
package inferpack

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const (
	// DefaultServingPort is the OpenAI-compatible HTTP port exposed by engine containers.
	DefaultServingPort = int32(8000)
	// DefaultEPPPort is the gRPC ExtProc port exposed by llm-d Endpoint Picker.
	DefaultEPPPort = int32(9002)
	// DefaultEPPHealthPort is the gRPC health-check port of the Endpoint Picker (upstream default).
	DefaultEPPHealthPort = int32(9003)
	// DefaultEPPImage is used when RoutingAndCacheSpec.EPPImage is omitted. v1.5.0 is the newest
	// epp image tag that serves inference.networking.k8s.io/v1 InferencePools (its runner takes
	// kebab-case flags) and whose InferencePool schema matches the v1.6.2 CRD in testdata. The
	// lwepp image of v1.6.x is a round-robin reference implementation, so it is not used here.
	DefaultEPPImage = "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0"
	// InferencePoolGroup is the API group of the InferencePool the Endpoint Picker watches.
	InferencePoolGroup = "inference.networking.k8s.io"
	// DefaultModelMountPath is where model weights appear in engine containers.
	DefaultModelMountPath = "/models"
	// DefaultShmVolumeName is the shared memory volume name.
	DefaultShmVolumeName = "dshm"
	// DefaultModelVolumeName is the read-only model weight PVC volume name.
	DefaultModelVolumeName = "model-weights"

	roleServing = "serving"
	roleCanary  = "canary"
	rolePrefill = "prefill"
	roleDecode  = "decode"
	roleEPP     = "epp"

	gpuResourceKey  = corev1.ResourceName("nvidia.com/gpu")
	rdmaResourceKey = corev1.ResourceName("rdma/hca")
)

// IsBillingRole reports whether Pods with this serving role are billed by
// metering. EPP Pods carry the InferenceService label but only route traffic
// instead of holding model weights, so they are not billed (#65).
func IsBillingRole(role string) bool {
	switch role {
	case roleServing, rolePrefill, roleDecode, roleCanary:
		return true
	}
	return false
}

// ModelMountSpec describes the resolved storage location of model weights.
type ModelMountSpec struct {
	PVCName      string
	SubPath      string
	MountPath    string
	ActiveDigest string
	BoundCache   string
}

// EffectiveTopology resolves Auto topology to SingleNode or MultiNode.
func EffectiveTopology(spec v1.InferTopologySpec) v1.TopologyMode {
	if spec.Mode != "" && spec.Mode != v1.TopologyAuto {
		return spec.Mode
	}
	tp := max(spec.TensorParallelSize, 1)
	pp := max(spec.PipelineParallelSize, 1)
	gpusPerWorker := max(spec.ResourcesPerWorker.GPUs, 1)
	if tp*pp > gpusPerWorker {
		return v1.TopologyMultiNode
	}
	return v1.TopologySingleNode
}

// ComputeDesiredReplicas calculates the desired replica count in the unit the
// workloads take: LeaderWorkerSet groups for MultiNode, replicas otherwise.
// It honors Stopped and Autoscaling bounds, and feeds RenderLeaderWorkerSet's
// spec.replicas directly.
func ComputeDesiredReplicas(svc *v1.InferenceService) int32 {
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		return 0
	}
	if EffectiveTopology(svc.Spec.Topology) == v1.TopologyDisaggregated {
		var total int32
		if svc.Spec.Topology.PrefillPool != nil {
			total += max(svc.Spec.Topology.PrefillPool.Replicas, 1)
		}
		if svc.Spec.Topology.DecodePool != nil {
			total += max(svc.Spec.Topology.DecodePool.Replicas, 1)
		}
		if total > 0 {
			return total
		}
	}
	desired := max(svc.Spec.Topology.Replicas, 1)
	if svc.Spec.Autoscaling != nil && svc.Spec.Autoscaling.MinReplicas != nil {
		desired = *svc.Spec.Autoscaling.MinReplicas
	}
	return desired
}

// LeaderWorkerGroupSize returns the Pods in one MultiNode group: the pipeline
// parallel size, but never fewer than a leader plus one worker. It is the single
// source of the LeaderWorkerSet size, so status and spec cannot drift (#64).
func LeaderWorkerGroupSize(svc *v1.InferenceService) int32 {
	return max(svc.Spec.Topology.PipelineParallelSize, 2)
}

// ComputeDesiredPods returns the desired serving Pod count, the unit status and
// metering use. MultiNode counts groupSize Pods per group; Disaggregated already
// sums one Pod per pool replica; other topologies match ComputeDesiredReplicas.
func ComputeDesiredPods(svc *v1.InferenceService) int32 {
	desired := ComputeDesiredReplicas(svc)
	if EffectiveTopology(svc.Spec.Topology) == v1.TopologyMultiNode {
		return desired * LeaderWorkerGroupSize(svc)
	}
	return desired
}

// RevisionHash computes a deterministic 8-hex-char revision tag for rollout tracking.
func RevisionHash(svc *v1.InferenceService) string {
	raw := fmt.Sprintf("%s|%s|%v|%d|%s",
		svc.Spec.Engine.Image,
		svc.Spec.Engine.Type,
		svc.Spec.Engine.ExtraArgs,
		svc.Spec.Topology.TensorParallelSize,
		svc.Spec.ModelRef.Name+":"+svc.Spec.ModelRef.PVCName,
	)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:4])
}

// EngineArgs renders the container CLI arguments for the selected inference engine.
func EngineArgs(svc *v1.InferenceService, modelPath string, tp, pp int32) []string {
	if modelPath == "" {
		modelPath = DefaultModelMountPath
	}
	tp = max(tp, 1)
	pp = max(pp, 1)
	engineType := svc.Spec.Engine.Type
	if engineType == "" {
		engineType = v1.EngineVLLM
	}

	var args []string
	switch engineType {
	case v1.EngineSGLang:
		args = append(args, "--model-path="+modelPath, "--port="+strconv.Itoa(int(DefaultServingPort)),
			"--tp="+strconv.Itoa(int(tp)), "--pp="+strconv.Itoa(int(pp)))
	case v1.EngineTriton:
		args = append(args, "--model-repository="+modelPath, "--http-port="+strconv.Itoa(int(DefaultServingPort)))
	default:
		args = append(args, "--model="+modelPath, "--served-model-name="+svc.Name,
			"--port="+strconv.Itoa(int(DefaultServingPort)),
			"--tensor-parallel-size="+strconv.Itoa(int(tp)),
			"--pipeline-parallel-size="+strconv.Itoa(int(pp)))
		if svc.Spec.Topology.ExpertParallel {
			args = append(args, "--enable-expert-parallel")
		}
		if svc.Spec.Engine.MaxModelLen > 0 {
			args = append(args, "--max-model-len="+strconv.Itoa(int(svc.Spec.Engine.MaxModelLen)))
		}
		if svc.Spec.Engine.GPUMemoryUtilization != "" {
			args = append(args, "--gpu-memory-utilization="+svc.Spec.Engine.GPUMemoryUtilization)
		}
		if svc.Spec.MultiLoRA != nil && svc.Spec.MultiLoRA.Enabled {
			args = append(args, "--enable-lora")
			if svc.Spec.MultiLoRA.MaxActiveLoRAsPerReplica > 0 {
				args = append(args, "--max-loras="+strconv.Itoa(int(svc.Spec.MultiLoRA.MaxActiveLoRAsPerReplica)))
			}
			if svc.Spec.MultiLoRA.MaxCPULoRAsPerReplica > 0 {
				args = append(args, "--max-cpu-loras="+strconv.Itoa(int(svc.Spec.MultiLoRA.MaxCPULoRAsPerReplica)))
			}
			if svc.Spec.MultiLoRA.MaxLoRARank > 0 {
				args = append(args, "--max-lora-rank="+strconv.Itoa(int(svc.Spec.MultiLoRA.MaxLoRARank)))
			}
		}
		if svc.Spec.RoutingAndCache.KVCacheRoutingMode == v1.KVCacheRoutingPreciseEvents {
			args = append(args, `--kv-events-config={"enable_kv_cache_events":true}`)
		}
		if svc.Spec.RoutingAndCache.CPUOffloadGiB > 0 {
			args = append(args, "--cpu-offload-gb="+strconv.Itoa(int(svc.Spec.RoutingAndCache.CPUOffloadGiB)))
		}
	}
	return append(args, svc.Spec.Engine.ExtraArgs...)
}

// RenderDeployments compiles SingleNode (+ optional Canary) or Disaggregated Deployments.
func RenderDeployments(svc *v1.InferenceService, mount ModelMountSpec) []*appsv1.Deployment {
	topo := EffectiveTopology(svc.Spec.Topology)
	switch topo {
	case v1.TopologyDisaggregated:
		return renderDisaggregatedDeployments(svc, mount)
	case v1.TopologyMultiNode:
		return nil
	default:
		replicas := ComputeDesiredReplicas(svc)
		tp := max(svc.Spec.Topology.TensorParallelSize, 1)
		pp := max(svc.Spec.Topology.PipelineParallelSize, 1)
		primary := renderSingleDeployment(svc, svc.Name, roleServing, replicas, tp, pp,
			svc.Spec.Topology.ResourcesPerWorker, mount, false)
		out := []*appsv1.Deployment{primary}
		if svc.Spec.Rollout != nil && svc.Spec.Rollout.Strategy == v1.RolloutCanary &&
			svc.Spec.Rollout.CanaryWeight > 0 && svc.Spec.Rollout.Action != "rollback" &&
			svc.Spec.DesiredState != v1.DesiredStateStopped {
			canaryReplicas := max((replicas*svc.Spec.Rollout.CanaryWeight+99)/100, 1)
			out = append(out, renderSingleDeployment(svc, svc.Name+"-canary", roleCanary, canaryReplicas, tp, pp,
				svc.Spec.Topology.ResourcesPerWorker, mount, false))
		}
		return out
	}
}

func renderDisaggregatedDeployments(svc *v1.InferenceService, mount ModelMountSpec) []*appsv1.Deployment {
	stopped := svc.Spec.DesiredState == v1.DesiredStateStopped
	var out []*appsv1.Deployment
	if p := svc.Spec.Topology.PrefillPool; p != nil {
		reps := max(p.Replicas, 1)
		if stopped {
			reps = 0
		}
		out = append(out, renderSingleDeployment(svc, svc.Name+"-prefill", rolePrefill, reps,
			p.TensorParallelSize, p.PipelineParallelSize, p.ResourcesPerWorker, mount, true))
	}
	if d := svc.Spec.Topology.DecodePool; d != nil {
		reps := max(d.Replicas, 1)
		if stopped {
			reps = 0
		}
		out = append(out, renderSingleDeployment(svc, svc.Name+"-decode", roleDecode, reps,
			d.TensorParallelSize, d.PipelineParallelSize, d.ResourcesPerWorker, mount, true))
	}
	return out
}

func renderSingleDeployment(
	svc *v1.InferenceService,
	name, role string,
	replicas, tp, pp int32,
	res v1.WorkerResources,
	mount ModelMountSpec,
	forceRDMA bool,
) *appsv1.Deployment {
	labels := WorkloadLabels(svc, role)
	podTemplate := BuildWorkerPodTemplate(svc, role, tp, pp, res, mount, forceRDMA)
	if role != roleServing {
		podTemplate.Labels[v1.LabelRole] = role
	}

	var strategy appsv1.DeploymentStrategy
	if svc.Spec.Rollout != nil && (svc.Spec.Rollout.MaxSurge > 0 || svc.Spec.Rollout.MaxUnavailable > 0) {
		strategy = appsv1.DeploymentStrategy{
			Type: appsv1.RollingUpdateDeploymentStrategyType,
			RollingUpdate: &appsv1.RollingUpdateDeployment{
				MaxSurge:       &intstr.IntOrString{Type: intstr.Int, IntVal: svc.Spec.Rollout.MaxSurge},
				MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: svc.Spec.Rollout.MaxUnavailable},
			},
		}
	}

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: svc.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelService: svc.Name,
					v1.LabelRole:    role,
				},
			},
			Strategy: strategy,
			Template: podTemplate,
		},
	}
}

// RenderLeaderWorkerSet builds a leaderworkerset.x-k8s.io/v1 object for MultiNode serving.
func RenderLeaderWorkerSet(svc *v1.InferenceService, mount ModelMountSpec) (*unstructured.Unstructured, error) {
	replicas := int64(ComputeDesiredReplicas(svc))
	groupSize := int64(LeaderWorkerGroupSize(svc))
	pp := max(svc.Spec.Topology.PipelineParallelSize, 1)
	tp := max(svc.Spec.Topology.TensorParallelSize, 1)

	leaderTmpl := BuildWorkerPodTemplate(svc, roleServing, tp, pp, svc.Spec.Topology.ResourcesPerWorker, mount, true)
	leaderSpec, err := podTemplateToMap(leaderTmpl)
	if err != nil {
		return nil, fmt.Errorf("convert LeaderWorkerSet leader template: %w", err)
	}
	// Only the leader exposes the HTTP serving port, so only it carries HTTP probes.
	workerTmpl := leaderTmpl.DeepCopy()
	for i := range workerTmpl.Spec.Containers {
		workerTmpl.Spec.Containers[i].ReadinessProbe = nil
		workerTmpl.Spec.Containers[i].StartupProbe = nil
	}
	workerSpec, err := podTemplateToMap(*workerTmpl)
	if err != nil {
		return nil, fmt.Errorf("convert LeaderWorkerSet worker template: %w", err)
	}

	return newNamespacedUnstructured(
		"leaderworkerset.x-k8s.io/v1",
		"LeaderWorkerSet",
		svc.Name,
		svc.Namespace,
		WorkloadLabels(svc, roleServing),
		map[string]any{
			"replicas": replicas,
			"leaderWorkerTemplate": map[string]any{
				"size":           groupSize,
				"restartPolicy":  "RecreateGroupOnPodRestart",
				"leaderTemplate": leaderSpec,
				"workerTemplate": workerSpec,
			},
		},
	), nil
}

// podTemplateToMap converts a complete PodTemplateSpec (metadata and spec) into the
// unstructured form LeaderWorkerSet templates take. The converter covers every field of
// the typed API, so PodSpec fields need no hand-written mapping here.
func podTemplateToMap(tmpl corev1.PodTemplateSpec) (map[string]any, error) {
	out, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&tmpl)
	if err != nil {
		return nil, err
	}
	// A zero metav1.Time converts to creationTimestamp: null, which server-side apply
	// would otherwise send on every reconcile.
	unstructured.RemoveNestedField(out, fieldMetadata, "creationTimestamp")
	return out, nil
}

// BuildWorkerPodTemplate constructs the PodTemplateSpec for inference engine pods.
func BuildWorkerPodTemplate(
	svc *v1.InferenceService,
	role string,
	tp, pp int32,
	res v1.WorkerResources,
	mount ModelMountSpec,
	forceRDMA bool,
) corev1.PodTemplateSpec {
	labels := WorkloadLabels(svc, role)
	if role != roleServing {
		labels[v1.LabelRole] = role
	}
	if servesUserTraffic(role) {
		labels[v1.LabelServing] = v1.LabelServingValue
	}

	cpuQty := parseQty(res.CPU, "8")
	memQty := parseQty(res.Memory, "32Gi")
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    cpuQty.DeepCopy(),
		corev1.ResourceMemory: memQty.DeepCopy(),
	}
	requests := corev1.ResourceList{
		corev1.ResourceCPU:    cpuQty.DeepCopy(),
		corev1.ResourceMemory: memQty.DeepCopy(),
	}
	if res.GPUs > 0 {
		gpuQty := *resource.NewQuantity(int64(res.GPUs), resource.DecimalSI)
		limits[gpuResourceKey] = gpuQty
		requests[gpuResourceKey] = gpuQty.DeepCopy()
	}
	useRDMA := res.RDMAHCA > 0 || (forceRDMA && res.GPUs >= 8)
	if useRDMA {
		rdmaCount := max(res.RDMAHCA, 1)
		rdmaQty := *resource.NewQuantity(int64(rdmaCount), resource.DecimalSI)
		limits[rdmaResourceKey] = rdmaQty
		requests[rdmaResourceKey] = rdmaQty.DeepCopy()
	}

	shmBytes := int64(float64(memQty.Value()) * parseShmRatio(res.ShmRatio))
	volumes := []corev1.Volume{{
		Name: DefaultShmVolumeName,
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{
				Medium:    corev1.StorageMediumMemory,
				SizeLimit: resource.NewQuantity(shmBytes, resource.BinarySI),
			},
		},
	}}
	mounts := []corev1.VolumeMount{{Name: DefaultShmVolumeName, MountPath: "/dev/shm"}}

	mountPath := mount.MountPath
	if mountPath == "" {
		mountPath = DefaultModelMountPath
	}
	if mount.PVCName != "" {
		volumes = append(volumes, corev1.Volume{
			Name: DefaultModelVolumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: mount.PVCName,
					ReadOnly:  true,
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      DefaultModelVolumeName,
			MountPath: mountPath,
			SubPath:   mount.SubPath,
			ReadOnly:  true,
		})
	}
	for _, ev := range svc.Spec.Volumes {
		volumes = append(volumes, corev1.Volume{
			Name: ev.Name,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: ev.ClaimName,
					ReadOnly:  ev.ReadOnly,
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      ev.Name,
			MountPath: ev.MountPath,
			SubPath:   ev.SubPath,
			ReadOnly:  ev.ReadOnly,
		})
	}

	ports := make([]corev1.ContainerPort, 0, 1+len(svc.Spec.ExtraPorts))
	ports = append(ports, corev1.ContainerPort{
		Name:          "http",
		ContainerPort: DefaultServingPort,
		Protocol:      corev1.ProtocolTCP,
	})
	for _, ep := range svc.Spec.ExtraPorts {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		ports = append(ports, corev1.ContainerPort{Name: ep.Name, ContainerPort: ep.Port, Protocol: proto})
	}

	env := slices.Clone(svc.Spec.Engine.Env)
	if svc.Spec.RoutingAndCache.EnforceTenantCacheSalt {
		salt := TenantCacheSalt(svc)
		env = append(env, corev1.EnvVar{Name: "VLLM_CACHE_SALT", Value: salt})
	}
	if svc.Spec.Topology.KVTransferBackend != "" {
		env = append(env, corev1.EnvVar{
			Name:  "INFERPILOT_KV_TRANSFER_BACKEND",
			Value: svc.Spec.Topology.KVTransferBackend,
		})
	}

	readiness, startup := engineHTTPProbes(svc)
	podSpec := corev1.PodSpec{
		ImagePullSecrets: svc.Spec.Engine.ImagePullSecrets,
		Containers: []corev1.Container{{
			Name:           "engine",
			Image:          svc.Spec.Engine.Image,
			Args:           EngineArgs(svc, mountPath, tp, pp),
			Ports:          ports,
			Env:            env,
			Resources:      corev1.ResourceRequirements{Requests: requests, Limits: limits},
			VolumeMounts:   mounts,
			ReadinessProbe: readiness,
			StartupProbe:   startup,
		}},
		Volumes: volumes,
	}
	if useRDMA {
		podSpec.HostNetwork = true
		podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
	}
	podSpec.NodeSelector = SchedulingSelector(svc, res)
	podSpec.Tolerations = svc.Spec.Scheduling.Tolerations

	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      labels,
			Annotations: propagatedAnnotations(svc),
		},
		Spec: podSpec,
	}
}

// servesUserTraffic reports whether Pods of role are selected by the user-facing Service and
// InferencePool. Canary is excluded so it stays out of the primary Service, and EPP never serves.
func servesUserTraffic(role string) bool {
	switch role {
	case roleServing, rolePrefill, roleDecode:
		return true
	default:
		return false
	}
}

// WorkloadLabels merges propagated workspace/Kueue labels with InferSvc ownership
// labels. app.kubernetes.io/{name,component} let metering attribute Pods to the
// InferenceService; selectors never use them, so they can change freely.
func WorkloadLabels(svc *v1.InferenceService, role string) map[string]string {
	out := map[string]string{}
	for k, v := range svc.Labels {
		if strings.HasPrefix(k, "workspace.scclabs.dev/") || strings.HasPrefix(k, "kueue.x-k8s.io/") {
			out[k] = v
		}
	}
	if svc.Spec.InstanceType != "" {
		out[v1.LabelInstanceType] = svc.Spec.InstanceType
	} else if svc.Spec.InstanceTypeRef != "" {
		out[v1.LabelInstanceType] = svc.Spec.InstanceTypeRef
	}
	if svc.Spec.QueueName != "" {
		out[v1.LabelQueueName] = svc.Spec.QueueName
	}
	maps.Copy(out, map[string]string{
		v1.LabelManagedBy:    v1.ManagedBy,
		v1.LabelAppName:      svc.Name,
		v1.LabelAppComponent: role,
		v1.LabelService:      svc.Name,
		v1.LabelRole:         role,
		v1.LabelRevision:     RevisionHash(svc),
	})
	return out
}

// TenantCacheSalt derives a per-tenant Prefix Cache hash salt to isolate KV reuse.
func TenantCacheSalt(svc *v1.InferenceService) string {
	tenant := svc.Labels[v1.LabelWorkspaceName]
	if tenant == "" {
		tenant = svc.Labels[v1.LabelWorkspaceProject]
	}
	if tenant == "" {
		tenant = svc.Namespace
	}
	return tenant
}

func propagatedAnnotations(svc *v1.InferenceService) map[string]string {
	var out map[string]string
	for k, v := range svc.Annotations {
		if strings.HasPrefix(k, "kueue.x-k8s.io/") {
			if out == nil {
				out = map[string]string{}
			}
			out[k] = v
		}
	}
	return out
}

func parseQty(raw, fallback string) resource.Quantity {
	if strings.TrimSpace(raw) == "" {
		raw = fallback
	}
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return resource.MustParse(fallback)
	}
	return q
}

func parseShmRatio(raw string) float64 {
	if strings.TrimSpace(raw) == "" {
		return 0.5
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || f <= 0 || f > 1 {
		return 0.5
	}
	return f
}
