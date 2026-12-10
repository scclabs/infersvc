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
	"net"
	"net/url"
	"path"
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
	// DefaultCredentialsVolumeName is the read-only Secret volume mounted into model-fetcher.
	DefaultCredentialsVolumeName = "model-credentials"
	// DefaultCredentialsMountPath is the read-only mount path for model-fetcher credentials.
	DefaultCredentialsMountPath = "/var/run/model-credentials"
	// DefaultModelFetcherImage is the default init container image for spec.modelRef.storageUri.
	DefaultModelFetcherImage = "ghcr.io/scclabs/model-fetcher:v0.1.0"
	// DefaultTerminationGracePeriodSeconds gives streaming inference requests time to drain.
	DefaultTerminationGracePeriodSeconds = int64(120)
	// DefaultPreStopSleepSeconds gives EndpointSlices and EPP time to remove the endpoint.
	DefaultPreStopSleepSeconds = int32(15)

	roleServing = "serving"
	roleCanary  = "canary"
	rolePrefill = "prefill"
	roleDecode  = "decode"
	roleEPP     = "epp"

	gpuResourceKey  = corev1.ResourceName("nvidia.com/gpu")
	rdmaResourceKey = corev1.ResourceName("rdma/hca")
	capDropAll      = corev1.Capability("ALL")
)

var (
	defaultCPUQty = resource.MustParse("8")
	defaultMemQty = resource.MustParse("32Gi")
)

// multiNodeRole identifies which template of a MultiNode LeaderWorkerSet a Pod comes
// from. The empty value means "not part of a MultiNode group".
type multiNodeRole string

const (
	multiNodeLeader multiNodeRole = v1.LabelLWSNodeLeader
	multiNodeWorker multiNodeRole = v1.LabelLWSNodeWorker

	// rayPort is the GCS port the MultiNode leader opens for the rest of its group.
	rayPort = "6379"

	// rayExecutorBackendArg selects Ray for multi-node inference: vLLM's mp executor
	// only supports multi-node data parallelism, not the TP×PP layout MultiNode renders,
	// so the group must run on Ray (#74).
	rayExecutorBackendArg = "--distributed-executor-backend=ray"
	// rayWorkerScript joins the leader's Ray cluster and blocks, running no vLLM. The
	// address uses the kubelet $(VAR) form on purpose: LWS injects LWS_LEADER_ADDRESS
	// into every container's env and the kubelet expands the placeholder at Pod start,
	// so the template keeps the literal placeholder instead of one Pod's identity.
	rayWorkerScript = "ray start --address=$(LWS_LEADER_ADDRESS):" + rayPort + " --block"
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
	h := sha256.New()
	_, _ = h.Write([]byte(svc.Spec.Engine.Image))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(svc.Spec.Engine.Type))
	_, _ = h.Write([]byte{'|', '['})
	for i, arg := range svc.Spec.Engine.ExtraArgs {
		if i > 0 {
			_, _ = h.Write([]byte{' '})
		}
		_, _ = h.Write([]byte(arg))
	}
	_, _ = h.Write([]byte{']', '|'})
	var numBuf [24]byte
	_, _ = h.Write(strconv.AppendInt(numBuf[:0], int64(svc.Spec.Topology.TensorParallelSize), 10))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(svc.Spec.ModelRef.Name))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte(svc.Spec.ModelRef.PVCName))

	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:4])
}

// ValidateInferenceService rejects unsafe paths, control characters, kubelet
// substitution tokens in MultiNode shell arguments, and malformed utilization values.
func ValidateInferenceService(svc *v1.InferenceService) error {
	if svc.Spec.Engine.GPUMemoryUtilization != "" {
		f, err := strconv.ParseFloat(strings.TrimSpace(svc.Spec.Engine.GPUMemoryUtilization), 64)
		if err != nil || !(f > 0 && f <= 1) {
			return fmt.Errorf("spec.engine.gpuMemoryUtilization %q must be a number in (0, 1]",
				svc.Spec.Engine.GPUMemoryUtilization)
		}
	}
	if svc.Spec.ModelRef.MountPath != "" {
		if err := validateContainerMountPath(svc.Spec.ModelRef.MountPath); err != nil {
			return fmt.Errorf("spec.modelRef.mountPath: %w", err)
		}
	}
	if svc.Spec.ModelRef.SubPath != "" {
		if err := validateVolumeSubPath(svc.Spec.ModelRef.SubPath); err != nil {
			return fmt.Errorf("spec.modelRef.subPath: %w", err)
		}
	}
	for i, vol := range svc.Spec.Volumes {
		if err := validateContainerMountPath(vol.MountPath); err != nil {
			return fmt.Errorf("spec.volumes[%d].mountPath: %w", i, err)
		}
		if vol.SubPath != "" {
			if err := validateVolumeSubPath(vol.SubPath); err != nil {
				return fmt.Errorf("spec.volumes[%d].subPath: %w", i, err)
			}
		}
	}
	if svc.Spec.ModelRef.StorageURI != "" {
		if err := validateStorageURI(svc.Spec.ModelRef.StorageURI); err != nil {
			return fmt.Errorf("spec.modelRef.storageUri: %w", err)
		}
	}
	if err := ValidateProbesSpec(svc.Spec.Engine.Probes); err != nil {
		return err
	}
	if svc.Spec.Availability != nil {
		if err := ValidatePDBSpec(svc.Spec.Availability.PDB); err != nil {
			return err
		}
	}
	if err := validateAutoscalingSecurity(svc.Spec.Autoscaling, "spec.autoscaling"); err != nil {
		return err
	}
	if svc.Spec.Topology.PrefillPool != nil {
		err := validateAutoscalingSecurity(
			svc.Spec.Topology.PrefillPool.Autoscaling, "spec.topology.prefillPool.autoscaling",
		)
		if err != nil {
			return err
		}
	}
	if svc.Spec.Topology.DecodePool != nil {
		err := validateAutoscalingSecurity(
			svc.Spec.Topology.DecodePool.Autoscaling, "spec.topology.decodePool.autoscaling",
		)
		if err != nil {
			return err
		}
	}
	for i, arg := range svc.Spec.Engine.ExtraArgs {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return fmt.Errorf("spec.engine.extraArgs[%d] contains forbidden control characters or $(...) substitution", i)
		}
	}
	return nil
}

func validateStorageURI(uri string) error {
	trimmed := strings.TrimSpace(uri)
	if trimmed == "" {
		return nil
	}
	if strings.ContainsAny(trimmed, "\x00\r\n \t'\"`$;|&<>") {
		return fmt.Errorf("contains forbidden characters")
	}
	for _, prefix := range []string{"s3://", "gs://", "hf://", "oci://", "http://", "https://"} {
		if strings.HasPrefix(trimmed, prefix) && len(trimmed) > len(prefix) {
			return nil
		}
	}
	return fmt.Errorf("must use a supported scheme (s3://, gs://, hf://, oci://, http://, https://), got %q", uri)
}

func validateAutoscalingSecurity(as *v1.AutoscalingSpec, fieldPath string) error {
	if as == nil || strings.TrimSpace(as.PrometheusAddress) == "" {
		return nil
	}
	if err := ValidatePrometheusAddress(as.PrometheusAddress); err != nil {
		return fmt.Errorf("%s.prometheusAddress: %w", fieldPath, err)
	}
	return nil
}

// ValidatePrometheusAddress rejects SSRF-prone URLs (non-HTTP(S), loopback,
// unspecified, and link-local/cloud metadata addresses).
func ValidatePrometheusAddress(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("scheme must be http or https, got %q", u.Scheme)
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return fmt.Errorf("host must not be empty")
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return fmt.Errorf("loopback host %q is forbidden", host)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() || ip.IsUnspecified() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
			return fmt.Errorf("non-routable or metadata IP %q is forbidden", host)
		}
	}
	return nil
}

func validateVolumeSubPath(subPath string) error {
	if strings.ContainsAny(subPath, "\x00\r\n") {
		return fmt.Errorf("must not contain control characters")
	}
	if strings.HasPrefix(subPath, "/") {
		return fmt.Errorf("must be a relative path, got %q", subPath)
	}
	for seg := range strings.SplitSeq(subPath, "/") {
		if seg == ".." {
			return fmt.Errorf("must not contain '..' traversal segments, got %q", subPath)
		}
	}
	return nil
}

func validateContainerMountPath(mountPath string) error {
	if strings.ContainsAny(mountPath, "\x00\r\n") {
		return fmt.Errorf("must not contain control characters")
	}
	if !strings.HasPrefix(mountPath, "/") {
		return fmt.Errorf("must be an absolute path, got %q", mountPath)
	}
	cleaned := path.Clean(mountPath)
	switch cleaned {
	case "/", "/etc", "/proc", "/sys", "/dev", "/var/run", "/var/run/secrets":
		return fmt.Errorf("cannot mount over system path %q", mountPath)
	}
	if strings.HasPrefix(cleaned, "/var/run/secrets/") ||
		strings.HasPrefix(cleaned, "/proc/") ||
		strings.HasPrefix(cleaned, "/sys/") {
		return fmt.Errorf("cannot mount under restricted system path %q", mountPath)
	}
	return nil
}

// EngineArgs renders the container CLI arguments for the selected inference engine as an
// independent replica. MultiNode Pods use engineArgs with a group role instead.
func EngineArgs(svc *v1.InferenceService, modelPath string, tp, pp int32) []string {
	return engineArgs(svc, modelPath, tp, pp, "")
}

// engineArgs renders the engine CLI arguments. For a MultiNode vLLM group only the
// leader runs the server: it uses the Ray executor backend and the worker template
// starts no engine at all. Only vLLM implements this protocol, so SGLang and Triton
// keep their single-node arguments until their own multi-node modes are wired up.
// TP stays within a node; PP is the node count.
func engineArgs(svc *v1.InferenceService, modelPath string, tp, pp int32, mn multiNodeRole) []string {
	if modelPath == "" {
		modelPath = DefaultModelMountPath
	}
	tp = max(tp, 1)
	pp = max(pp, 1)
	engineType := effectiveEngineType(svc)
	if engineType == v1.EngineVLLM && mn == multiNodeWorker {
		// The worker Pod only joins the Ray cluster; rayWorkerScript is its whole command.
		return nil
	}

	var args []string
	switch engineType {
	case v1.EngineSGLang:
		args = append(args, "--model-path="+modelPath, "--port="+strconv.Itoa(int(DefaultServingPort)),
			"--tp="+strconv.Itoa(int(tp)), "--pp="+strconv.Itoa(int(pp)))
		if mn != "" {
			args = append(args,
				"--dist-init-addr=$(LWS_LEADER_ADDRESS):"+strconv.Itoa(int(sglangDistPort)),
				"--nnodes=$(LWS_GROUP_SIZE)",
				"--node-rank=$(LWS_WORKER_INDEX)",
			)
		}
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
		if mn == multiNodeLeader {
			// The Ray head node is started by rayLeaderScript before this command runs.
			args = append(args, rayExecutorBackendArg)
		}
	}
	return append(args, svc.Spec.Engine.ExtraArgs...)
}

// effectiveEngineType resolves the engine, defaulting to vLLM.
func effectiveEngineType(svc *v1.InferenceService) v1.EngineType {
	if svc.Spec.Engine.Type == "" {
		return v1.EngineVLLM
	}
	return svc.Spec.Engine.Type
}

// rayLeaderScript wraps the vLLM server in the Ray bootstrap: start the head node,
// wait until every Pod of the group joined the cluster, then exec the server so the
// kubelet's SIGTERM reaches vLLM instead of the shell.
//
// Only $(VAR) is expanded by the kubelet in container command/args, from the container
// env LWS injects. The script therefore references LWS_GROUP_SIZE as ${LWS_GROUP_SIZE}
// and uses backticks for command substitution, so the only kubelet placeholder is the
// one in rayWorkerScript. All vllmArgs are shell-quoted to prevent command injection.
func rayLeaderScript(vllmArgs []string) (string, error) {
	quoted := make([]string, len(vllmArgs))
	for i, arg := range vllmArgs {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return "", fmt.Errorf("unsafe characters in vLLM argument %d", i)
		}
		quoted[i] = shellQuote(arg)
	}
	return strings.Join([]string{
		"ray start --head --port=" + rayPort,
		"nodes=0",
		`while [ "${nodes:-0}" -lt "${LWS_GROUP_SIZE}" ]; do`,
		"  sleep 5",
		// Count the nodes ray reports under Active:. The head node counts as one, so the
		// loop exits once all LWS_GROUP_SIZE Pods are visible.
		"  nodes=`ray status 2>/dev/null | awk " +
			"'/^Active:/{a=1;next} /^Pending:|^Recent failures:|^Resources/{a=0} " +
			"a && /^ *[0-9]+ node_/{n++} END{print n+0}'`",
		"done",
		"exec vllm serve " + strings.Join(quoted, " "),
	}, "\n"), nil
}

func isShellSafeChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
		c == '_' || c == '.' || c == '/' || c == ':' || c == '=' || c == '+' || c == '-'
}

// shellQuote returns arg verbatim when it contains only shell-safe literal characters,
// and otherwise wraps it in POSIX single quotes with internal single quotes escaped.
func shellQuote(arg string) string {
	if arg == "" {
		return "''"
	}
	for i := 0; i < len(arg); i++ {
		if !isShellSafeChar(arg[i]) {
			return "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
		}
	}
	return arg
}

// applyMultiNodeCommand wraps the vLLM entrypoint of a MultiNode group in its Ray
// bootstrap script. Non-vLLM engines have no MultiNode protocol yet and keep their
// single-node command line.
func applyMultiNodeCommand(svc *v1.InferenceService, mn multiNodeRole, container *corev1.Container) error {
	if mn == "" || effectiveEngineType(svc) != v1.EngineVLLM {
		return nil
	}
	container.Command = []string{"/bin/sh", "-c"}
	if mn == multiNodeWorker {
		container.Args = []string{rayWorkerScript}
		return nil
	}
	script, err := rayLeaderScript(container.Args)
	if err != nil {
		return err
	}
	container.Args = []string{script}
	return nil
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
		if IsCanaryActive(svc) {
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
	rev := RevisionHash(svc)
	labels := workloadLabelsWithRevision(svc, role, rev)
	podTemplate, _ := buildWorkerPodTemplate(svc, role, tp, pp, res, mount, forceRDMA, "", rev)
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

// LeaderWorkerSetName returns the MultiNode workload name for svc. It must differ
// from the serving Service name: LeaderWorkerSet creates a headless Service named
// after itself to publish <lws>-<idx>.<lws>.<ns> Pod DNS, and LWS_LEADER_ADDRESS
// resolves through it, so the ClusterIP Service that owns the InferenceService
// name would make the headless one collide (#73).
func LeaderWorkerSetName(svcName string) string {
	return svcName + "-lws"
}

// RenderLeaderWorkerSet builds a leaderworkerset.x-k8s.io/v1 object for MultiNode serving.
func RenderLeaderWorkerSet(svc *v1.InferenceService, mount ModelMountSpec) (*unstructured.Unstructured, error) {
	replicas := int64(ComputeDesiredReplicas(svc))
	groupSize := int64(LeaderWorkerGroupSize(svc))
	pp := max(svc.Spec.Topology.PipelineParallelSize, 1)
	tp := max(svc.Spec.Topology.TensorParallelSize, 1)

	// The leader runs the Ray head node and then the OpenAI API server. Workers only
	// run `ray start --address=$(LWS_LEADER_ADDRESS)` and no vLLM process (#74).
	// They deliberately carry no LabelServing and no HTTP probes: a Ray worker serves
	// nothing, so the container is Ready as soon as it runs, and readiness of the
	// whole group is summarised by LeaderWorkerSet.status.readyReplicas (in groups).
	res := svc.Spec.Topology.ResourcesPerWorker
	rev := RevisionHash(svc)
	leaderTmpl, err := buildWorkerPodTemplate(svc, roleServing, tp, pp, res, mount, true, multiNodeLeader, rev)
	if err != nil {
		return nil, err
	}
	leaderSpec, err := podTemplateToMap(leaderTmpl)
	if err != nil {
		return nil, fmt.Errorf("convert LeaderWorkerSet leader template: %w", err)
	}
	workerTmpl, err := buildWorkerPodTemplate(svc, roleServing, tp, pp, res, mount, true, multiNodeWorker, rev)
	if err != nil {
		return nil, err
	}
	for i := range workerTmpl.Spec.Containers {
		workerTmpl.Spec.Containers[i].ReadinessProbe = nil
		workerTmpl.Spec.Containers[i].StartupProbe = nil
		workerTmpl.Spec.Containers[i].LivenessProbe = nil
	}
	workerSpec, err := podTemplateToMap(workerTmpl)
	if err != nil {
		return nil, fmt.Errorf("convert LeaderWorkerSet worker template: %w", err)
	}

	return newNamespacedUnstructured(
		"leaderworkerset.x-k8s.io/v1",
		"LeaderWorkerSet",
		LeaderWorkerSetName(svc.Name),
		svc.Namespace,
		workloadLabelsWithRevision(svc, roleServing, rev),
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
	mn multiNodeRole,
) corev1.PodTemplateSpec {
	tmpl, _ := buildWorkerPodTemplate(svc, role, tp, pp, res, mount, forceRDMA, mn, RevisionHash(svc))
	return tmpl
}

func buildWorkerPodTemplate(
	svc *v1.InferenceService,
	role string,
	tp, pp int32,
	res v1.WorkerResources,
	mount ModelMountSpec,
	forceRDMA bool,
	mn multiNodeRole,
	rev string,
) (corev1.PodTemplateSpec, error) {
	labels := workloadLabelsWithRevision(svc, role, rev)
	if role != roleServing {
		labels[v1.LabelRole] = role
	}
	if servesUserTraffic(role) && mn != multiNodeWorker {
		labels[v1.LabelServing] = v1.LabelServingValue
	}
	if mn != "" {
		labels[v1.LabelLWSNode] = string(mn)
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
	rdmaMode := res.RDMAMode
	if rdmaMode == "" {
		rdmaMode = v1.RDMAModeHostNetwork
	}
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
	var initContainers []corev1.Container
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
	} else if svc.Spec.ModelRef.StorageURI != "" {
		volumes = append(volumes, corev1.Volume{
			Name: DefaultModelVolumeName,
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      DefaultModelVolumeName,
			MountPath: mountPath,
			ReadOnly:  true,
		})
		if svc.Spec.ModelRef.CredentialsSecretRef != "" {
			mode := int32(0o400)
			volumes = append(volumes, corev1.Volume{
				Name: DefaultCredentialsVolumeName,
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName:  svc.Spec.ModelRef.CredentialsSecretRef,
						DefaultMode: &mode,
					},
				},
			})
		}
		initContainers = append(initContainers, buildModelFetcherInitContainer(svc, mountPath))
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
		Name:          portNameHTTP,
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

	env := make([]corev1.EnvVar, 0, len(svc.Spec.Engine.Env)+2)
	for _, ev := range svc.Spec.Engine.Env {
		if svc.Spec.RoutingAndCache.EnforceTenantCacheSalt && ev.Name == "VLLM_CACHE_SALT" {
			continue
		}
		if svc.Spec.Topology.KVTransferBackend != "" && ev.Name == "INFERPILOT_KV_TRANSFER_BACKEND" {
			continue
		}
		env = append(env, ev)
	}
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

	readiness, startup, liveness := engineHTTPProbes(svc)
	engineContainer := corev1.Container{
		Name:           "engine",
		Image:          svc.Spec.Engine.Image,
		Args:           engineArgs(svc, mountPath, tp, pp, mn),
		Ports:          ports,
		Env:            env,
		Resources:      corev1.ResourceRequirements{Requests: requests, Limits: limits},
		VolumeMounts:   mounts,
		ReadinessProbe: readiness,
		StartupProbe:   startup,
		LivenessProbe:  liveness,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}
	if lifecycle := buildGracefulShutdownLifecycle(svc); lifecycle != nil {
		engineContainer.Lifecycle = lifecycle
	}
	if err := applyMultiNodeCommand(svc, mn, &engineContainer); err != nil {
		return corev1.PodTemplateSpec{}, err
	}
	podSpec := corev1.PodSpec{
		AutomountServiceAccountToken:  new(false),
		ImagePullSecrets:              svc.Spec.Engine.ImagePullSecrets,
		TerminationGracePeriodSeconds: resolveTerminationGracePeriod(svc),
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		InitContainers: initContainers,
		Containers:     []corev1.Container{engineContainer},
		Volumes:        volumes,
	}
	// RDMA mode decides the Pod networking (#80): only HostNetwork shares the
	// host namespace. Multus attaches a secondary CNI and IB injects the
	// extended resource alone, so both keep the cluster's default DNS.
	if useRDMA && rdmaMode == v1.RDMAModeHostNetwork {
		podSpec.HostNetwork = true
		podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
	}
	applySchedulingSpec(svc, res, role, &podSpec)

	annotations := propagatedAnnotations(svc)
	if useRDMA && rdmaMode == v1.RDMAModeMultus {
		// The flavor's Multus annotations sit under the user's own Pod
		// annotations, which win on conflict.
		annotations = mergeRDMAAnnotations(annotations, res.RDMAAnnotations)
	}

	return corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: podSpec,
	}, nil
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
	return workloadLabelsWithRevision(svc, role, RevisionHash(svc))
}

func workloadLabelsWithRevision(svc *v1.InferenceService, role, rev string) map[string]string {
	out := make(map[string]string, 8+len(svc.Labels))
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
	out[v1.LabelManagedBy] = v1.ManagedBy
	out[v1.LabelAppName] = svc.Name
	out[v1.LabelAppComponent] = role
	out[v1.LabelService] = svc.Name
	out[v1.LabelRole] = role
	out[v1.LabelRevision] = rev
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
	s := strings.TrimSpace(raw)
	if s == "" {
		s = fallback
	}
	switch s {
	case "8":
		return defaultCPUQty.DeepCopy()
	case "32Gi":
		return defaultMemQty.DeepCopy()
	}
	q, err := resource.ParseQuantity(s)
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

func resolveTerminationGracePeriod(svc *v1.InferenceService) *int64 {
	if svc.Spec.Availability != nil && svc.Spec.Availability.TerminationGracePeriodSeconds != nil {
		v := *svc.Spec.Availability.TerminationGracePeriodSeconds
		return &v
	}
	v := DefaultTerminationGracePeriodSeconds
	return &v
}

func buildGracefulShutdownLifecycle(svc *v1.InferenceService) *corev1.Lifecycle {
	sleepSec := DefaultPreStopSleepSeconds
	if svc.Spec.Availability != nil && svc.Spec.Availability.PreStopSleepSeconds != nil {
		sleepSec = *svc.Spec.Availability.PreStopSleepSeconds
	}
	if sleepSec <= 0 {
		return nil
	}
	return &corev1.Lifecycle{
		PreStop: &corev1.LifecycleHandler{
			Exec: &corev1.ExecAction{
				Command: []string{"/bin/sh", "-c", fmt.Sprintf("sleep %d", sleepSec)},
			},
		},
	}
}

func buildModelFetcherInitContainer(svc *v1.InferenceService, mountPath string) corev1.Container {
	img := strings.TrimSpace(svc.Spec.ModelRef.FetcherImage)
	if img == "" {
		img = DefaultModelFetcherImage
	}
	args := []string{"--source=" + svc.Spec.ModelRef.StorageURI, "--target=" + mountPath}
	volMounts := []corev1.VolumeMount{{
		Name:      DefaultModelVolumeName,
		MountPath: mountPath,
	}}
	if svc.Spec.ModelRef.CredentialsSecretRef != "" {
		args = append(args, "--credentials-dir="+DefaultCredentialsMountPath)
		volMounts = append(volMounts, corev1.VolumeMount{
			Name:      DefaultCredentialsVolumeName,
			MountPath: DefaultCredentialsMountPath,
			ReadOnly:  true,
		})
	}
	return corev1.Container{
		Name:         "model-fetcher",
		Image:        img,
		Args:         args,
		VolumeMounts: volMounts,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			ReadOnlyRootFilesystem:   new(true),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}
}

func applySchedulingSpec(svc *v1.InferenceService, res v1.WorkerResources, role string, podSpec *corev1.PodSpec) {
	podSpec.NodeSelector = SchedulingSelector(svc, res)
	podSpec.Tolerations = buildEffectiveTolerations(svc)
	if svc.Spec.Scheduling.Affinity != nil {
		podSpec.Affinity = svc.Spec.Scheduling.Affinity.DeepCopy()
	}
	podSpec.TopologySpreadConstraints = buildTopologySpreadConstraints(svc, role)
	if svc.Spec.Scheduling.PriorityClassName != "" {
		podSpec.PriorityClassName = svc.Spec.Scheduling.PriorityClassName
	}
	if svc.Spec.Scheduling.RuntimeClassName != nil {
		rc := *svc.Spec.Scheduling.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	}
}

func buildEffectiveTolerations(svc *v1.InferenceService) []corev1.Toleration {
	out := make([]corev1.Toleration, 0, len(svc.Spec.Scheduling.Tolerations)+1)
	out = append(out, svc.Spec.Scheduling.Tolerations...)
	if svc.Spec.BillingMode == v1.BillingModeSpot {
		spotTol := corev1.Toleration{
			Key:      "scclabs.dev/spot",
			Operator: corev1.TolerationOpEqual,
			Value:    "true",
			Effect:   corev1.TaintEffectNoSchedule,
		}
		found := false
		for _, t := range out {
			if t.Key == spotTol.Key && t.Effect == spotTol.Effect {
				found = true
				break
			}
		}
		if !found {
			out = append(out, spotTol)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func buildTopologySpreadConstraints(svc *v1.InferenceService, role string) []corev1.TopologySpreadConstraint {
	out := make([]corev1.TopologySpreadConstraint, 0, len(svc.Spec.Scheduling.TopologySpreadConstraints)+1)
	out = append(out, svc.Spec.Scheduling.TopologySpreadConstraints...)
	if svc.Spec.Scheduling.SpreadAcrossZones {
		hasZone := false
		for _, c := range out {
			if c.TopologyKey == corev1.LabelTopologyZone {
				hasZone = true
				break
			}
		}
		if !hasZone {
			out = append(out, corev1.TopologySpreadConstraint{
				MaxSkew:           1,
				TopologyKey:       corev1.LabelTopologyZone,
				WhenUnsatisfiable: corev1.ScheduleAnyway,
				LabelSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						v1.LabelService: svc.Name,
						v1.LabelRole:    role,
					},
				},
			})
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
