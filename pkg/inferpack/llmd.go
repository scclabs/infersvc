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

package inferpack

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// InferencePoolName returns the deterministic llm-d InferencePool name for svc.
func InferencePoolName(svcName string) string {
	return "ipool-" + svcName
}

// EPPName returns the deterministic Endpoint Picker Deployment/Service name.
func EPPName(svcName string) string {
	return svcName + "-epp"
}

// EffectiveEPPMode resolves the active EPP mode for svc, falling back to defaultMode
// and finally Dedicated for backwards compatibility.
func EffectiveEPPMode(svc *v1.InferenceService, defaultMode v1.EPPMode) v1.EPPMode {
	if svc.Spec.RoutingAndCache.EPPMode != "" {
		return svc.Spec.RoutingAndCache.EPPMode
	}
	if defaultMode != "" {
		return defaultMode
	}
	return v1.EPPModeDedicated
}

// EPPServiceEndpoint returns the cluster DNS endpoint exposed by a dedicated EPP.
func EPPServiceEndpoint(svc *v1.InferenceService) string {
	return EPPServiceEndpointWithMode(svc, v1.EPPModeDedicated, nil)
}

// EPPServiceEndpointWithMode returns the cluster DNS endpoint for svc's active EPP mode.
func EPPServiceEndpointWithMode(svc *v1.InferenceService, defaultMode v1.EPPMode, sharedEPP *v1.ObjectRef) string {
	switch EffectiveEPPMode(svc, defaultMode) {
	case v1.EPPModeDisabled:
		return ""
	case v1.EPPModeShared:
		ref := resolveSharedEPPRef(svc, sharedEPP)
		return fmt.Sprintf("%s.%s.svc:%d", ref.Name, ref.Namespace, DefaultEPPPort)
	default:
		return fmt.Sprintf("%s.%s.svc:%d", EPPName(svc.Name), svc.Namespace, DefaultEPPPort)
	}
}

func resolveSharedEPPRef(svc *v1.InferenceService, defaultRef *v1.ObjectRef) v1.ObjectRef {
	if ref := svc.Spec.RoutingAndCache.SharedEPPServiceRef; ref != nil && ref.Name != "" {
		ns := ref.Namespace
		if ns == "" {
			ns = svc.Namespace
		}
		return v1.ObjectRef{Name: ref.Name, Namespace: ns}
	}
	if defaultRef != nil && defaultRef.Name != "" {
		ns := defaultRef.Namespace
		if ns == "" {
			ns = "infersvc-system"
		}
		return v1.ObjectRef{Name: defaultRef.Name, Namespace: ns}
	}
	return v1.ObjectRef{Name: "infersvc-shared-epp", Namespace: "infersvc-system"}
}

// CanaryServiceName returns the deterministic ClusterIP Service name for canary pods.
func CanaryServiceName(svcName string) string {
	return svcName + "-canary"
}

// InferenceObjectiveName returns the deterministic GAIE InferenceObjective name for svc.
func InferenceObjectiveName(svcName string) string {
	return "iobj-" + svcName
}

// RenderCanaryService builds a ClusterIP Service targeting canary pods when Canary rollout is active.
func RenderCanaryService(svc *v1.InferenceService) *corev1.Service {
	if !IsCanaryActive(svc) {
		return nil
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      CanaryServiceName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleCanary),
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				v1.LabelService: svc.Name,
				v1.LabelRole:    roleCanary,
			},
			Ports: []corev1.ServicePort{{
				Name:       portNameHTTP,
				Port:       DefaultServingPort,
				TargetPort: intstr.FromInt32(DefaultServingPort),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
}

// IsCanaryActive reports whether svc currently expects a canary workload and service.
func IsCanaryActive(svc *v1.InferenceService) bool {
	return svc.Spec.DesiredState != v1.DesiredStateStopped &&
		EffectiveTopology(svc.Spec.Topology) == v1.TopologySingleNode &&
		svc.Spec.Rollout != nil &&
		svc.Spec.Rollout.Strategy == v1.RolloutCanary &&
		svc.Spec.Rollout.CanaryWeight > 0 &&
		svc.Spec.Rollout.Action != "rollback" &&
		svc.Spec.Rollout.Action != "promote"
}

// RenderInferenceObjective emits a GAIE InferenceObjective when TTFT or TPOT SLO targets are set.
func RenderInferenceObjective(svc *v1.InferenceService) *unstructured.Unstructured {
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	rc := svc.Spec.RoutingAndCache
	if rc.TargetTTFTMilliseconds <= 0 && rc.TargetTPOTMilliseconds <= 0 {
		return nil
	}
	priority := int64(0)
	switch svc.Spec.PoolMode {
	case v1.PoolModeDedicatedTenant:
		priority = 100
	case v1.PoolModePublicMaaS:
		priority = 50
	}
	specMap := map[string]any{
		"poolRef": map[string]any{
			fieldName: InferencePoolName(svc.Name),
		},
		"priority": priority,
	}
	ann := map[string]string{}
	if rc.TargetTTFTMilliseconds > 0 {
		ann["infer.scclabs.dev/target-ttft-ms"] = fmt.Sprintf("%d", rc.TargetTTFTMilliseconds)
	}
	if rc.TargetTPOTMilliseconds > 0 {
		ann["infer.scclabs.dev/target-tpot-ms"] = fmt.Sprintf("%d", rc.TargetTPOTMilliseconds)
	}
	u := newNamespacedUnstructured(
		"inference.networking.x-k8s.io/v1alpha2",
		"InferenceObjective",
		InferenceObjectiveName(svc.Name),
		svc.Namespace,
		WorkloadLabels(svc, roleServing),
		specMap,
	)
	u.SetAnnotations(ann)
	return u
}

// RenderServingService builds the ClusterIP Service targeting primary serving pods.
func RenderServingService(svc *v1.InferenceService) *corev1.Service {
	ports := make([]corev1.ServicePort, 0, 1+len(svc.Spec.ExtraPorts))
	ports = append(ports, corev1.ServicePort{
		Name:       portNameHTTP,
		Port:       DefaultServingPort,
		TargetPort: intstr.FromInt32(DefaultServingPort),
		Protocol:   corev1.ProtocolTCP,
	})
	for _, ep := range svc.Spec.ExtraPorts {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		ports = append(ports, corev1.ServicePort{
			Name:       ep.Name,
			Port:       ep.Port,
			TargetPort: intstr.FromInt32(ep.Port),
			Protocol:   proto,
		})
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      svc.Name,
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleServing),
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				v1.LabelService: svc.Name,
				v1.LabelServing: v1.LabelServingValue,
			},
			Ports: ports,
		},
	}
}

// RenderEPPServiceAccount returns the dedicated ServiceAccount the Endpoint Picker runs as.
// It is not the namespace default, so the read-only Role below does not leak to other pods.
func RenderEPPServiceAccount(svc *v1.InferenceService) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleEPP),
		},
	}
}

// RenderEPPRole grants the Endpoint Picker read-only access in its own namespace:
//   - inferencepools: the pool it serves (the cache is field-selected to that name);
//   - pods: model server endpoints to route to;
//   - inferenceobjectives / inferencemodelrewrites (inference.networking.x-k8s.io): the EPP
//     watches these whenever the CRDs are discovered, and a missing grant would stall its
//     cache sync, so they are granted read-only up front.
func RenderEPPRole(svc *v1.InferenceService) *rbacv1.Role {
	readOnly := []string{"get", "list", "watch"}
	return &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleEPP),
		},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{InferencePoolGroup}, Resources: []string{"inferencepools"}, Verbs: readOnly},
			{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: readOnly},
			{
				APIGroups: []string{"inference.networking.x-k8s.io"},
				Resources: []string{"inferenceobjectives", "inferencemodelrewrites"},
				Verbs:     readOnly,
			},
		},
	}
}

// RenderEPPRoleBinding binds the Endpoint Picker ServiceAccount to RenderEPPRole.
func RenderEPPRoleBinding(svc *v1.InferenceService) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleEPP),
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
		}},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     EPPName(svc.Name),
		},
	}
}

// RenderEPPDeployment renders the llm-d Endpoint Picker Deployment for an InferenceService.
// Flags follow cmd/epp/runner (v1.5.0), which parses with pflag: long options must use "--"
// because pflag rejects single-dash long names such as "-pool-name" (unknown shorthand flag).
func RenderEPPDeployment(svc *v1.InferenceService) *appsv1.Deployment {
	eppName := EPPName(svc.Name)
	eppImg := svc.Spec.RoutingAndCache.EPPImage
	if eppImg == "" {
		eppImg = DefaultEPPImage
	}
	replicas := int32(1)
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		replicas = 0
	}
	labels := WorkloadLabels(svc, roleEPP)

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      eppName,
			Namespace: svc.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelService: svc.Name,
					v1.LabelRole:    roleEPP,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					ServiceAccountName: EPPName(svc.Name),
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   new(true),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:  "epp",
						Image: eppImg,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							ReadOnlyRootFilesystem:   new(true),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
						},
						Args: []string{
							"--pool-name=" + InferencePoolName(svc.Name),
							"--pool-namespace=" + svc.Namespace,
							"--pool-group=" + InferencePoolGroup,
							fmt.Sprintf("--grpc-port=%d", DefaultEPPPort),
							fmt.Sprintf("--grpc-health-port=%d", DefaultEPPHealthPort),
							// Mirror the upstream chart defaults when Prometheus auth and tracing
							// are not configured: the metrics endpoint is not authenticated via
							// TokenReview (no cluster-scoped RBAC is granted), and no OTLP exporter.
							"--metrics-endpoint-auth=false",
							"--tracing=false",
						},
						Ports: []corev1.ContainerPort{
							{Name: portNameGRPC, ContainerPort: DefaultEPPPort, Protocol: corev1.ProtocolTCP},
							{Name: "grpc-health", ContainerPort: DefaultEPPHealthPort, Protocol: corev1.ProtocolTCP},
						},
					}},
				},
			},
		},
	}
}

// RenderEPPService exposes the Endpoint Picker gRPC endpoint on port 9002.
func RenderEPPService(svc *v1.InferenceService) *corev1.Service {
	eppName := EPPName(svc.Name)
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      eppName,
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleEPP),
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				v1.LabelService: svc.Name,
				v1.LabelRole:    roleEPP,
			},
			Ports: []corev1.ServicePort{{
				Name:       portNameGRPC,
				Port:       DefaultEPPPort,
				TargetPort: intstr.FromInt32(DefaultEPPPort),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
}

// RenderSharedEPPExternalNameService creates a lightweight namespace-local ExternalName
// Service aliasing a cross-namespace shared EPP Service, because GAIE v1
// InferencePool.spec.endpointPickerRef only accepts same-namespace Services.
// Returns nil when EPPMode is not Shared or the shared EPP is already in svc.Namespace.
func RenderSharedEPPExternalNameService(
	svc *v1.InferenceService,
	defaultMode v1.EPPMode,
	sharedEPP *v1.ObjectRef,
) *corev1.Service {
	if EffectiveEPPMode(svc, defaultMode) != v1.EPPModeShared {
		return nil
	}
	ref := resolveSharedEPPRef(svc, sharedEPP)
	if ref.Namespace == "" || ref.Namespace == svc.Namespace {
		return nil
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleEPP),
		},
		Spec: corev1.ServiceSpec{
			Type:         corev1.ServiceTypeExternalName,
			ExternalName: fmt.Sprintf("%s.%s.svc.cluster.local", ref.Name, ref.Namespace),
			Ports: []corev1.ServicePort{{
				Name:       portNameGRPC,
				Port:       DefaultEPPPort,
				TargetPort: intstr.FromInt32(DefaultEPPPort),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
}

// RenderInferencePool emits an unstructured Gateway API Inference Extension InferencePool
// targeting a dedicated per-service EPP.
func RenderInferencePool(svc *v1.InferenceService) *unstructured.Unstructured {
	return RenderInferencePoolWithMode(svc, v1.EPPModeDedicated, nil)
}

// RenderInferencePoolWithMode emits an InferencePool configured for Dedicated or Shared EPP,
// or returns nil when EPPMode is Disabled.
func RenderInferencePoolWithMode(
	svc *v1.InferenceService,
	defaultMode v1.EPPMode,
	sharedEPP *v1.ObjectRef,
) *unstructured.Unstructured {
	mode := EffectiveEPPMode(svc, defaultMode)
	if mode == v1.EPPModeDisabled {
		return nil
	}
	targetSvcName := EPPName(svc.Name)
	if mode == v1.EPPModeShared {
		ref := resolveSharedEPPRef(svc, sharedEPP)
		if ref.Namespace == "" || ref.Namespace == svc.Namespace {
			targetSvcName = ref.Name
		}
	}
	eppRef := map[string]any{
		fieldName: targetSvcName,
		fieldKind: "Service",
		fieldPort: map[string]any{
			"number": int64(DefaultEPPPort),
		},
	}
	return newNamespacedUnstructured(
		"inference.networking.k8s.io/v1",
		"InferencePool",
		InferencePoolName(svc.Name),
		svc.Namespace,
		WorkloadLabels(svc, roleServing),
		map[string]any{
			"selector": map[string]any{
				"matchLabels": map[string]any{
					v1.LabelService: svc.Name,
					v1.LabelServing: v1.LabelServingValue,
				},
			},
			"targetPorts": []any{
				map[string]any{"number": int64(DefaultServingPort)},
			},
			"endpointPickerRef": eppRef,
		},
	)
}
