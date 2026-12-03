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

// EPPServiceEndpoint returns the cluster DNS endpoint exposed by EPP.
func EPPServiceEndpoint(svc *v1.InferenceService) string {
	return fmt.Sprintf("%s.%s.svc:%d", EPPName(svc.Name), svc.Namespace, DefaultEPPPort)
}

// RenderServingService builds the ClusterIP Service targeting primary serving pods.
func RenderServingService(svc *v1.InferenceService) *corev1.Service {
	ports := make([]corev1.ServicePort, 0, 1+len(svc.Spec.ExtraPorts))
	ports = append(ports, corev1.ServicePort{
		Name:       "http",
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
				v1.LabelRole:    roleServing,
			},
			Ports: ports,
		},
	}
}

// RenderEPPDeployment renders the llm-d Endpoint Picker Deployment for an InferenceService.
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
					Containers: []corev1.Container{{
						Name:  "epp",
						Image: eppImg,
						Args: []string{
							// Flag names follow the DefaultEPPImage (epp:v0.3.0) Usage: single-dash, camelCase.
							"-poolName=" + InferencePoolName(svc.Name),
							"-poolNamespace=" + svc.Namespace,
							"-grpcPort=" + fmt.Sprintf("%d", DefaultEPPPort),
						},
						Ports: []corev1.ContainerPort{{
							Name:          "grpc",
							ContainerPort: DefaultEPPPort,
							Protocol:      corev1.ProtocolTCP,
						}},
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
				Name:       "grpc",
				Port:       DefaultEPPPort,
				TargetPort: intstr.FromInt32(DefaultEPPPort),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
}

// RenderInferencePool emits an unstructured Gateway API Inference Extension InferencePool
// in inference.networking.k8s.io/v1, the version the GAIE CRD serves (v1alpha2 is not served
// and fails apply with no kind match). Field mapping from v1alpha2:
//   - selector (flat map)      -> selector.matchLabels
//   - targetPortNumber         -> targetPorts[].number
//   - extensionRef             -> endpointPickerRef (kind defaults to Service, so port is required)
func RenderInferencePool(svc *v1.InferenceService) *unstructured.Unstructured {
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
					v1.LabelRole:    roleServing,
				},
			},
			"targetPorts": []any{
				map[string]any{"number": int64(DefaultServingPort)},
			},
			"endpointPickerRef": map[string]any{
				fieldName: EPPName(svc.Name),
				"kind":    "Service",
				fieldPort: map[string]any{
					"number": int64(DefaultEPPPort),
				},
			},
		},
	)
}
