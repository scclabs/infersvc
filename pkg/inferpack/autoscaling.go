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
	"slices"
	"strconv"
	"time"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// ResolveScalingBounds computes effective min/max replicas considering CronSchedules at now.
func ResolveScalingBounds(spec *v1.AutoscalingSpec, now time.Time) (int32, int32) {
	if spec == nil {
		return 1, 1
	}
	minRep := int32(1)
	if spec.MinReplicas != nil {
		minRep = max(*spec.MinReplicas, 0)
	}
	maxRep := max(spec.MaxReplicas, max(minRep, 1))

	utcNow := now.UTC()
	hour := int32(utcNow.Hour())
	weekday := int32(utcNow.Weekday())

	for _, sched := range spec.CronSchedules {
		if len(sched.DaysOfWeek) > 0 && !slices.Contains(sched.DaysOfWeek, weekday) {
			continue
		}
		if !hourInWindow(hour, sched.StartHourUTC, sched.EndHourUTC) {
			continue
		}
		if sched.MinReplicas != nil {
			minRep = max(*sched.MinReplicas, 0)
		}
		if sched.MaxReplicas != nil {
			maxRep = max(*sched.MaxReplicas, max(minRep, 1))
		}
	}
	if maxRep < minRep {
		maxRep = minRep
	}
	return minRep, maxRep
}

func hourInWindow(hour, start, end int32) bool {
	if start == end {
		return true
	}
	if start < end {
		return hour >= start && hour < end
	}
	return hour >= start || hour < end
}

// RenderScaledObject compiles AutoscalingSpec into a KEDA ScaledObject unstructured object.
func RenderScaledObject(
	svc *v1.InferenceService,
	targetName string,
	now time.Time,
) *unstructured.Unstructured {
	if svc.Spec.Autoscaling == nil || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	minRep, maxRep := ResolveScalingBounds(svc.Spec.Autoscaling, now)
	triggers := buildKEDATriggers(svc)
	if len(triggers) == 0 {
		return nil
	}
	specMap := map[string]any{
		"scaleTargetRef": map[string]any{
			fieldName: targetName,
		},
		"minReplicaCount": int64(minRep),
		"maxReplicaCount": int64(maxRep),
		"triggers":        triggers,
	}
	if svc.Spec.Autoscaling.StabilizationWindowSeconds > 0 {
		specMap["cooldownPeriod"] = int64(svc.Spec.Autoscaling.StabilizationWindowSeconds)
	}
	return newNamespacedUnstructured(
		"keda.sh/v1alpha1",
		"ScaledObject",
		svc.Name+"-keda",
		svc.Namespace,
		WorkloadLabels(svc, roleServing),
		specMap,
	)
}

func buildKEDATriggers(svc *v1.InferenceService) []any {
	as := svc.Spec.Autoscaling
	var triggers []any
	if as.ScaleUpQueueDepthThreshold > 0 {
		triggers = append(triggers, map[string]any{
			fieldType: "prometheus",
			fieldMetadata: map[string]any{
				"serverAddress": "http://prometheus-operated.monitoring.svc:9090",
				"metricName":    "epp_queue_depth",
				"query": fmt.Sprintf(
					`avg(inference_pool_per_pod_queue_size{name=%q,namespace=%q})`,
					InferencePoolName(svc.Name), svc.Namespace),
				"threshold": strconv.Itoa(int(as.ScaleUpQueueDepthThreshold)),
			},
		})
	}
	if as.ScaleUpKVCacheThresholdPercent > 0 {
		triggers = append(triggers, map[string]any{
			fieldType: "prometheus",
			fieldMetadata: map[string]any{
				"serverAddress": "http://prometheus-operated.monitoring.svc:9090",
				"metricName":    "vllm_kv_cache_usage",
				"query": fmt.Sprintf(
					`avg(vllm:gpu_cache_usage_perc{service=%q,namespace=%q}) * 100`,
					svc.Name, svc.Namespace),
				"threshold": strconv.Itoa(int(as.ScaleUpKVCacheThresholdPercent)),
			},
		})
	}
	return triggers
}

// RenderHPA builds a fallback Kubernetes HorizontalPodAutoscaler when minReplicas >= 1.
func RenderHPA(
	svc *v1.InferenceService,
	targetName string,
	now time.Time,
) *autoscalingv2.HorizontalPodAutoscaler {
	if svc.Spec.Autoscaling == nil || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	minRep, maxRep := ResolveScalingBounds(svc.Spec.Autoscaling, now)
	if minRep == 0 {
		minRep = 1
	}
	utilTarget := int32(80)
	return &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{
			Name:      svc.Name,
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleServing),
		},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       targetName,
			},
			MinReplicas: &minRep,
			MaxReplicas: maxRep,
			Metrics: []autoscalingv2.MetricSpec{{
				Type: autoscalingv2.ResourceMetricSourceType,
				Resource: &autoscalingv2.ResourceMetricSource{
					Name: corev1.ResourceCPU,
					Target: autoscalingv2.MetricTarget{
						Type:               autoscalingv2.UtilizationMetricType,
						AverageUtilization: &utilTarget,
					},
				},
			}},
		},
	}
}
