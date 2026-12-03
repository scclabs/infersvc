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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const (
	// engineHealthPath is served by vLLM and SGLang on DefaultServingPort.
	// Triton serves /v2/health/ready instead and is therefore excluded.
	engineHealthPath = "/health"

	// startupPeriodSeconds × startupFailureThreshold is the cold-start budget
	// (10s × 200 = 2000s ≈ 33 min), covering large-model weight loading and compilation.
	startupPeriodSeconds    = 10
	startupFailureThreshold = 200

	readinessPeriodSeconds    = 10
	readinessTimeoutSeconds   = 5
	readinessFailureThreshold = 3
)

// engineHTTPProbes returns the readiness and startup probes for an engine container.
// Both are nil for engines that do not expose /health on the serving port, so the
// container falls back to the default behaviour rather than failing on a wrong path.
func engineHTTPProbes(svc *v1.InferenceService) (readiness, startup *corev1.Probe) {
	if svc.Spec.Engine.Type == v1.EngineTriton {
		return nil, nil
	}
	httpGet := corev1.HTTPGetAction{
		Path: engineHealthPath,
		Port: intstr.FromInt32(DefaultServingPort),
	}
	readiness = &corev1.Probe{
		ProbeHandler:     corev1.ProbeHandler{HTTPGet: &httpGet},
		PeriodSeconds:    readinessPeriodSeconds,
		TimeoutSeconds:   readinessTimeoutSeconds,
		FailureThreshold: readinessFailureThreshold,
	}
	startup = &corev1.Probe{
		ProbeHandler:     corev1.ProbeHandler{HTTPGet: &httpGet},
		PeriodSeconds:    startupPeriodSeconds,
		FailureThreshold: startupFailureThreshold,
	}
	return readiness, startup
}

// probeToMap converts a Probe into the unstructured form used by LeaderWorkerSet templates.
func probeToMap(p *corev1.Probe) map[string]any {
	out := map[string]any{
		"httpGet": map[string]any{
			"path":    p.HTTPGet.Path,
			fieldPort: int64(p.HTTPGet.Port.IntValue()),
		},
		"periodSeconds":    int64(p.PeriodSeconds),
		"failureThreshold": int64(p.FailureThreshold),
	}
	if p.TimeoutSeconds > 0 {
		out["timeoutSeconds"] = int64(p.TimeoutSeconds)
	}
	return out
}
