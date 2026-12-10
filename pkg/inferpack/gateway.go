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
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// DefaultRequestTimeoutSeconds is the default Gateway API HTTPRoute request timeout
// suited for streaming LLM inference responses.
const DefaultRequestTimeoutSeconds = int32(300)

// HTTPRouteName returns the deterministic Gateway API HTTPRoute name for a ModelRoute.
func HTTPRouteName(routeName string) string {
	return "mroute-" + routeName
}

// ValidateModelRoute checks semantic validity of a ModelRoute spec.
func ValidateModelRoute(route *v1.ModelRoute) error {
	if strings.TrimSpace(route.Spec.ModelName) == "" {
		return fmt.Errorf("spec.modelName must not be empty")
	}
	if len(route.Spec.Backends) == 0 {
		return fmt.Errorf("spec.backends must define at least one backend")
	}
	var totalWeight int64
	for i, b := range route.Spec.Backends {
		if strings.TrimSpace(b.ServiceRef.Name) == "" {
			return fmt.Errorf("spec.backends[%d].serviceRef.name must not be empty", i)
		}
		if b.Weight < 0 {
			return fmt.Errorf("spec.backends[%d].weight must be non-negative", i)
		}
		if b.BackendKind != "" && b.BackendKind != v1.RouteBackendInferencePool && b.BackendKind != v1.RouteBackendService {
			return fmt.Errorf("spec.backends[%d].backendKind %q is invalid", i, b.BackendKind)
		}
		totalWeight += int64(b.Weight)
	}
	if totalWeight == 0 {
		return fmt.Errorf("spec.backends total weight must be greater than 0")
	}
	if route.Spec.RequestTimeoutSeconds < 0 || route.Spec.BackendRequestTimeoutSeconds < 0 {
		return fmt.Errorf("timeout seconds must be non-negative")
	}
	return nil
}

// RenderHTTPRoute compiles a ModelRoute into a Gateway API v1 HTTPRoute unstructured object.
func RenderHTTPRoute(route *v1.ModelRoute) *unstructured.Unstructured {
	gwName := "infersvc-ai-gateway"
	gwNS := route.Namespace
	if route.Spec.GatewayRef != nil && route.Spec.GatewayRef.Name != "" {
		gwName = route.Spec.GatewayRef.Name
		if route.Spec.GatewayRef.Namespace != "" {
			gwNS = route.Spec.GatewayRef.Namespace
		}
	}

	backendRefs := make([]any, 0, len(route.Spec.Backends)+1)
	for _, b := range route.Spec.Backends {
		ns := b.ServiceRef.Namespace
		if ns == "" {
			ns = route.Namespace
		}
		backendRefs = append(backendRefs, renderHTTPRouteBackendRef(b.ServiceRef.Name, ns, b.BackendKind, b.Weight))
	}
	if fb := route.Spec.FallbackServiceRef; fb != nil && fb.Name != "" {
		ns := fb.Namespace
		if ns == "" {
			ns = route.Namespace
		}
		fbKind := route.Spec.FallbackBackendKind
		if fbKind == "" {
			fbKind = v1.RouteBackendInferencePool
		}
		backendRefs = append(backendRefs, renderHTTPRouteBackendRef(fb.Name, ns, fbKind, 1))
	}

	rule := map[string]any{
		"matches": []any{map[string]any{
			"path": map[string]any{fieldType: "PathPrefix", "value": "/v1"},
			"headers": []any{map[string]any{
				fieldName: "x-infersvc-model",
				"value":   route.Spec.ModelName,
			}},
		}},
		"backendRefs": backendRefs,
	}

	reqTimeout := route.Spec.RequestTimeoutSeconds
	if reqTimeout == 0 {
		reqTimeout = DefaultRequestTimeoutSeconds
	}
	timeouts := map[string]any{
		"request": fmt.Sprintf("%ds", reqTimeout),
	}
	if route.Spec.BackendRequestTimeoutSeconds > 0 {
		timeouts["backendRequest"] = fmt.Sprintf("%ds", route.Spec.BackendRequestTimeoutSeconds)
	}
	rule["timeouts"] = timeouts

	if cors := route.Spec.CORS; cors != nil {
		corsMap := map[string]any{}
		if len(cors.AllowOrigins) > 0 {
			origins := make([]any, len(cors.AllowOrigins))
			for i, o := range cors.AllowOrigins {
				origins[i] = o
			}
			corsMap["allowOrigins"] = origins
		}
		if len(cors.AllowMethods) > 0 {
			methods := make([]any, len(cors.AllowMethods))
			for i, m := range cors.AllowMethods {
				methods[i] = m
			}
			corsMap["allowMethods"] = methods
		}
		if len(cors.AllowHeaders) > 0 {
			headers := make([]any, len(cors.AllowHeaders))
			for i, h := range cors.AllowHeaders {
				headers[i] = h
			}
			corsMap["allowHeaders"] = headers
		}
		if cors.MaxAgeSeconds > 0 {
			corsMap["maxAge"] = int64(cors.MaxAgeSeconds)
		}
		rule["filters"] = []any{map[string]any{
			fieldType: "CORS",
			"cors":    corsMap,
		}}
	}

	specMap := map[string]any{
		"parentRefs": []any{map[string]any{
			fieldName:      gwName,
			fieldNamespace: gwNS,
		}},
		"rules": []any{rule},
	}
	if len(route.Spec.Hostnames) > 0 {
		hosts := make([]any, len(route.Spec.Hostnames))
		for i, h := range route.Spec.Hostnames {
			hosts[i] = h
		}
		specMap["hostnames"] = hosts
	}

	return newNamespacedUnstructured(
		"gateway.networking.k8s.io/v1",
		"HTTPRoute",
		HTTPRouteName(route.Name),
		route.Namespace,
		map[string]any{
			v1.LabelManagedBy:               v1.ManagedBy,
			"infer.scclabs.dev/model-route": route.Name,
		},
		specMap,
	)
}

func renderHTTPRouteBackendRef(svcName, ns string, kind v1.RouteBackendKind, weight int32) map[string]any {
	if kind == v1.RouteBackendService {
		return map[string]any{
			fieldName:      svcName,
			fieldNamespace: ns,
			fieldPort:      int64(DefaultServingPort),
			"weight":       int64(weight),
		}
	}
	return map[string]any{
		"group":        InferencePoolGroup,
		fieldKind:      "InferencePool",
		fieldName:      InferencePoolName(svcName),
		fieldNamespace: ns,
		fieldPort:      int64(DefaultServingPort),
		"weight":       int64(weight),
	}
}

// RateLimitConfigMapName returns the deterministic ConfigMap name for a TokenRateLimitPolicy.
func RateLimitConfigMapName(policyName string) string {
	return policyName + "-ratelimit"
}

// RenderRateLimitConfigMap validates and serializes policy tiers into a deterministic ConfigMap.
func RenderRateLimitConfigMap(policy *v1.TokenRateLimitPolicy) (*corev1.ConfigMap, error) {
	if strings.TrimSpace(policy.Spec.TargetGatewayRef.Name) == "" {
		return nil, fmt.Errorf("spec.targetGatewayRef.name must not be empty")
	}
	if len(policy.Spec.Tiers) == 0 {
		return nil, fmt.Errorf("spec.tiers must define at least one tier")
	}
	seen := make(map[string]bool, len(policy.Spec.Tiers))
	tierNames := make([]string, 0, len(policy.Spec.Tiers))
	for _, tier := range policy.Spec.Tiers {
		if tier.Name == "" {
			return nil, fmt.Errorf("tier name must not be empty")
		}
		if seen[tier.Name] {
			return nil, fmt.Errorf("duplicate tier name %q", tier.Name)
		}
		if tier.EPPPriorityLevel < 0 || tier.FairnessWeight < 0 {
			return nil, fmt.Errorf("tier %q priority and fairness weight must be non-negative", tier.Name)
		}
		lim := tier.LimitsPerUser
		if lim.RequestsPerMinute < 0 || lim.TokensPerMinute < 0 ||
			lim.MaxConcurrentStreams < 0 || lim.MaxOutputTokensPerRequest < 0 {
			return nil, fmt.Errorf("tier %q limitsPerUser values must be non-negative", tier.Name)
		}
		seen[tier.Name] = true
		tierNames = append(tierNames, tier.Name)
	}
	defaultTier := policy.Spec.DefaultTier
	if defaultTier == "" {
		defaultTier = policy.Spec.Tiers[0].Name
	}
	if !slices.Contains(tierNames, defaultTier) {
		return nil, fmt.Errorf("defaultTier %q is not listed in spec.tiers", defaultTier)
	}

	payload, err := json.MarshalIndent(policy.Spec, "", "  ")
	if err != nil {
		return nil, err
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      RateLimitConfigMapName(policy.Name),
			Namespace: policy.Namespace,
			Labels: map[string]string{
				v1.LabelManagedBy: v1.ManagedBy,
			},
		},
		Data: map[string]string{
			"policy.json": string(payload),
		},
	}, nil
}
