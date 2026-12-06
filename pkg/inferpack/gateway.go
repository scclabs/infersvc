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

// HTTPRouteName returns the deterministic Gateway API HTTPRoute name for a ModelRoute.
func HTTPRouteName(routeName string) string {
	return "mroute-" + routeName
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
		backendRefs = append(backendRefs, map[string]any{
			fieldName:      b.ServiceRef.Name,
			fieldNamespace: ns,
			fieldPort:      int64(DefaultServingPort),
			"weight":       int64(b.Weight),
		})
	}
	if fb := route.Spec.FallbackServiceRef; fb != nil && fb.Name != "" {
		ns := fb.Namespace
		if ns == "" {
			ns = route.Namespace
		}
		backendRefs = append(backendRefs, map[string]any{
			fieldName:      fb.Name,
			fieldNamespace: ns,
			fieldPort:      int64(DefaultServingPort),
			"weight":       int64(1),
		})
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
		map[string]any{
			"parentRefs": []any{map[string]any{
				fieldName:      gwName,
				fieldNamespace: gwNS,
			}},
			"rules": []any{map[string]any{
				"matches": []any{map[string]any{
					"path": map[string]any{fieldType: "PathPrefix", "value": "/v1"},
					"headers": []any{map[string]any{
						fieldName: "x-infersvc-model",
						"value":   route.Spec.ModelName,
					}},
				}},
				"backendRefs": backendRefs,
			}},
		},
	)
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
