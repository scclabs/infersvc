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
	"crypto/sha256"
	"encoding/hex"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const (
	// DefaultRateLimitTier is the tier used when spec.rateLimit omits one.
	DefaultRateLimitTier = "default"
	// DefaultRequestsPerMinute applies when spec.rateLimit declares no limits.
	DefaultRequestsPerMinute int32 = 60
	// DefaultGatewayName is the platform gateway a companion targets when no
	// gateway reference is configured.
	DefaultGatewayName = "default"
	// defaultRouteWeight is the backend weight of the service's own pool.
	defaultRouteWeight int32 = 100
)

// ModelRouteCompanionName returns the ModelRoute name projected for svc. It
// matches the historical gateway projection so upgrades adopt existing routes.
func ModelRouteCompanionName(svcName string) string {
	return svcName
}

// TokenRateLimitPolicyCompanionName returns the TokenRateLimitPolicy name for svc.
func TokenRateLimitPolicyCompanionName(svcName string) string {
	return svcName + "-ratelimit"
}

// LoRABindingCompanionName returns the deterministic LoRABinding name for one
// declared adapter. The key falls back from name to exposedModelName to
// artifactName, matching the legacy projection.
func LoRABindingCompanionName(svcName string, lora v1.InferLoRASpec) string {
	key := strings.TrimSpace(lora.Name)
	if key == "" {
		key = strings.TrimSpace(lora.ExposedModelName)
	}
	if key == "" {
		key = lora.ArtifactName
	}
	return sanitizeName(svcName + "-lora-" + key)
}

// CompanionLabels links a projected companion back to svc.
func CompanionLabels(svc *v1.InferenceService, kind string) map[string]string {
	return map[string]string{
		v1.LabelManagedBy: v1.ManagedBy,
		v1.LabelService:   svc.Name,
		v1.LabelCompanion: kind,
	}
}

// RenderModelRoute builds the ModelRoute companion for svc, or nil when
// spec.routing is absent or disabled. When canary rollout is active and ready,
// traffic is split between the primary pool and the canary Service according to
// spec.rollout.canaryWeight. When scaled to zero with an activator configured,
// traffic temporarily routes to the activator Service to wake the pool.
func RenderModelRoute(svc *v1.InferenceService) *v1.ModelRoute {
	routing := svc.Spec.Routing
	if routing == nil || !enabledDefaultTrue(routing.Enabled) {
		return nil
	}
	modelName := strings.TrimSpace(routing.ModelName)
	if modelName == "" {
		modelName = svc.Name
	}
	visibility := routing.Visibility
	if visibility == "" {
		visibility = v1.RouteVisibilityTenantPrivate
	}

	var backends []v1.RouteBackend
	if svc.Status.Phase == v1.ServicePhaseScaledToZero &&
		svc.Spec.Autoscaling != nil &&
		strings.TrimSpace(svc.Spec.Autoscaling.ScaleToZeroActivatorService) != "" {
		activatorName := strings.TrimSpace(svc.Spec.Autoscaling.ScaleToZeroActivatorService)
		backends = []v1.RouteBackend{{
			ServiceRef:  v1.ObjectRef{Name: activatorName, Namespace: svc.Namespace},
			BackendKind: v1.RouteBackendService,
			Weight:      defaultRouteWeight,
		}}
	} else if IsCanaryActive(svc) && svc.Status.CanaryReadyReplicas > 0 {
		canaryW := min(max(svc.Spec.Rollout.CanaryWeight, 0), 100)
		primaryW := 100 - canaryW
		if primaryW > 0 {
			backends = append(backends, v1.RouteBackend{
				ServiceRef:  v1.ObjectRef{Name: svc.Name, Namespace: svc.Namespace},
				BackendKind: routing.BackendKind,
				Weight:      primaryW,
			})
		}
		if canaryW > 0 {
			backends = append(backends, v1.RouteBackend{
				ServiceRef:  v1.ObjectRef{Name: CanaryServiceName(svc.Name), Namespace: svc.Namespace},
				BackendKind: v1.RouteBackendService,
				Weight:      canaryW,
			})
		}
	} else {
		backends = []v1.RouteBackend{{
			ServiceRef:  v1.ObjectRef{Name: svc.Name, Namespace: svc.Namespace},
			BackendKind: routing.BackendKind,
			Weight:      defaultRouteWeight,
		}}
	}

	route := &v1.ModelRoute{
		TypeMeta: metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "ModelRoute"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      ModelRouteCompanionName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    CompanionLabels(svc, "ModelRoute"),
		},
		Spec: v1.ModelRouteSpec{
			ModelName:             modelName,
			Visibility:            visibility,
			GatewayRef:            routing.GatewayRef,
			Pricing:               routing.Pricing,
			Hostnames:             routing.Hostnames,
			RequestTimeoutSeconds: routing.RequestTimeoutSeconds,
			Backends:              backends,
			FallbackServiceRef:    svc.Spec.FallbackServiceRef,
		},
	}
	return route
}

// RenderTokenRateLimitPolicy builds the TokenRateLimitPolicy companion for svc,
// or nil when spec.rateLimit is absent or disabled.
func RenderTokenRateLimitPolicy(svc *v1.InferenceService) *v1.TokenRateLimitPolicy {
	rate := svc.Spec.RateLimit
	if rate == nil || !enabledDefaultTrue(rate.Enabled) {
		return nil
	}
	tier := strings.TrimSpace(rate.DefaultTier)
	if tier == "" {
		tier = DefaultRateLimitTier
	}
	limits := v1.UserRateLimits{
		RequestsPerMinute:         rate.RequestsPerMinute,
		TokensPerMinute:           rate.TokensPerMinute,
		MaxConcurrentStreams:      rate.MaxConcurrentStreams,
		MaxOutputTokensPerRequest: rate.MaxOutputTokensPerRequest,
	}
	if limits == (v1.UserRateLimits{}) {
		limits.RequestsPerMinute = DefaultRequestsPerMinute
	}
	return &v1.TokenRateLimitPolicy{
		TypeMeta: metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "TokenRateLimitPolicy"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      TokenRateLimitPolicyCompanionName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    CompanionLabels(svc, "TokenRateLimitPolicy"),
		},
		Spec: v1.TokenRateLimitPolicySpec{
			TargetGatewayRef: rateLimitGatewayRef(svc, rate),
			DefaultTier:      tier,
			Tiers: []v1.RateLimitTier{{
				Name:          tier,
				LimitsPerUser: limits,
			}},
		},
	}
}

// rateLimitGatewayRef resolves the policy target: an explicit
// spec.rateLimit.targetGatewayRef, then spec.routing.gatewayRef, then the
// platform default gateway in the service namespace.
func rateLimitGatewayRef(svc *v1.InferenceService, rate *v1.InferRateLimitSpec) v1.ObjectRef {
	if ref := rate.TargetGatewayRef; ref != nil && strings.TrimSpace(ref.Name) != "" {
		return withDefaultNamespace(*ref, svc.Namespace)
	}
	if svc.Spec.Routing != nil && svc.Spec.Routing.GatewayRef != nil && svc.Spec.Routing.GatewayRef.Name != "" {
		return withDefaultNamespace(*svc.Spec.Routing.GatewayRef, svc.Namespace)
	}
	return v1.ObjectRef{Name: DefaultGatewayName, Namespace: svc.Namespace}
}

// RenderLoRABindings builds one LoRABinding per declared adapter, in spec order.
func RenderLoRABindings(svc *v1.InferenceService) []*v1.LoRABinding {
	out := make([]*v1.LoRABinding, 0, len(svc.Spec.LoRAs))
	for _, lora := range svc.Spec.LoRAs {
		artNS := strings.TrimSpace(lora.ArtifactNamespace)
		if artNS == "" {
			artNS = svc.Namespace
		}
		out = append(out, &v1.LoRABinding{
			TypeMeta: metav1.TypeMeta{APIVersion: v1.GroupVersion.String(), Kind: "LoRABinding"},
			ObjectMeta: metav1.ObjectMeta{
				Name:      LoRABindingCompanionName(svc.Name, lora),
				Namespace: svc.Namespace,
				Labels:    CompanionLabels(svc, "LoRABinding"),
			},
			Spec: v1.LoRABindingSpec{
				ExposedModelName:     lora.ExposedModelName,
				AdapterArtifactRef:   v1.ObjectRef{Name: lora.ArtifactName, Namespace: artNS},
				TargetBaseServiceRef: v1.ObjectRef{Name: svc.Name, Namespace: svc.Namespace},
			},
		})
	}
	return out
}

// LoRABindingCompanionNames returns the desired companion names as a set.
func LoRABindingCompanionNames(svc *v1.InferenceService) map[string]struct{} {
	out := make(map[string]struct{}, len(svc.Spec.LoRAs))
	for _, lora := range svc.Spec.LoRAs {
		out[LoRABindingCompanionName(svc.Name, lora)] = struct{}{}
	}
	return out
}

// enabledDefaultTrue treats an omitted flag as enabled, so setting the block
// alone turns the projection on.
func enabledDefaultTrue(enabled *bool) bool {
	return enabled == nil || *enabled
}

func withDefaultNamespace(ref v1.ObjectRef, ns string) v1.ObjectRef {
	if strings.TrimSpace(ref.Namespace) == "" {
		ref.Namespace = ns
	}
	return ref
}

// sanitizeName lowercases and dash-collapses raw into a DNS-1123 label,
// bounded to 63 characters with a stable hash suffix.
func sanitizeName(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	lastDash := false
	for _, r := range strings.ToLower(raw) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			lastDash = false
		default:
			if !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	name := strings.Trim(b.String(), "-")
	if name == "" {
		return "binding"
	}
	if len(name) > 63 {
		name = strings.Trim(name[:54], "-") + "-" + shortHash(raw)
	}
	return name
}

// shortHash returns a stable 8-hex-char digest of raw for name suffixes.
func shortHash(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:4])
}
