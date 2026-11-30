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
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

func companionTestService() *v1.InferenceService {
	return &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-chat", Namespace: "team-a"},
		Spec: v1.InferenceServiceSpec{
			Engine: v1.InferEngineSpec{Image: "vllm/vllm-openai:latest"},
		},
	}
}

func TestRenderModelRoute(t *testing.T) {
	svc := companionTestService()
	if route := RenderModelRoute(svc); route != nil {
		t.Fatalf("routing absent rendered %+v, want nil", route)
	}

	disabled := false
	svc.Spec.Routing = &v1.InferRoutingSpec{Enabled: &disabled}
	if route := RenderModelRoute(svc); route != nil {
		t.Fatalf("routing disabled rendered %+v, want nil", route)
	}

	svc.Spec.Routing = &v1.InferRoutingSpec{
		GatewayRef: &v1.ObjectRef{Name: "platform", Namespace: "gateway-system"},
	}
	route := RenderModelRoute(svc)
	if route == nil {
		t.Fatal("enabled routing rendered nothing")
	}
	if route.Name != "llama-chat" || route.Namespace != "team-a" {
		t.Fatalf("route identity = %s/%s, want team-a/llama-chat", route.Namespace, route.Name)
	}
	if route.Spec.ModelName != "llama-chat" {
		t.Fatalf("modelName = %q, want the service name", route.Spec.ModelName)
	}
	if route.Spec.Visibility != v1.RouteVisibilityTenantPrivate {
		t.Fatalf("visibility = %q, want TenantPrivate", route.Spec.Visibility)
	}
	if len(route.Spec.Backends) != 1 || route.Spec.Backends[0].ServiceRef.Name != "llama-chat" ||
		route.Spec.Backends[0].Weight != 100 {
		t.Fatalf("backends = %+v, want 100%% to the service", route.Spec.Backends)
	}
	if route.Spec.GatewayRef == nil || route.Spec.GatewayRef.Name != "platform" {
		t.Fatalf("gatewayRef = %+v, want the declared gateway", route.Spec.GatewayRef)
	}
	if route.Labels[v1.LabelManagedBy] != v1.ManagedBy || route.Labels[v1.LabelCompanion] != "ModelRoute" {
		t.Fatalf("labels = %v, want operator ownership labels", route.Labels)
	}
}

func TestRenderTokenRateLimitPolicy(t *testing.T) {
	svc := companionTestService()
	svc.Spec.Routing = &v1.InferRoutingSpec{GatewayRef: &v1.ObjectRef{Name: "platform"}}
	policy := RenderTokenRateLimitPolicy(svc)
	if policy != nil {
		t.Fatalf("rate limit absent rendered %+v, want nil", policy)
	}

	svc = companionTestService()
	svc.Spec.RateLimit = &v1.InferRateLimitSpec{}
	policy = RenderTokenRateLimitPolicy(svc)
	if policy.Name != "llama-chat-ratelimit" {
		t.Fatalf("policy name = %q", policy.Name)
	}
	if policy.Spec.DefaultTier != DefaultRateLimitTier {
		t.Fatalf("defaultTier = %q, want %q", policy.Spec.DefaultTier, DefaultRateLimitTier)
	}
	if got := policy.Spec.Tiers[0].LimitsPerUser.RequestsPerMinute; got != DefaultRequestsPerMinute {
		t.Fatalf("default requestsPerMinute = %d, want %d", got, DefaultRequestsPerMinute)
	}
	if ref := policy.Spec.TargetGatewayRef; ref.Name != DefaultGatewayName || ref.Namespace != "team-a" {
		t.Fatalf("targetGatewayRef = %+v, want the default gateway in the service namespace", ref)
	}

	svc.Spec.Routing = &v1.InferRoutingSpec{GatewayRef: &v1.ObjectRef{Name: "platform", Namespace: "gateway-system"}}
	policy = RenderTokenRateLimitPolicy(svc)
	if ref := policy.Spec.TargetGatewayRef; ref.Name != "platform" || ref.Namespace != "gateway-system" {
		t.Fatalf("targetGatewayRef = %+v, want the routing gateway", ref)
	}

	svc.Spec.RateLimit = &v1.InferRateLimitSpec{
		DefaultTier:          "gold",
		TargetGatewayRef:     &v1.ObjectRef{Name: "dedicated"},
		TokensPerMinute:      5000,
		MaxConcurrentStreams: 8,
	}
	policy = RenderTokenRateLimitPolicy(svc)
	if ref := policy.Spec.TargetGatewayRef; ref.Name != "dedicated" || ref.Namespace != "team-a" {
		t.Fatalf("targetGatewayRef = %+v, want the explicit gateway with a defaulted namespace", ref)
	}
	limits := policy.Spec.Tiers[0].LimitsPerUser
	if policy.Spec.DefaultTier != "gold" || policy.Spec.Tiers[0].Name != "gold" {
		t.Fatalf("tier = %q/%q, want gold", policy.Spec.DefaultTier, policy.Spec.Tiers[0].Name)
	}
	if limits.TokensPerMinute != 5000 || limits.MaxConcurrentStreams != 8 || limits.RequestsPerMinute != 0 {
		t.Fatalf("limits = %+v, want only the declared limits", limits)
	}
}

func TestRenderLoRABindings(t *testing.T) {
	svc := companionTestService()
	svc.Spec.LoRAs = []v1.InferLoRASpec{
		{Name: "Chat_Adapter", ArtifactName: "chat-art", ExposedModelName: "chat"},
		{ArtifactName: "code-art", ExposedModelName: "code", ArtifactNamespace: "artifacts"},
		{ArtifactName: "Plain", ExposedModelName: "plain-model"},
	}
	bindings := RenderLoRABindings(svc)
	if len(bindings) != 3 {
		t.Fatalf("rendered %d bindings, want 3", len(bindings))
	}
	if got, want := bindings[0].Name, "llama-chat-lora-chat-adapter"; got != want {
		t.Fatalf("binding name = %q, want %q", got, want)
	}
	if ref := bindings[1].Spec.AdapterArtifactRef; ref.Name != "code-art" || ref.Namespace != "artifacts" {
		t.Fatalf("artifactRef = %+v, want the declared namespace", ref)
	}
	if ref := bindings[0].Spec.AdapterArtifactRef; ref.Namespace != "team-a" {
		t.Fatalf("artifactRef namespace = %q, want the service namespace", ref.Namespace)
	}
	if got, want := bindings[2].Name, "llama-chat-lora-plain-model"; got != want {
		t.Fatalf("binding name = %q, want the exposed model fallback %q", got, want)
	}
	if target := bindings[0].Spec.TargetBaseServiceRef; target.Name != "llama-chat" || target.Namespace != "team-a" {
		t.Fatalf("targetBaseServiceRef = %+v", target)
	}
	if names := LoRABindingCompanionNames(svc); len(names) != 3 {
		t.Fatalf("desired name set = %v, want 3 entries", names)
	}
}

func TestLoRABindingCompanionNameIsBounded(t *testing.T) {
	name := LoRABindingCompanionName(strings.Repeat("s", 60), v1.InferLoRASpec{Name: strings.Repeat("l", 60)})
	if len(name) > 63 {
		t.Fatalf("companion name %q exceeds 63 characters", name)
	}
	other := LoRABindingCompanionName(strings.Repeat("s", 60), v1.InferLoRASpec{Name: strings.Repeat("l", 59)})
	if name == other {
		t.Fatal("truncated names collide for distinct adapters")
	}
}
