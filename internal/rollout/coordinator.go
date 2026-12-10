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

package rollout

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// SyncRequest describes one synchronized weight update barrier for an RLRollout pool.
type SyncRequest struct {
	Namespace                string
	RolloutServiceName       string
	EngineEndpoint           string
	Protocol                 string
	TargetPolicyVersion      string
	DrainTimeout             time.Duration
	AbortInFlightOnTimeout   bool
	FlushEPPAndEngineKVCache bool
}

// Coordinator drives the control-plane steps of an RL rollout weight sync barrier.
type Coordinator interface {
	Drain(ctx context.Context, req SyncRequest) error
	SyncWeights(ctx context.Context, req SyncRequest) error
	FlushCache(ctx context.Context, req SyncRequest) error
}

// NoopCoordinator succeeds immediately for every phase; used when direct HTTP
// engine control is disabled or in unit/envtest runs without live engine pods.
type NoopCoordinator struct{}

func (NoopCoordinator) Drain(context.Context, SyncRequest) error       { return nil }
func (NoopCoordinator) SyncWeights(context.Context, SyncRequest) error { return nil }
func (NoopCoordinator) FlushCache(context.Context, SyncRequest) error  { return nil }

// HTTPCoordinator invokes standard vLLM/SGLang control endpoints (/sleep, /update_weights,
// /reset_prefix_cache, /wake_up) on the target rollout service. Redirects are disabled to
// prevent SSRF redirection attacks and each step uses a bounded timeout.
type HTTPCoordinator struct {
	Client      *http.Client
	BearerToken string
}

func (c *HTTPCoordinator) httpClient() *http.Client {
	if c.Client != nil {
		return c.Client
	}
	return &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func (c *HTTPCoordinator) Drain(ctx context.Context, req SyncRequest) error {
	if req.EngineEndpoint == "" {
		return nil
	}
	payload := map[string]any{
		"level":                 1,
		"drain_timeout_seconds": int(req.DrainTimeout.Seconds()),
		"abort_in_flight":       req.AbortInFlightOnTimeout,
		"target_policy_version": req.TargetPolicyVersion,
	}
	return c.postJSON(ctx, req.EngineEndpoint+"/sleep", payload)
}

func (c *HTTPCoordinator) SyncWeights(ctx context.Context, req SyncRequest) error {
	if req.EngineEndpoint == "" {
		return nil
	}
	payload := map[string]any{
		"protocol":       req.Protocol,
		"policy_version": req.TargetPolicyVersion,
	}
	return c.postJSON(ctx, req.EngineEndpoint+"/update_weights", payload)
}

func (c *HTTPCoordinator) FlushCache(ctx context.Context, req SyncRequest) error {
	if req.EngineEndpoint == "" {
		return nil
	}
	if req.FlushEPPAndEngineKVCache {
		if err := c.postJSON(ctx, req.EngineEndpoint+"/reset_prefix_cache", map[string]any{}); err != nil {
			return err
		}
	}
	return c.postJSON(ctx, req.EngineEndpoint+"/wake_up", map[string]any{})
}

func (c *HTTPCoordinator) postJSON(ctx context.Context, url string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.BearerToken != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return fmt.Errorf("POST %s: %w", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s returned HTTP %d", url, resp.StatusCode)
	}
	return nil
}
