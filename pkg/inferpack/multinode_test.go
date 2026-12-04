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
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// The MultiNode vLLM group must be one distributed run, not N independent servers:
// every node gets the same LWS-injected flags, and only the worker is headless (#59).
func TestMultiNodeVLLMLeaderAndWorkerArgs(t *testing.T) {
	svc := multiNodeService()
	svc.Spec.Topology.TensorParallelSize = 8
	svc.Spec.Topology.PipelineParallelSize = 2
	svc.Spec.Topology.ResourcesPerWorker.GPUs = 8

	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	leader := lwsArgList(t, lws, "leaderTemplate")
	worker := lwsArgList(t, lws, "workerTemplate")

	// $(VAR) is expanded by the kubelet from the container env LWS injects. Render the
	// literal placeholder; expanding it here would bake one Pod's identity into the template.
	for _, want := range []string{
		"--nnodes=$(LWS_GROUP_SIZE)",
		"--node-rank=$(LWS_WORKER_INDEX)",
		"--master-addr=$(LWS_LEADER_ADDRESS)",
		"--distributed-executor-backend=mp",
	} {
		if !slices.Contains(leader, want) {
			t.Errorf("leader args %v miss %q", leader, want)
		}
		if !slices.Contains(worker, want) {
			t.Errorf("worker args %v miss %q", worker, want)
		}
	}
	if slices.Contains(leader, "--headless") {
		t.Errorf("leader args %v must not contain --headless", leader)
	}

	// The worker differs from the leader by exactly one flag: --headless.
	if got := countArg(worker, "--headless"); got != 1 {
		t.Fatalf("worker has %d --headless flags, want 1: %v", got, worker)
	}
	workerWithoutHeadless := slices.DeleteFunc(slices.Clone(worker), func(a string) bool {
		return a == "--headless"
	})
	if !sameArgs(leader, workerWithoutHeadless) {
		t.Errorf("worker flags other than --headless differ from leader:\n leader = %v\n worker = %v", leader, worker)
	}
}

// Only vLLM implements the mp multi-node mode. Other engines keep their single-node
// arguments until their multi-node protocols are wired up.
func TestMultiNodeOtherEnginesKeepSingleNodeArgs(t *testing.T) {
	for _, engine := range []v1.EngineType{v1.EngineSGLang, v1.EngineTriton} {
		t.Run(string(engine), func(t *testing.T) {
			svc := multiNodeService()
			svc.Spec.Engine.Type = engine

			lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
			for _, template := range []string{"leaderTemplate", "workerTemplate"} {
				args := lwsArgList(t, lws, template)
				for _, forbidden := range []string{
					"--nnodes=$(LWS_GROUP_SIZE)",
					"--node-rank=$(LWS_WORKER_INDEX)",
					"--master-addr=$(LWS_LEADER_ADDRESS)",
					"--distributed-executor-backend=mp",
					"--headless",
				} {
					if slices.Contains(args, forbidden) {
						t.Errorf("%s args %v must not contain %q", template, args, forbidden)
					}
				}
			}
		})
	}
}

// SingleNode and Disaggregated pods are independent replicas and never take the
// multi-node flags.
func TestSingleNodeKeepsReplicaArgs(t *testing.T) {
	svc := baseService()
	dep := RenderDeployments(svc, ModelMountSpec{})[0]
	args := dep.Spec.Template.Spec.Containers[0].Args
	for _, forbidden := range []string{
		"--nnodes=$(LWS_GROUP_SIZE)",
		"--node-rank=$(LWS_WORKER_INDEX)",
		"--master-addr=$(LWS_LEADER_ADDRESS)",
		"--distributed-executor-backend=mp",
		"--headless",
	} {
		if slices.Contains(args, forbidden) {
			t.Errorf("SingleNode args %v must not contain %q", args, forbidden)
		}
	}
}

// A headless worker serves no HTTP, so it must not be selected by the user Service or
// the InferencePool. The leader keeps LabelServing; the worker must not carry it.
func TestMultiNodeLabelsSelectOnlyTheLeader(t *testing.T) {
	svc := multiNodeService()
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	templates := lwsTemplateLabels(t, lws)

	leader := labels.Set(templates["leader"])
	worker := labels.Set(templates["worker"])

	if leader.Get(v1.LabelLWSNode) != v1.LabelLWSNodeLeader {
		t.Errorf("leader %s = %q, want %q", v1.LabelLWSNode, leader.Get(v1.LabelLWSNode), v1.LabelLWSNodeLeader)
	}
	if worker.Get(v1.LabelLWSNode) != v1.LabelLWSNodeWorker {
		t.Errorf("worker %s = %q, want %q", v1.LabelLWSNode, worker.Get(v1.LabelLWSNode), v1.LabelLWSNodeWorker)
	}
	if leader.Get(v1.LabelServing) != v1.LabelServingValue {
		t.Errorf("leader labels %v miss %s=%s", leader, v1.LabelServing, v1.LabelServingValue)
	}
	if worker.Has(v1.LabelServing) {
		t.Errorf("worker labels %v must not carry %s", worker, v1.LabelServing)
	}

	serviceSel := labels.SelectorFromSet(RenderServingService(svc).Spec.Selector)
	if !serviceSel.Matches(leader) {
		t.Errorf("serving Service selector %v does not match leader %v", serviceSel, leader)
	}
	if serviceSel.Matches(worker) {
		t.Errorf("serving Service selector %v must not match worker %v", serviceSel, worker)
	}

	poolLabels, found, err := unstructured.NestedStringMap(RenderInferencePool(svc).Object, "spec", "selector", "matchLabels")
	if err != nil || !found {
		t.Fatalf("InferencePool matchLabels: found=%v err=%v", found, err)
	}
	poolSel := labels.SelectorFromSet(poolLabels)
	if !poolSel.Matches(leader) {
		t.Errorf("InferencePool selector %v does not match leader %v", poolSel, leader)
	}
	if poolSel.Matches(worker) {
		t.Errorf("InferencePool selector %v must not match worker %v", poolSel, worker)
	}
}

// The EPP takes its endpoint set from the InferencePool CR it watches, so there is no
// separate --endpoint-selector flag to keep in sync. Guard that assumption: if a
// selector flag is ever added to the EPP args, this test reminds the author to share
// the same label set as the pool.
func TestEPPArgsHaveNoIndependentEndpointSelector(t *testing.T) {
	for _, arg := range RenderEPPDeployment(baseService()).Spec.Template.Spec.Containers[0].Args {
		if len(arg) > 0 && (arg == "--endpoint-selector" || arg == "--pod-selector") {
			t.Fatalf("EPP arg %q introduces a selector independent of the InferencePool", arg)
		}
	}
}

// lwsArgList returns the engine container arguments of one LWS template.
func lwsArgList(t *testing.T, lws *unstructured.Unstructured, template string) []string {
	t.Helper()
	raw, found, err := unstructured.NestedFieldNoCopy(
		lws.Object, "spec", "leaderWorkerTemplate", template, "spec", "containers")
	if err != nil || !found {
		t.Fatalf("%s containers not found: found=%v err=%v", template, found, err)
	}
	list, ok := raw.([]any)
	if !ok || len(list) == 0 {
		t.Fatalf("%s containers have unexpected shape: %T", template, raw)
	}
	container, ok := list[0].(map[string]any)
	if !ok {
		t.Fatalf("%s container has unexpected shape: %T", template, list[0])
	}
	rawArgs, ok := container["args"].([]any)
	if !ok {
		t.Fatalf("%s container args have unexpected shape: %T", template, container["args"])
	}
	args := make([]string, 0, len(rawArgs))
	for _, a := range rawArgs {
		s, ok := a.(string)
		if !ok {
			t.Fatalf("%s arg has unexpected shape: %T", template, a)
		}
		args = append(args, s)
	}
	return args
}

func countArg(args []string, want string) int {
	n := 0
	for _, a := range args {
		if a == want {
			n++
		}
	}
	return n
}

// sameArgs compares argument multisets: order does not matter to argparse, but a
// duplicated or dropped flag does.
func sameArgs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	sortedA := slices.Clone(a)
	sortedB := slices.Clone(b)
	slices.Sort(sortedA)
	slices.Sort(sortedB)
	return slices.Equal(sortedA, sortedB)
}

// The LeaderWorkerSet object name must differ from the serving Service name.
// LeaderWorkerSet publishes <lws>-<idx>.<lws>.<ns> Pod DNS through a headless
// Service named after itself, and LWS_LEADER_ADDRESS resolves to that name. The
// serving ClusterIP Service already holds the InferenceService name, so an LWS
// named the same is rejected with a controller-owner conflict (#73).
func TestLeaderWorkerSetObjectNameDiffersFromServingService(t *testing.T) {
	svc := multiNodeService()
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	serving := RenderServingService(svc)

	if want := svc.Name + "-lws"; lws.GetName() != want {
		t.Errorf("LeaderWorkerSet name = %q, want %q", lws.GetName(), want)
	}
	if serving.Name != svc.Name {
		t.Errorf("serving Service name = %q, want %q (user-facing DNS contract)", serving.Name, svc.Name)
	}
	if lws.GetName() == serving.Name {
		t.Errorf("LeaderWorkerSet and serving Service share name %q; the LWS headless Service would collide", lws.GetName())
	}
	if got := lws.GetNamespace(); got != svc.Namespace {
		t.Errorf("LeaderWorkerSet namespace = %q, want %q", got, svc.Namespace)
	}
}
