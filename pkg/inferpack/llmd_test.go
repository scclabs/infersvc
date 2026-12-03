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
	"strings"
	"testing"
)

// TestEPPArgsMatchDefaultImageFlags pins the EPP container args to the flag
// names printed by the DefaultEPPImage (epp:v0.3.0) Usage output:
//
//	-poolName string
//	-poolNamespace string
//	-grpcPort int
//
// The Go flag package rejects unknown flags and exits, so any drift here
// yields CrashLoopBackOff (see issue #43).
func TestEPPArgsMatchDefaultImageFlags(t *testing.T) {
	svc := baseService()
	dep := RenderEPPDeployment(svc)
	if len(dep.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("containers = %d, want 1", len(dep.Spec.Template.Spec.Containers))
	}
	c := dep.Spec.Template.Spec.Containers[0]
	if c.Image != DefaultEPPImage {
		t.Fatalf("image = %q, want %q", c.Image, DefaultEPPImage)
	}

	want := []string{
		"-poolName=" + InferencePoolName(svc.Name),
		"-poolNamespace=" + svc.Namespace,
		"-grpcPort=9002",
	}
	if !slices.Equal(c.Args, want) {
		t.Fatalf("EPP args = %v, want %v", c.Args, want)
	}
	for _, a := range c.Args {
		if strings.HasPrefix(a, "--") {
			t.Errorf("EPP arg %q uses double-dash; v0.3.0 flags are single-dash", a)
		}
	}
}
