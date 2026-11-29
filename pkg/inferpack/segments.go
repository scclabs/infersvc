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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/wutz/inferpilot/api/v1alpha1"
)

const maxBillingSegments = 64

func coreCPU() corev1.ResourceName {
	return corev1.ResourceCPU
}

// SyncBillingSegments maintains an append-only billing interval ledger matching TrainPilot semantics.
func SyncBillingSegments(
	existing []v1.BillingSegment,
	activeReplicas int32,
	pricePerHour string,
	now metav1.Time,
) []v1.BillingSegment {
	segments := slices.Clone(existing)
	lastIdx := len(segments) - 1
	hasOpen := lastIdx >= 0 && segments[lastIdx].EndTime == nil

	if activeReplicas <= 0 {
		if hasOpen {
			segments[lastIdx].EndTime = &now
		}
		return trimSegments(segments)
	}

	if hasOpen {
		cur := &segments[lastIdx]
		if cur.ReplicaCount == activeReplicas && cur.PricePerReplicaHour == pricePerHour {
			return trimSegments(segments)
		}
		cur.EndTime = &now
	}

	segments = append(segments, v1.BillingSegment{
		ReplicaCount:        activeReplicas,
		PricePerReplicaHour: pricePerHour,
		StartTime:           now,
	})
	return trimSegments(segments)
}

func trimSegments(segments []v1.BillingSegment) []v1.BillingSegment {
	if len(segments) <= maxBillingSegments {
		return segments
	}
	return segments[len(segments)-maxBillingSegments:]
}
