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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const maxBillingSegments = 64

func coreCPU() corev1.ResourceName {
	return corev1.ResourceCPU
}

// SyncBillingSegments maintains an append-only billing interval ledger matching TrainJob semantics.
//
// It returns the recent segment window (at most maxBillingSegments) and the
// totals of the segments that did not fit. Dropped segments are gone from the
// returned window, so the totals are a delta: callers must add them to the
// stored status.billingTotals rather than overwrite it, and calling again with
// an already trimmed window yields a zero delta (idempotent accumulation).
func SyncBillingSegments(
	existing []v1.BillingSegment,
	activeReplicas int32,
	pricePerHour string,
	now metav1.Time,
) ([]v1.BillingSegment, v1.BillingTotals) {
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

// trimSegments drops the oldest segments beyond the cap and reports what it
// dropped. An open segment (EndTime == nil) is the interval that is still
// being billed and has no end time to convert into replica-seconds, so it is
// never dropped.
func trimSegments(segments []v1.BillingSegment) ([]v1.BillingSegment, v1.BillingTotals) {
	if len(segments) <= maxBillingSegments {
		return segments, v1.BillingTotals{}
	}
	keepFrom := len(segments) - maxBillingSegments
	// Keeping more than the cap is preferable to dropping an open segment,
	// which trimming cannot account for in replica-seconds.
	for i, seg := range segments {
		if seg.EndTime == nil && i < keepFrom {
			keepFrom = i
			break
		}
	}
	return segments[keepFrom:], billingTotalsOf(segments[:keepFrom])
}

// billingTotalsOf reports the replica-seconds and segment count of a dropped
// prefix. Whole seconds are truncated per segment before multiplying by the
// replica count, matching how a segment's duration is billed.
func billingTotalsOf(dropped []v1.BillingSegment) v1.BillingTotals {
	totals := v1.BillingTotals{DroppedSegments: int64(len(dropped))}
	for _, seg := range dropped {
		if seg.EndTime == nil {
			continue
		}
		seconds := int64(seg.EndTime.Sub(seg.StartTime.Time) / time.Second)
		totals.ReplicaSeconds += seconds * int64(seg.ReplicaCount)
	}
	return totals
}
