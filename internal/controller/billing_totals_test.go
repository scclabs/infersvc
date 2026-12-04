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

package controller

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// Issue #66: the controller must ADD the segments a reconcile drops to the
// stored status.billingTotals. Re-running a reconcile over an already trimmed
// ledger must neither zero the total nor count the same segments twice.
func TestUpdateServiceStatusAccumulatesBillingTotals(t *testing.T) {
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	makeSegments := func(from, n int) []v1.BillingSegment {
		segs := make([]v1.BillingSegment, n)
		for i := range segs {
			start := metav1.NewTime(base.Add(time.Duration(from+i) * time.Hour))
			end := metav1.NewTime(base.Add(time.Duration(from+i+1) * time.Hour))
			segs[i] = v1.BillingSegment{
				ReplicaCount:        int32((from+i)%5 + 1),
				PricePerReplicaHour: "1.00",
				StartTime:           start,
				EndTime:             &end,
			}
		}
		return segs
	}
	segmentSeconds := func(segs []v1.BillingSegment, upto int) int64 {
		var total int64
		for i := range upto {
			total += int64(segs[i].EndTime.Sub(segs[i].StartTime.Time)/time.Second) * int64(segs[i].ReplicaCount)
		}
		return total
	}

	all := makeSegments(0, 70)
	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "totals", Namespace: "default"},
		Status:     v1.InferenceServiceStatus{Segments: all},
	}
	r := &InferenceServiceReconciler{}
	now := base.Add(70 * time.Hour)

	t.Run("first reconcile records the dropped prefix", func(t *testing.T) {
		r.updateServiceStatus(svc, true, nil, true, "", "", 0, 0, 0, now)
		if got := svc.Status.BillingTotals.DroppedSegments; got != 6 {
			t.Fatalf("DroppedSegments = %d, want 6", got)
		}
		if got, want := svc.Status.BillingTotals.ReplicaSeconds, segmentSeconds(all, 6); got != want {
			t.Fatalf("ReplicaSeconds = %d, want %d", got, want)
		}
	})

	t.Run("a repeat reconcile neither doubles nor clears the total", func(t *testing.T) {
		r.updateServiceStatus(svc, true, nil, true, "", "", 0, 0, 0, now.Add(time.Minute))
		if got := svc.Status.BillingTotals.DroppedSegments; got != 6 {
			t.Fatalf("DroppedSegments = %d after second reconcile, want 6", got)
		}
		if got, want := svc.Status.BillingTotals.ReplicaSeconds, segmentSeconds(all, 6); got != want {
			t.Fatalf("ReplicaSeconds = %d after second reconcile, want %d", got, want)
		}
	})

	t.Run("later drops accumulate on top of the stored total", func(t *testing.T) {
		appended := makeSegments(70, 3)
		svc.Status.Segments = append(svc.Status.Segments, appended...)
		r.updateServiceStatus(svc, true, nil, true, "", "", 0, 0, 0, now.Add(2*time.Hour))
		if got := svc.Status.BillingTotals.DroppedSegments; got != 9 {
			t.Fatalf("DroppedSegments = %d, want 9", got)
		}
		want := segmentSeconds(all, 9)
		if got := svc.Status.BillingTotals.ReplicaSeconds; got != want {
			t.Fatalf("ReplicaSeconds = %d, want %d", got, want)
		}
	})
}
