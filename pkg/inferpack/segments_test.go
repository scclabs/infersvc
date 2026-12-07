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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

var segmentsBase = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

// closedSegments builds n one-hour segments with distinct replica counts and
// returns the replica-seconds they represent individually.
func closedSegments(n int) ([]v1.BillingSegment, []int64) {
	segs := make([]v1.BillingSegment, n)
	seconds := make([]int64, n)
	for i := range segs {
		start := metav1.NewTime(segmentsBase.Add(time.Duration(i) * time.Hour))
		end := metav1.NewTime(segmentsBase.Add(time.Duration(i+1) * time.Hour))
		replicas := int32(i%5 + 1)
		segs[i] = v1.BillingSegment{
			ReplicaCount:        replicas,
			PricePerReplicaHour: "1.00",
			StartTime:           start,
			EndTime:             &end,
		}
		seconds[i] = int64(time.Hour/time.Second) * int64(replicas)
	}
	return segs, seconds
}

func sumSeconds(seconds []int64, upto int) int64 {
	var total int64
	for i := range upto {
		total += seconds[i]
	}
	return total
}

// Issue #66: truncating the ledger to 64 segments must not silently lose the
// oldest money. The dropped window is reported so the controller can keep a
// running total in status.billingTotals.
func TestSyncBillingSegmentsDropsOldestAndReportsTotals(t *testing.T) {
	segs, seconds := closedSegments(70)
	now := metav1.NewTime(segmentsBase.Add(70 * time.Hour))

	got, totals := SyncBillingSegments(segs, 0, "1.00", now)

	if len(got) != maxBillingSegments {
		t.Fatalf("kept %d segments, want %d", len(got), maxBillingSegments)
	}
	if !got[0].StartTime.Equal(&segs[6].StartTime) {
		t.Fatalf("kept window starts at %v, want the 7th segment %v", got[0].StartTime, segs[6].StartTime)
	}
	if !got[len(got)-1].StartTime.Equal(&segs[69].StartTime) {
		t.Fatalf("kept window ends at %v, want the last segment %v", got[len(got)-1].StartTime, segs[69].StartTime)
	}
	if totals.DroppedSegments != 6 {
		t.Errorf("DroppedSegments = %d, want 6", totals.DroppedSegments)
	}
	if want := sumSeconds(seconds, 6); totals.ReplicaSeconds != want {
		t.Errorf("ReplicaSeconds = %d, want %d", totals.ReplicaSeconds, want)
	}
}

func TestSyncBillingSegmentsTotalsAreIdempotent(t *testing.T) {
	segs, _ := closedSegments(70)
	now := metav1.NewTime(segmentsBase.Add(70 * time.Hour))

	first, firstTotals := SyncBillingSegments(segs, 0, "1.00", now)
	if firstTotals.DroppedSegments == 0 {
		t.Fatalf("expected the first call to drop segments, got %+v", firstTotals)
	}

	second, secondTotals := SyncBillingSegments(first, 0, "1.00", now)
	if len(second) != len(first) {
		t.Fatalf("second call changed the window: %d -> %d", len(first), len(second))
	}
	if secondTotals.DroppedSegments != 0 || secondTotals.ReplicaSeconds != 0 {
		t.Errorf("second call must report nothing dropped, got %+v", secondTotals)
	}
}

func TestSyncBillingSegmentsExactlyAtCapacityKeepsEverything(t *testing.T) {
	segs, _ := closedSegments(maxBillingSegments)
	now := metav1.NewTime(segmentsBase.Add(64 * time.Hour))

	got, totals := SyncBillingSegments(segs, 0, "1.00", now)

	if len(got) != maxBillingSegments {
		t.Fatalf("kept %d segments, want %d", len(got), maxBillingSegments)
	}
	if totals.DroppedSegments != 0 || totals.ReplicaSeconds != 0 {
		t.Errorf("a full-but-fitting ledger must not report drops, got %+v", totals)
	}
}

func TestSyncBillingSegmentsAppendDropsOneAndReportsIt(t *testing.T) {
	segs, seconds := closedSegments(maxBillingSegments)
	now := metav1.NewTime(segmentsBase.Add(64 * time.Hour))

	got, totals := SyncBillingSegments(segs, 3, "2.00", now)

	if len(got) != maxBillingSegments {
		t.Fatalf("kept %d segments, want %d", len(got), maxBillingSegments)
	}
	last := got[len(got)-1]
	if last.ReplicaCount != 3 || last.EndTime != nil {
		t.Fatalf("expected a new open segment for 3 replicas, got %+v", last)
	}
	if totals.DroppedSegments != 1 || totals.ReplicaSeconds != seconds[0] {
		t.Errorf("totals = %+v, want one dropped segment worth %d replica-seconds", totals, seconds[0])
	}
}

// An active segment has no end time, so it cannot be converted into
// replica-seconds. Trimming must never drop it, even if the ledger arrived
// with an open segment in an unexpected position.
func TestTrimSegmentsNeverDropsOpenSegment(t *testing.T) {
	segs, seconds := closedSegments(70)
	segs[3].EndTime = nil

	got, totals := trimSegments(segs)

	var openKept bool
	for _, seg := range got {
		if seg.EndTime == nil && seg.StartTime.Equal(&segs[3].StartTime) {
			openKept = true
		}
	}
	if !openKept {
		t.Fatal("open segment was dropped by trimming")
	}
	if totals.DroppedSegments != 3 {
		t.Errorf("DroppedSegments = %d, want 3 (only the closed prefix)", totals.DroppedSegments)
	}
	if want := sumSeconds(seconds, 3); totals.ReplicaSeconds != want {
		t.Errorf("ReplicaSeconds = %d, want %d", totals.ReplicaSeconds, want)
	}
}

func TestBillingTotalsClampsNegativeClockSkew(t *testing.T) {
	start := metav1.NewTime(segmentsBase.Add(time.Hour))
	end := metav1.NewTime(segmentsBase) // end before start (clock skew)
	totals := billingTotalsOf([]v1.BillingSegment{{
		StartTime:    start,
		EndTime:      &end,
		ReplicaCount: 4,
	}})
	if totals.ReplicaSeconds != 0 {
		t.Fatalf("expected negative duration clamped to 0, got %d", totals.ReplicaSeconds)
	}
}
