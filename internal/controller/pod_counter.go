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
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// PodCounter maintains an O(1) in-memory count of billable Pods per InferenceService
// updated incrementally from Pod informer events, eliminating hot-path APIReader.List calls.
type PodCounter struct {
	mu     sync.RWMutex
	byPod  map[types.NamespacedName]podBillingEntry
	bySvc  map[types.NamespacedName]int32
	synced bool
}

type podBillingEntry struct {
	svc     types.NamespacedName
	counted bool
}

// NewPodCounter creates an empty PodCounter.
func NewPodCounter() *PodCounter {
	return &PodCounter{
		byPod: make(map[types.NamespacedName]podBillingEntry),
		bySvc: make(map[types.NamespacedName]int32),
	}
}

// MarkSynced signals that initial informer sync completed so Count can serve hits directly.
func (c *PodCounter) MarkSynced() {
	c.mu.Lock()
	c.synced = true
	c.mu.Unlock()
}

// Observe updates the counter for a Pod add or update event.
func (c *PodCounter) Observe(pod *corev1.Pod) {
	if pod == nil {
		return
	}
	key := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}
	svcName := pod.Labels[v1.LabelService]
	shouldCount := svcName != "" &&
		inferpack.IsBillingRole(pod.Labels[v1.LabelRole]) &&
		(pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending)
	svcKey := types.NamespacedName{Namespace: pod.Namespace, Name: svcName}

	c.mu.Lock()
	defer c.mu.Unlock()
	prev, existed := c.byPod[key]
	if existed && prev.counted {
		c.decrementLocked(prev.svc)
	}
	if shouldCount {
		c.byPod[key] = podBillingEntry{svc: svcKey, counted: true}
		c.bySvc[svcKey]++
	} else {
		delete(c.byPod, key)
	}
}

// Delete removes a Pod from the counter on delete events.
func (c *PodCounter) Delete(pod *corev1.Pod) {
	if pod == nil {
		return
	}
	key := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}
	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, existed := c.byPod[key]; existed {
		if prev.counted {
			c.decrementLocked(prev.svc)
		}
		delete(c.byPod, key)
	}
}

func (c *PodCounter) decrementLocked(svcKey types.NamespacedName) {
	if n := c.bySvc[svcKey]; n <= 1 {
		delete(c.bySvc, svcKey)
	} else {
		c.bySvc[svcKey] = n - 1
	}
}

// Count returns the O(1) billable Pod count for svc. Returns (0, false) if not yet synced.
func (c *PodCounter) Count(namespace, serviceName string) (int32, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.synced {
		return 0, false
	}
	return c.bySvc[types.NamespacedName{Namespace: namespace, Name: serviceName}], true
}
