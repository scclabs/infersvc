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
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"sync"

	"k8s.io/apimachinery/pkg/types"
)

// FingerprintCache memoizes the last applied desired-state fingerprint per object UID
// so steady-state reconciles (triggered by status/pod events) skip redundant APIServer writes.
type FingerprintCache struct {
	mu      sync.RWMutex
	entries map[types.UID]string
}

// NewFingerprintCache constructs an empty FingerprintCache.
func NewFingerprintCache() *FingerprintCache {
	return &FingerprintCache{entries: make(map[types.UID]string)}
}

// Matches reports whether uid was already applied with fingerprint.
func (f *FingerprintCache) Matches(uid types.UID, fingerprint string) bool {
	if f == nil || uid == "" || fingerprint == "" {
		return false
	}
	f.mu.RLock()
	got, ok := f.entries[uid]
	f.mu.RUnlock()
	return ok && got == fingerprint
}

// Set records fingerprint as successfully applied for uid.
func (f *FingerprintCache) Set(uid types.UID, fingerprint string) {
	if f == nil || uid == "" {
		return
	}
	f.mu.Lock()
	f.entries[uid] = fingerprint
	f.mu.Unlock()
}

// Invalidate drops the cached fingerprint for uid (on error, deletion, or owned object drift).
func (f *FingerprintCache) Invalidate(uid types.UID) {
	if f == nil || uid == "" {
		return
	}
	f.mu.Lock()
	delete(f.entries, uid)
	f.mu.Unlock()
}

// computeDesiredFingerprint hashes all inputs that affect rendered child resources.
func computeDesiredFingerprint(
	generation int64,
	modelPVC, modelSubPath, modelDigest string,
	instanceType string,
	canaryReady int32,
	cronMin, cronMax int32,
	eppMode string,
) string {
	h := sha256.New()
	var buf [32]byte
	_, _ = h.Write(strconv.AppendInt(buf[:0], generation, 10))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(modelPVC))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(modelSubPath))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(modelDigest))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(instanceType))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write(strconv.AppendInt(buf[:0], int64(canaryReady), 10))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write(strconv.AppendInt(buf[:0], int64(cronMin), 10))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write(strconv.AppendInt(buf[:0], int64(cronMax), 10))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(eppMode))
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:8])
}
