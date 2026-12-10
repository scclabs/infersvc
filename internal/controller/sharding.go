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
	"hash/fnv"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// OwnsShard returns true if (namespace, name) hashes to shardID under totalShards.
// When totalShards <= 1, every object is owned by the single manager.
func OwnsShard(namespace, name string, shardID, totalShards int) bool {
	if totalShards <= 1 {
		return true
	}
	if shardID < 0 || shardID >= totalShards {
		return false
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte{'/'})
	_, _ = h.Write([]byte(name))
	return int(h.Sum32()%uint32(totalShards)) == shardID
}

// shardPredicate filters reconciled objects to a deterministic horizontal shard.
func shardPredicate(shardID, totalShards int) predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		if obj == nil {
			return false
		}
		return OwnsShard(obj.GetNamespace(), obj.GetName(), shardID, totalShards)
	})
}
