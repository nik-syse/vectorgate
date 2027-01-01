// Package shard implements virtual-node consistent hashing and lock-free collection alias hot-swapping
// for zero-downtime Milvus / Qdrant index rollouts.
package shard

import (
	"hash/fnv"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
)

type vnode struct {
	hash  uint32
	shard string
}

// ConsistentRing maps document IDs deterministically onto downstream vector shard partitions.
type ConsistentRing struct {
	mu       sync.RWMutex
	replicas int
	ring     []vnode
}

func NewConsistentRing(replicas int, initialShards ...string) *ConsistentRing {
	if replicas <= 0 {
		replicas = 64
	}
	r := &ConsistentRing{replicas: replicas}
	for _, s := range initialShards {
		r.AddShard(s)
	}
	return r
}

func (r *ConsistentRing) AddShard(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 0; i < r.replicas; i++ {
		h := hash32(name + "#" + strconv.Itoa(i))
		r.ring = append(r.ring, vnode{hash: h, shard: name})
	}
	slices.SortFunc(r.ring, func(a, b vnode) int {
		if a.hash < b.hash {
			return -1
		}
		if a.hash > b.hash {
			return 1
		}
		return 0
	})
}

func (r *ConsistentRing) Locate(docID string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.ring) == 0 {
		return "shard-0"
	}
	target := hash32(docID)
	idx, _ := slices.BinarySearchFunc(r.ring, target, func(v vnode, t uint32) int {
		if v.hash < t {
			return -1
		}
		if v.hash > t {
			return 1
		}
		return 0
	})
	if idx >= len(r.ring) {
		idx = 0
	}
	return r.ring[idx].shard
}

func hash32(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

// AliasRouter atomically swaps active vector collection targets (e.g., "compliance_v3_blue" ->
// "compliance_v4_green") with zero read/write downtime during schema or HNSW index migrations.
type AliasRouter struct {
	active atomic.Pointer[string]
	swaps  atomic.Uint64
}

func NewAliasRouter(initialCollection string) *AliasRouter {
	ar := &AliasRouter{}
	c := initialCollection
	ar.active.Store(&c)
	return ar
}

func (ar *AliasRouter) Current() string {
	ptr := ar.active.Load()
	if ptr == nil {
		return ""
	}
	return *ptr
}

func (ar *AliasRouter) Swap(nextCollection string) (previous string) {
	c := nextCollection
	old := ar.active.Swap(&c)
	ar.swaps.Add(1)
	if old == nil {
		return ""
	}
	return *old
}

func (ar *AliasRouter) SwapCount() uint64 {
	return ar.swaps.Load()
}
