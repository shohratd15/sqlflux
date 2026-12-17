package sharding

import (
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/shohratd15/sqlflux/internal/topology"
)

// ErrOutOfRange is returned when a shard index is outside [0, Len()).
var ErrOutOfRange = errors.New("sharding: shard index out of range")

// Strategy selects how shard keys map to clusters.
type Strategy int

const (
	// StrategyModulo maps keys via fnv64a(key) % numShards.
	StrategyModulo Strategy = iota

	// StrategyConsistentHash maps keys onto a virtual-node hash ring keyed by
	// each shard's stable ShardID.
	StrategyConsistentHash
)

const consistentHashVirtualNodes = 128

type ringEntry struct {
	hash    uint64
	shardID int
	idx     int
}

// Set is an immutable shard routing table stored behind atomic.Pointer[Set]
// so hot-path lookups are 100% lock-free and UpdateShards swaps atomically.
type Set struct {
	clusters []*topology.Cluster
	strategy Strategy
	ring     []ringEntry
	retired  []*topology.NodeCounters
}

// NewSet builds an immutable routing Set for clusters using strategy.
func NewSet(clusters []*topology.Cluster, strategy Strategy) *Set {
	return NewSetWithRetired(clusters, strategy, nil)
}

// NewSetWithRetired builds an immutable routing Set carrying archived NodeCounters
// from nodes removed in earlier UpdateShards reloads so Stats() reads a single
// atomic snapshot with zero double-counting and zero lost in-flight increments.
func NewSetWithRetired(clusters []*topology.Cluster, strategy Strategy, retired []*topology.NodeCounters) *Set {
	copied := make([]*topology.Cluster, len(clusters))
	copy(copied, clusters)

	var retiredCopy []*topology.NodeCounters
	if len(retired) > 0 {
		retiredCopy = make([]*topology.NodeCounters, len(retired))
		copy(retiredCopy, retired)
	}

	s := &Set{
		clusters: copied,
		strategy: strategy,
		retired:  retiredCopy,
	}

	if strategy == StrategyConsistentHash && len(copied) > 1 {
		ring := make([]ringEntry, 0, len(copied)*consistentHashVirtualNodes)
		for idx, c := range copied {
			id := c.ShardID()
			prefix := "shard-" + strconv.Itoa(id) + "#"
			for v := range consistentHashVirtualNodes {
				ring = append(ring, ringEntry{
					hash:    Hash64(prefix + strconv.Itoa(v)),
					shardID: id,
					idx:     idx,
				})
			}
		}
		slices.SortFunc(ring, func(a, b ringEntry) int {
			if a.hash < b.hash {
				return -1
			}
			if a.hash > b.hash {
				return 1
			}
			if a.shardID < b.shardID {
				return -1
			}
			if a.shardID > b.shardID {
				return 1
			}
			return 0
		})
		s.ring = ring
	}

	return s
}

// Len returns the number of shards in the set.
func (s *Set) Len() int {
	if s == nil {
		return 0
	}
	return len(s.clusters)
}

// Clusters returns the read-only slice of shard clusters.
func (s *Set) Clusters() []*topology.Cluster {
	if s == nil {
		return nil
	}
	return s.clusters
}

// RetiredCounters returns the read-only slice of archived NodeCounters from
// nodes removed by previous UpdateShards operations.
func (s *Set) RetiredCounters() []*topology.NodeCounters {
	if s == nil {
		return nil
	}
	return s.retired
}

// RouteKey maps key to its target Cluster with zero allocations and zero locks.
func (s *Set) RouteKey(key string) *topology.Cluster {
	if s == nil || len(s.clusters) == 0 {
		return nil
	}
	n := len(s.clusters)
	if n == 1 {
		return s.clusters[0]
	}

	h := Hash64(key)
	if s.strategy == StrategyConsistentHash && len(s.ring) > 0 {
		lo, hi := 0, len(s.ring)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if s.ring[mid].hash < h {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo == len(s.ring) {
			lo = 0
		}
		return s.clusters[s.ring[lo].idx]
	}

	return s.clusters[h%uint64(n)]
}

// RouteIndex returns the cluster at idx or ErrOutOfRange.
func (s *Set) RouteIndex(idx int) (*topology.Cluster, error) {
	if s == nil || idx < 0 || idx >= len(s.clusters) {
		return nil, fmt.Errorf("%w: %d (shard count: %d)", ErrOutOfRange, idx, s.Len())
	}
	return s.clusters[idx], nil
}

// Hash64 computes FNV-1a 64-bit directly over a string without allocating
// a []byte copy, followed by a Murmur3 fmix64 finalizer so sequential keys
// (e.g. "tenant-1", "tenant-2") achieve full 64-bit avalanche on hash rings.
func Hash64(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := range len(s) {
		h ^= uint64(s[i])
		h *= prime64
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}
