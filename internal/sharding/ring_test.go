package sharding

import (
	"errors"
	"fmt"
	"testing"

	"github.com/shohratd15/sqlflux/internal/topology"
)

func makeClusters(ids ...int) []*topology.Cluster {
	out := make([]*topology.Cluster, len(ids))
	for i, id := range ids {
		out[i] = topology.NewCluster(topology.ClusterOptions{
			ShardID: id,
			Nodes:   []*topology.Node{{Label: fmt.Sprintf("shard-%d", id), InitialRole: topology.RoleMaster}},
		})
	}
	return out
}

func TestSetRouting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "single shard fast path",
			run: func(t *testing.T) {
				cs := makeClusters(0)
				s := NewSet(cs, StrategyModulo)
				if got := s.RouteKey("any-key"); got != cs[0] {
					t.Fatalf("RouteKey = %v, want %v", got, cs[0])
				}
			},
		},
		{
			name: "modulo distributes sequential keys across shards",
			run: func(t *testing.T) {
				s := NewSet(makeClusters(0, 1, 2), StrategyModulo)
				seen := make(map[int]int)
				for i := range 90 {
					c := s.RouteKey(fmt.Sprintf("tenant-%d", i))
					seen[c.ShardID()]++
				}
				if len(seen) != 3 {
					t.Fatalf("expected all 3 shards hit, got %v", seen)
				}
			},
		},
		{
			name: "consistent hash distributes keys and is invariant to shard slice order",
			run: func(t *testing.T) {
				s1 := NewSet(makeClusters(10, 20, 30), StrategyConsistentHash)
				s2 := NewSet(makeClusters(30, 10, 20), StrategyConsistentHash)

				seen := make(map[int]int)
				for i := range 90 {
					k := fmt.Sprintf("tenant-%d", i)
					id1 := s1.RouteKey(k).ShardID()
					id2 := s2.RouteKey(k).ShardID()
					if id1 != id2 {
						t.Fatalf("key %q moved after shard reorder: %d -> %d", k, id1, id2)
					}
					seen[id1]++
				}
				if len(seen) != 3 {
					t.Fatalf("expected all 3 shards hit, got %v", seen)
				}
			},
		},
		{
			name: "RouteIndex enforces bounds",
			run: func(t *testing.T) {
				s := NewSet(makeClusters(0, 1), StrategyModulo)
				if _, err := s.RouteIndex(-1); !errors.Is(err, ErrOutOfRange) {
					t.Fatalf("RouteIndex(-1) = %v, want ErrOutOfRange", err)
				}
				if _, err := s.RouteIndex(2); !errors.Is(err, ErrOutOfRange) {
					t.Fatalf("RouteIndex(2) = %v, want ErrOutOfRange", err)
				}
				c, err := s.RouteIndex(1)
				if err != nil || c.ShardID() != 1 {
					t.Fatalf("RouteIndex(1) = (%v, %v), want shard 1", c, err)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}

func BenchmarkRouteKey(b *testing.B) {
	cases := []struct {
		name     string
		clusters []*topology.Cluster
		strategy Strategy
	}{
		{name: "single_shard_fast_path", clusters: makeClusters(0), strategy: StrategyModulo},
		{name: "modulo_8_shards", clusters: makeClusters(0, 1, 2, 3, 4, 5, 6, 7), strategy: StrategyModulo},
		{name: "consistent_hash_8_shards", clusters: makeClusters(0, 1, 2, 3, 4, 5, 6, 7), strategy: StrategyConsistentHash},
	}

	for _, tc := range cases {
		s := NewSet(tc.clusters, tc.strategy)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if s.RouteKey("tenant-42") == nil {
						b.Fatal("nil cluster")
					}
				}
			})
		})
	}
}
