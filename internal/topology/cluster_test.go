package topology

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestBreaker(t *testing.T) {
	t.Parallel()

	baseNow := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC).UnixNano()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "trips once on threshold and does not double-count during cooldown",
			run: func(t *testing.T) {
				b := NewBreaker(3, 5*time.Second)
				trips := 0
				for range 10 {
					if b.RecordFailure(baseNow) {
						trips++
					}
				}
				if trips != 1 {
					t.Fatalf("10 consecutive failures at same timestamp reported %d trips, want 1", trips)
				}
				if b.IsAvailable(baseNow + int64(time.Second)) {
					t.Fatalf("expected breaker unavailable during cooldown")
				}
				if !b.IsAvailable(baseNow + int64(5*time.Second)) {
					t.Fatalf("expected breaker available after cooldown expires")
				}
				// Re-trip after cooldown expires counts as a second distinct trip.
				if !b.RecordFailure(baseNow + int64(6*time.Second)) {
					t.Fatalf("expected failure after cooldown expiry to report a new trip")
				}
			},
		},
		{
			name: "disabled when threshold is zero or cooldown is non-positive",
			run: func(t *testing.T) {
				for _, b := range []*Breaker{
					NewBreaker(0, 5*time.Second),
					NewBreaker(3, 0),
					nil,
				} {
					for range 5 {
						if b.RecordFailure(baseNow) {
							t.Fatalf("disabled/nil breaker should never trip")
						}
					}
					if !b.IsAvailable(baseNow) {
						t.Fatalf("disabled/nil breaker should always be available")
					}
				}
			},
		},
		{
			name: "stale RecordSuccessSince does not clear newly tripped cooldown",
			run: func(t *testing.T) {
				b := NewBreaker(2, 5*time.Second)
				startedBefore := baseNow - int64(time.Second)

				b.RecordFailure(baseNow)
				if !b.RecordFailure(baseNow) {
					t.Fatalf("expected trip on 2nd failure")
				}

				// Slow query that started before the trip finishes now: must be ignored.
				b.RecordSuccessSince(startedBefore)
				if b.IsAvailable(baseNow + int64(time.Second)) {
					t.Fatalf("stale pre-trip success must not clear cooldown")
				}

				// Fresh query started at/after trip clears cooldown.
				b.RecordSuccessSince(baseNow + int64(time.Millisecond))
				if !b.IsAvailable(baseNow + int64(time.Second)) {
					t.Fatalf("fresh post-trip success should clear cooldown")
				}
				if b.ConsecutiveFailures() != 0 {
					t.Fatalf("expected 0 consecutive failures after fresh success")
				}
			},
		},
		{
			name: "Reset clears failures and cooldown unconditionally",
			run: func(t *testing.T) {
				b := NewBreaker(1, 5*time.Second)
				b.RecordFailure(baseNow)
				b.Reset()
				if !b.IsAvailable(baseNow) || b.ConsecutiveFailures() != 0 {
					t.Fatalf("expected breaker fully cleared after Reset")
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

type negativeBalancer struct{}

func (negativeBalancer) Next(int) int { return -1 }

func TestClusterSelection(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC).UnixNano()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "single-node serves reads even when ReadFromMasterIfNoSlaves is false",
			run: func(t *testing.T) {
				n1 := &Node{Label: "only", Breaker: NewBreaker(3, time.Second)}
				c := NewCluster(ClusterOptions{
					ShardID:                  0,
					Nodes:                    []*Node{n1},
					ReadFromMasterIfNoSlaves: false,
				})

				m, err := c.PickMaster()
				if err != nil || m != n1 {
					t.Fatalf("PickMaster() = (%v, %v), want %v", m, err, n1)
				}
				s, err := c.PickSlave(now)
				if err != nil || s != n1 {
					t.Fatalf("PickSlave() on single-node with fallback=false = (%v, %v), want %v", s, err, n1)
				}
				if _, err := c.PickSlaveExcluding(now, n1); !errors.Is(err, ErrNoAvailableNodes) {
					t.Fatalf("PickSlaveExcluding(only) = %v, want ErrNoAvailableNodes", err)
				}
			},
		},
		{
			name: "weighted RoundRobin with GCD reduction and IncludeMasterInReads",
			run: func(t *testing.T) {
				master := &Node{Label: "master", InitialRole: RoleMaster, Weight: 10, Breaker: NewBreaker(3, time.Second)}
				s1 := &Node{Label: "s1", InitialRole: RoleSlave, Weight: 30, Breaker: NewBreaker(3, time.Second)}
				s2 := &Node{Label: "s2", InitialRole: RoleSlave, Weight: 10, Breaker: NewBreaker(3, time.Second)}

				c := NewCluster(ClusterOptions{
					Nodes:                    []*Node{master, s1, s2},
					Balancer:                 NewRoundRobin(),
					ReadFromMasterIfNoSlaves: true,
					IncludeMasterInReads:     true,
				})

				// GCD(30, 10, 10) = 10 -> slice length should be 3 + 1 + 1 = 5 (not 50).
				if gotLen := len(c.Snapshot().Slaves); gotLen != 5 {
					t.Fatalf("expected GCD-reduced Slaves slice len 5, got %d", gotLen)
				}

				counts := make(map[string]int)
				for range 500 {
					n, err := c.PickSlave(now)
					if err != nil {
						t.Fatalf("PickSlave failed: %v", err)
					}
					counts[n.Label]++
				}
				if counts["s1"] != 300 || counts["s2"] != 100 || counts["master"] != 100 {
					t.Fatalf("unexpected weighted distribution: %v", counts)
				}
			},
		},
		{
			name: "circuit breaker bypass and fallback to master",
			run: func(t *testing.T) {
				master := &Node{Label: "master", InitialRole: RoleMaster, Breaker: NewBreaker(2, 5*time.Second)}
				s1 := &Node{Label: "s1", InitialRole: RoleSlave, Breaker: NewBreaker(2, 5*time.Second)}
				s2 := &Node{Label: "s2", InitialRole: RoleSlave, Breaker: NewBreaker(2, 5*time.Second)}

				c := NewCluster(ClusterOptions{
					Nodes:                    []*Node{master, s1, s2},
					Balancer:                 NewRoundRobin(),
					ReadFromMasterIfNoSlaves: true,
				})

				// Trip s1 -> all reads route to s2.
				s1.Breaker.RecordFailure(now)
				s1.Breaker.RecordFailure(now)
				for range 5 {
					got, err := c.PickSlave(now)
					if err != nil || got != s2 {
						t.Fatalf("expected s2 when s1 tripped, got (%v, %v)", got, err)
					}
				}

				// Trip s2 -> fallback to master.
				s2.Breaker.RecordFailure(now)
				s2.Breaker.RecordFailure(now)
				got, err := c.PickSlave(now)
				if err != nil || got != master {
					t.Fatalf("expected master fallback, got (%v, %v)", got, err)
				}
			},
		},
		{
			name: "PickSlaveExcluding picks healthy alternate slave or falls back to master",
			run: func(t *testing.T) {
				master := &Node{Label: "master", InitialRole: RoleMaster, Breaker: NewBreaker(2, 5*time.Second)}
				s1 := &Node{Label: "s1", InitialRole: RoleSlave, Breaker: NewBreaker(2, 5*time.Second)}
				s2 := &Node{Label: "s2", InitialRole: RoleSlave, Breaker: NewBreaker(2, 5*time.Second)}

				c := NewCluster(ClusterOptions{
					Nodes:                    []*Node{master, s1, s2},
					Balancer:                 NewRoundRobin(),
					ReadFromMasterIfNoSlaves: true,
				})

				got, err := c.PickSlaveExcluding(now, s1)
				if err != nil || got != s2 {
					t.Fatalf("PickSlaveExcluding(s1) = (%v, %v), want s2", got, err)
				}

				// If s2 is tripped too, PickSlaveExcluding(s1) falls back to master.
				s2.Breaker.RecordFailure(now)
				s2.Breaker.RecordFailure(now)
				got, err = c.PickSlaveExcluding(now, s1)
				if err != nil || got != master {
					t.Fatalf("PickSlaveExcluding(s1) fallback = (%v, %v), want master", got, err)
				}
			},
		},
		{
			name: "split-brain blocks writes while slave reads continue",
			run: func(t *testing.T) {
				m1 := &Node{Label: "m1", InitialRole: RoleMaster, Breaker: NewBreaker(3, time.Second)}
				m2 := &Node{Label: "m2", InitialRole: RoleMaster, Breaker: NewBreaker(3, time.Second)}
				s1 := &Node{Label: "s1", InitialRole: RoleSlave, Breaker: NewBreaker(3, time.Second)}

				c := NewCluster(ClusterOptions{
					Nodes:                    []*Node{m1, m2, s1},
					ReadFromMasterIfNoSlaves: true,
				})

				if _, err := c.PickMaster(); !errors.Is(err, ErrSplitBrain) {
					t.Fatalf("expected ErrSplitBrain, got %v", err)
				}
				got, err := c.PickSlave(now)
				if err != nil || got != s1 {
					t.Fatalf("expected slave read s1 during split-brain, got (%v, %v)", got, err)
				}

				// Resolving split-brain restores Master writes immediately.
				c.Publish(m1, []*Node{m2, s1}, false)
				gotMaster, err := c.PickMaster()
				if err != nil || gotMaster != m1 {
					t.Fatalf("expected m1 after split-brain resolved, got (%v, %v)", gotMaster, err)
				}
			},
		},
		{
			name: "previous Topology snapshot remains immutable after new Publish",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleMaster}
				s1 := &Node{Label: "s1", InitialRole: RoleSlave}
				s2 := &Node{Label: "s2", InitialRole: RoleSlave}

				c := NewCluster(ClusterOptions{Nodes: []*Node{m, s1, s2}})
				oldSnap := c.Snapshot()
				if len(oldSnap.Slaves) != 2 || oldSnap.Slaves[0] != s1 || oldSnap.Slaves[1] != s2 {
					t.Fatalf("unexpected initial snapshot: %+v", oldSnap)
				}

				c.Publish(s1, []*Node{m}, false)
				newSnap := c.Snapshot()

				if oldSnap.Master != m || len(oldSnap.Slaves) != 2 || oldSnap.Slaves[0] != s1 {
					t.Fatalf("old snapshot was mutated after Publish")
				}
				if newSnap.Master != s1 || len(newSnap.Slaves) != 1 || newSnap.Slaves[0] != m {
					t.Fatalf("unexpected new snapshot: %+v", newSnap)
				}
			},
		},
		{
			name: "NewCluster does not mutate Weight or overwrite already-discovered runtime role",
			run: func(t *testing.T) {
				n := &Node{Label: "reused", InitialRole: RoleSlave, Weight: 0}
				n.SetRole(RoleMaster) // Simulate runtime promotion before UpdateShards reuse.

				c := NewCluster(ClusterOptions{
					Nodes: []*Node{n, {Label: "other", InitialRole: RoleSlave}},
				})
				if n.Weight != 0 {
					t.Fatalf("NewCluster must not mutate Node.Weight, got %d", n.Weight)
				}
				if n.Role() != RoleMaster {
					t.Fatalf("NewCluster overwrote runtime role, got %v", n.Role())
				}
				got, err := c.PickMaster()
				if err != nil || got != n {
					t.Fatalf("expected reused promoted node as Master, got (%v, %v)", got, err)
				}
			},
		},
		{
			name: "negative Balancer.Next does not panic and picks a valid slave",
			run: func(t *testing.T) {
				m := &Node{Label: "m", InitialRole: RoleMaster}
				s1 := &Node{Label: "s1", InitialRole: RoleSlave}
				s2 := &Node{Label: "s2", InitialRole: RoleSlave}

				c := NewCluster(ClusterOptions{
					Nodes:    []*Node{m, s1, s2},
					Balancer: negativeBalancer{},
				})
				got, err := c.PickSlave(now)
				if err != nil || (got != s1 && got != s2) {
					t.Fatalf("PickSlave with negative balancer = (%v, %v), want s1 or s2", got, err)
				}
			},
		},
		{
			name: "per-node Master/Slave query counters increment accurately",
			run: func(t *testing.T) {
				n := &Node{Label: "n", Counters: NewNodeCounters()}
				n.IncMasterQueries()
				n.IncMasterQueries()
				n.IncSlaveQueries()
				if n.MasterQueries() != 2 || n.SlaveQueries() != 1 {
					t.Fatalf("got master=%d slave=%d, want 2, 1", n.MasterQueries(), n.SlaveQueries())
				}
			},
		},
		{
			name: "MultiPrimary ignores IncludeMasterInReads duplication and balances fallback when all breakers tripped",
			run: func(t *testing.T) {
				p1 := &Node{Label: "p1", Breaker: NewBreaker(1, 5*time.Second)}
				p2 := &Node{Label: "p2", Breaker: NewBreaker(1, 5*time.Second)}
				p3 := &Node{Label: "p3", Breaker: NewBreaker(1, 5*time.Second)}

				c := NewCluster(ClusterOptions{
					Nodes:                    []*Node{p1, p2, p3},
					Balancer:                 NewRoundRobin(),
					MultiPrimary:             true,
					IncludeMasterInReads:     true,
					ReadFromMasterIfNoSlaves: true,
				})

				// Must not duplicate p1 into Slaves even when IncludeMasterInReads is true.
				if gotLen := len(c.Snapshot().Slaves); gotLen != 3 {
					t.Fatalf("MultiPrimary Slaves len = %d, want 3 (no duplicate peer 0)", gotLen)
				}

				// Trip all 3 breakers -> excluding p1 must still pick p2 or p3 (not ErrNoMaster).
				p1.Breaker.RecordFailure(now)
				p2.Breaker.RecordFailure(now)
				p3.Breaker.RecordFailure(now)

				got, err := c.PickMasterExcluding(now, p1)
				if err != nil || got == p1 || got == nil {
					t.Fatalf("MultiPrimary PickMasterExcluding(p1) with all tripped = (%v, %v), want p2 or p3", got, err)
				}
				gotRead, err := c.PickSlaveExcluding(now, p1)
				if err != nil || gotRead == p1 || gotRead == nil {
					t.Fatalf("MultiPrimary PickSlaveExcluding(p1) with all tripped = (%v, %v), want p2 or p3", gotRead, err)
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

func TestClusterConcurrentHotPathAndPublishRace(t *testing.T) {
	t.Parallel()

	balancers := []struct {
		name string
		bal  Balancer
	}{
		{name: "round_robin", bal: NewRoundRobin()},
		{name: "random", bal: NewRandom()},
	}

	for _, tc := range balancers {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			m1 := &Node{Label: "m1", InitialRole: RoleMaster, Breaker: NewBreaker(3, time.Second)}
			s1 := &Node{Label: "s1", InitialRole: RoleSlave, Weight: 2, Breaker: NewBreaker(3, time.Second)}
			s2 := &Node{Label: "s2", InitialRole: RoleSlave, Weight: 1, Breaker: NewBreaker(3, time.Second)}

			c := NewCluster(ClusterOptions{
				Nodes:                    []*Node{m1, s1, s2},
				Balancer:                 tc.bal,
				ReadFromMasterIfNoSlaves: true,
			})

			var wg sync.WaitGroup
			stop := make(chan struct{})

			for range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					now := time.Now().UnixNano()
					for {
						select {
						case <-stop:
							return
						default:
							if _, err := c.PickMaster(); err != nil && !errors.Is(err, ErrNoMaster) {
								t.Errorf("unexpected PickMaster err: %v", err)
							}
							if _, err := c.PickSlave(now); err != nil && !errors.Is(err, ErrNoAvailableNodes) {
								t.Errorf("unexpected PickSlave err: %v", err)
							}
							if _, err := c.PickSlaveExcluding(now, s1); err != nil && !errors.Is(err, ErrNoAvailableNodes) {
								t.Errorf("unexpected PickSlaveExcluding err: %v", err)
							}
						}
					}
				}()
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range 200 {
					if i%2 == 0 {
						c.Publish(m1, []*Node{s1, s2}, false)
					} else {
						c.Publish(s1, []*Node{m1, s2}, false)
					}
				}
				close(stop)
			}()

			wg.Wait()
		})
	}
}

func BenchmarkPickSlave_RoundRobin(b *testing.B) {
	m := &Node{Label: "m", InitialRole: RoleMaster, Breaker: NewBreaker(3, time.Second)}
	s1 := &Node{Label: "s1", InitialRole: RoleSlave, Weight: 2, Breaker: NewBreaker(3, time.Second)}
	s2 := &Node{Label: "s2", InitialRole: RoleSlave, Weight: 1, Breaker: NewBreaker(3, time.Second)}
	c := NewCluster(ClusterOptions{
		Nodes:    []*Node{m, s1, s2},
		Balancer: NewRoundRobin(),
	})
	now := time.Now().UnixNano()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.PickSlave(now); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkPickSlave_Random(b *testing.B) {
	m := &Node{Label: "m", InitialRole: RoleMaster, Breaker: NewBreaker(3, time.Second)}
	s1 := &Node{Label: "s1", InitialRole: RoleSlave, Breaker: NewBreaker(3, time.Second)}
	s2 := &Node{Label: "s2", InitialRole: RoleSlave, Breaker: NewBreaker(3, time.Second)}
	c := NewCluster(ClusterOptions{
		Nodes:    []*Node{m, s1, s2},
		Balancer: NewRandom(),
	})
	now := time.Now().UnixNano()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.PickSlave(now); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkPickMaster(b *testing.B) {
	m := &Node{Label: "m", InitialRole: RoleMaster, Breaker: NewBreaker(3, time.Second)}
	c := NewCluster(ClusterOptions{Nodes: []*Node{m}})

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.PickMaster(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkBreaker_IsAvailable(b *testing.B) {
	br := NewBreaker(3, time.Second)
	now := time.Now().UnixNano()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if !br.IsAvailable(now) {
				b.Fatal("expected available")
			}
		}
	})
}
