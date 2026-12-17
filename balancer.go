package sqlflux

import (
	"github.com/shohratd15/sqlflux/internal/topology"
)

// Balancer selects a target index in [0, n) from n available nodes.
// Implementations must be lock-free and safe for concurrent use.
type Balancer interface {
	Next(n int) int
}

// RoundRobinBalancer returns a lock-free round-robin Balancer backed by atomic.Uint64.
func RoundRobinBalancer() Balancer {
	return topology.NewRoundRobin()
}

// RandomBalancer returns a lock-free random Balancer backed by math/rand/v2.
// Under heavy multi-core contention, RandomBalancer avoids shared atomic counter
// cache-line bouncing and is typically faster than RoundRobinBalancer.
func RandomBalancer() Balancer {
	return topology.NewRandom()
}
