package sqlflux

import "sync/atomic"

// Stats is a point-in-time snapshot of lock-free router telemetry counters.
type Stats struct {
	// MasterQueries is the total number of statements dispatched to Master nodes.
	MasterQueries uint64

	// SlaveQueries is the total number of statements dispatched to Slave nodes.
	SlaveQueries uint64

	// FailoverEvents is the total number of leader failover transitions detected.
	FailoverEvents uint64

	// LagEvictions is the total number of times a Slave was excluded due to MaxReplicationLag.
	LagEvictions uint64

	// SplitBrainErrors is the total number of writes blocked due to Split-Brain detection.
	SplitBrainErrors uint64

	// CircuitBreakerTrips is the total number of times a node entered passive cooldown.
	CircuitBreakerTrips uint64
}

// Hooks defines optional callbacks invoked on topology and reliability events.
// Implementations should be fast and non-blocking so health checks are not delayed.
// Node identifiers passed to hooks are always credential-redacted safe labels.
type Hooks struct {
	// OnRoleChange is invoked whenever a node's observed role transitions.
	OnRoleChange func(shard int, node string, oldRole, newRole NodeRole)

	// OnFailover is invoked when a shard elects or discovers a new Master node.
	OnFailover func(shard int, newMaster string)

	// OnSplitBrain is invoked when two or more nodes simultaneously report RoleMaster.
	OnSplitBrain func(shard int, masters []string)

	// OnHealthError is invoked when a background health check, lag probe, reactive
	// rediscovery, or user hook panic encounters an error.
	OnHealthError func(shard int, err error)
}

// atomicMetrics stores control-plane telemetry counters. Active and retired
// hot-path Master/Slave query counters live in cache-line-padded topology.NodeCounters
// inside the atomic sharding.Set snapshot so Stats() is strictly monotonic.
type atomicMetrics struct {
	failoverEvents      atomic.Uint64
	lagEvictions        atomic.Uint64
	splitBrainErrors    atomic.Uint64
	circuitBreakerTrips atomic.Uint64
}

func (m *atomicMetrics) snapshot(masterTotal, slaveTotal uint64) Stats {
	return Stats{
		MasterQueries:       masterTotal,
		SlaveQueries:        slaveTotal,
		FailoverEvents:      m.failoverEvents.Load(),
		LagEvictions:        m.lagEvictions.Load(),
		SplitBrainErrors:    m.splitBrainErrors.Load(),
		CircuitBreakerTrips: m.circuitBreakerTrips.Load(),
	}
}
