package topology

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Detector probes a physical *sql.DB node for its current role and replication lag.
type Detector interface {
	DetectRole(ctx context.Context, db *sql.DB) (Role, error)
	ReplicationLag(ctx context.Context, db *sql.DB) (time.Duration, error)
}

// HealthHooks carries optional callbacks invoked by HealthChecker.
// Every hook invocation is guarded with recover() so user panics never terminate
// background health monitoring; panics and probe errors are reported to OnHealthError.
type HealthHooks struct {
	OnRoleChange    func(shard int, node string, oldRole, newRole Role)
	OnFailover      func(shard int, newMaster string)
	OnSplitBrain    func(shard int, masters []string)
	OnHealthError   func(shard int, err error)
	OnLagEviction   func()
	OnFailoverEvent func()
}

// DefaultHealthCheckFailureThreshold is the default number of consecutive failed
// health probes before a previously confirmed node is evicted from topology.
const DefaultHealthCheckFailureThreshold = 3

// HealthCheckerConfig configures a HealthChecker instance.
type HealthCheckerConfig struct {
	// BaseCtx is the router lifecycle context used for shared singleflight probes
	// so one caller's short request deadline can never cancel a cluster-wide probe.
	BaseCtx           context.Context
	Detector          Detector
	Interval          time.Duration
	Timeout           time.Duration
	FailureThreshold  int
	MaxReplicationLag time.Duration
	Hooks             HealthHooks
}

type probeCall struct {
	done chan struct{}
	err  error
}

const probeClosedBit int64 = 1 << 62

// HealthChecker performs periodic and on-demand reactive role/lag discovery across
// clusters, publishing immutable Topology snapshots via atomic.Pointer without
// blocking hot-path readers.
type HealthChecker struct {
	baseCtx           context.Context
	detector          Detector
	interval          time.Duration
	timeout           time.Duration
	failureThreshold  uint64
	maxReplicationLag time.Duration
	hooks             HealthHooks
	probeState        atomic.Int64 // low bits: active ProbeCluster goroutines; probeClosedBit: shutting down
	drained           chan struct{}
}

// NewHealthChecker constructs a HealthChecker from cfg.
func NewHealthChecker(cfg HealthCheckerConfig) *HealthChecker {
	baseCtx := cfg.BaseCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = time.Second
	}
	threshold := cfg.FailureThreshold
	if threshold <= 0 {
		threshold = DefaultHealthCheckFailureThreshold
	}
	return &HealthChecker{
		baseCtx:           baseCtx,
		detector:          cfg.Detector,
		interval:          cfg.Interval,
		timeout:           timeout,
		failureThreshold:  uint64(threshold),
		maxReplicationLag: cfg.MaxReplicationLag,
		hooks:             cfg.Hooks,
		drained:           make(chan struct{}),
	}
}

func (hc *HealthChecker) tryAcquireProbe() bool {
	for {
		v := hc.probeState.Load()
		if v&probeClosedBit != 0 {
			return false
		}
		if hc.probeState.CompareAndSwap(v, v+1) {
			return true
		}
	}
}

func (hc *HealthChecker) releaseProbe() {
	if hc.probeState.Add(-1) == probeClosedBit {
		close(hc.drained)
	}
}

// Shutdown prevents any new ProbeCluster singleflight goroutines from starting
// and blocks until all currently in-flight probe goroutines have exited.
// Safe to call multiple times.
func (hc *HealthChecker) Shutdown() {
	if hc == nil {
		return
	}
	for {
		v := hc.probeState.Load()
		if v&probeClosedBit != 0 {
			<-hc.drained
			return
		}
		if hc.probeState.CompareAndSwap(v, v|probeClosedBit) {
			if v == 0 {
				close(hc.drained)
			}
			<-hc.drained
			return
		}
	}
}

// Start launches the background health-checking goroutine if Interval > 0 and
// Detector != nil. The goroutine exits cleanly when ctx is canceled and signals wg.
func (hc *HealthChecker) Start(ctx context.Context, clustersFn func() []*Cluster, wg *sync.WaitGroup) {
	if hc == nil || hc.detector == nil || hc.interval <= 0 {
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(hc.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := hc.ProbeAll(ctx, clustersFn()); err != nil && ctx.Err() == nil {
					hc.reportHealthError(-1, err)
				}
			}
		}
	}()
}

// ProbeAll probes all clusters concurrently and returns joined errors for any
// shard in which zero healthy nodes were reachable.
func (hc *HealthChecker) ProbeAll(ctx context.Context, clusters []*Cluster) error {
	if hc == nil || hc.detector == nil || len(clusters) == 0 {
		return nil
	}
	errCh := make(chan error, len(clusters))
	var wg sync.WaitGroup
	for _, c := range clusters {
		wg.Add(1)
		go func(cluster *Cluster) {
			defer wg.Done()
			errCh <- hc.ProbeCluster(ctx, cluster)
		}(c)
	}
	wg.Wait()
	close(errCh)

	var errs []error
	for err := range errCh {
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ProbeCluster probes all nodes in cluster and publishes an updated immutable
// Topology snapshot. Concurrent calls for the same cluster coalesce onto a single
// in-flight probe (zero-dependency singleflight) to prevent probe storms.
//
// The shared probe always runs under hc.baseCtx (bounded per node by hc.timeout)
// so a single caller with a short deadline cannot cancel and poison discovery for
// other concurrent callers; each caller still respects its own ctx while waiting.
//
// Returns nil if at least one healthy node is reachable (partial availability),
// or ErrNoAvailableNodes if every node in the cluster is unreachable.
func (hc *HealthChecker) ProbeCluster(ctx context.Context, c *Cluster) error {
	if hc == nil || hc.detector == nil || c == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		if existing := c.activeProbe.Load(); existing != nil {
			select {
			case <-existing.done:
				return existing.err
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		if !hc.tryAcquireProbe() {
			if err := hc.baseCtx.Err(); err != nil {
				return err
			}
			return context.Canceled
		}

		call := &probeCall{done: make(chan struct{})}
		if c.activeProbe.CompareAndSwap(nil, call) {
			go func() {
				defer hc.releaseProbe()
				call.err = hc.probeClusterOnce(hc.baseCtx, c)
				c.activeProbe.CompareAndSwap(call, nil)
				close(call.done)
			}()
			select {
			case <-call.done:
				return call.err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		hc.releaseProbe()
	}
}

type nodeProbeResult struct {
	node      *Node
	role      Role
	reachable bool
	lagged    bool
	lagErr    error
}

func (hc *HealthChecker) probeClusterOnce(ctx context.Context, c *Cluster) error {
	nodes := c.Nodes()
	if len(nodes) == 0 {
		return ErrNoAvailableNodes
	}

	results := make([]nodeProbeResult, len(nodes))
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Add(1)
		go func(idx int, node *Node) {
			defer wg.Done()
			results[idx] = hc.probeNode(ctx, node, c.MultiPrimary())
		}(i, n)
	}
	wg.Wait()

	// Use LastKnownMaster so multi-tick failovers (m1 -> nil -> m2) still fire OnFailover.
	prevTopo := c.Snapshot()
	prevSplitBrain := prevTopo != nil && prevTopo.SplitBrain
	prevMaster := c.LastKnownMaster()
	shardID := c.ShardID()

	hasConfirmedMaster := false
	if !c.MultiPrimary() {
		for _, res := range results {
			if res.reachable && res.role == RoleMaster {
				hasConfirmedMaster = true
				break
			}
		}
	}

	reachableCount := 0
	retainedCount := 0
	var masters []*Node
	var healthySlaves []*Node

	for _, res := range results {
		if !res.reachable {
			failures := res.node.probeFailures.Add(1)
			prevRole := res.node.Role()

			// Retain last known role across transient probe failures below failureThreshold,
			// unless another live node is confirmed Master (prevents false Split-Brain on
			// hard primary crash + replica promotion). Unconfirmed startup nodes never retain.
			retain := res.node.probeConfirmed.Load() &&
				prevRole != RoleUnknown &&
				failures < hc.failureThreshold &&
				(c.MultiPrimary() || prevRole != RoleMaster || !hasConfirmedMaster)

			if retain {
				retainedCount++
				if res.node.lagEvicted.Load() {
					continue
				}
				if c.MultiPrimary() {
					healthySlaves = append(healthySlaves, res.node)
					continue
				}
				switch prevRole {
				case RoleMaster:
					masters = append(masters, res.node)
				case RoleSlave:
					healthySlaves = append(healthySlaves, res.node)
				}
				continue
			}

			res.node.probeConfirmed.Store(false)
			res.node.lagEvicted.Store(false)
			oldRole := res.node.SetRole(RoleUnknown)
			if oldRole != RoleUnknown && hc.hooks.OnRoleChange != nil {
				label := res.node.Label
				hc.safeHook(shardID, func() {
					hc.hooks.OnRoleChange(shardID, label, oldRole, RoleUnknown)
				})
			}
			continue
		}

		res.node.probeFailures.Store(0)
		res.node.probeConfirmed.Store(true)

		oldRole := res.node.SetRole(res.role)
		if oldRole != res.role && hc.hooks.OnRoleChange != nil {
			label := res.node.Label
			newRole := res.role
			hc.safeHook(shardID, func() {
				hc.hooks.OnRoleChange(shardID, label, oldRole, newRole)
			})
		}

		reachableCount++
		res.node.Breaker.Reset()

		if res.lagErr != nil {
			hc.reportHealthError(shardID, fmt.Errorf("node %s lag probe: %w", res.node.Label, res.lagErr))
		}
		if res.lagged {
			if !res.node.lagEvicted.Swap(true) && hc.hooks.OnLagEviction != nil {
				hc.safeHook(shardID, hc.hooks.OnLagEviction)
			}
			continue
		}
		res.node.lagEvicted.Store(false)

		if c.MultiPrimary() {
			healthySlaves = append(healthySlaves, res.node)
			continue
		}

		switch res.role {
		case RoleMaster:
			masters = append(masters, res.node)
		case RoleSlave:
			healthySlaves = append(healthySlaves, res.node)
		}
	}

	if c.MultiPrimary() {
		var firstPeer *Node
		if len(healthySlaves) > 0 {
			firstPeer = healthySlaves[0]
		}
		c.Publish(firstPeer, healthySlaves, false)
		if len(healthySlaves) == 0 {
			return ErrNoAvailableNodes
		}
		return nil
	}

	if len(masters) > 1 {
		c.Publish(nil, healthySlaves, true)
		if !prevSplitBrain && hc.hooks.OnSplitBrain != nil {
			labels := make([]string, len(masters))
			for i, m := range masters {
				labels[i] = m.Label
			}
			hc.safeHook(shardID, func() {
				hc.hooks.OnSplitBrain(shardID, labels)
			})
		}
		return nil
	}

	var newMaster *Node
	if len(masters) == 1 {
		newMaster = masters[0]
	}
	c.Publish(newMaster, healthySlaves, false)

	if newMaster != nil && prevMaster != nil && newMaster != prevMaster {
		if hc.hooks.OnFailoverEvent != nil {
			hc.safeHook(shardID, hc.hooks.OnFailoverEvent)
		}
		if hc.hooks.OnFailover != nil {
			label := newMaster.Label
			hc.safeHook(shardID, func() {
				hc.hooks.OnFailover(shardID, label)
			})
		}
	}

	if (reachableCount == 0 && retainedCount == 0) || (newMaster == nil && len(healthySlaves) == 0) {
		return ErrNoAvailableNodes
	}
	return nil
}

func (hc *HealthChecker) probeNode(ctx context.Context, node *Node, multiPrimary bool) nodeProbeResult {
	probeCtx, cancel := context.WithTimeout(ctx, hc.timeout)
	defer cancel()

	role, err := hc.detector.DetectRole(probeCtx, node.DB)
	if err != nil || role == RoleUnknown {
		return nodeProbeResult{node: node, role: RoleUnknown, reachable: false}
	}

	lagged := false
	var lagErr error
	if hc.maxReplicationLag > 0 && (role == RoleSlave || multiPrimary) {
		var lag time.Duration
		lag, lagErr = hc.detector.ReplicationLag(probeCtx, node.DB)
		// When strict MaxReplicationLag is configured, any lag-probe failure or
		// excess lag evicts the replica so unverified/stale nodes never serve reads.
		if lagErr != nil || lag > hc.maxReplicationLag {
			lagged = true
		}
	}

	return nodeProbeResult{
		node:      node,
		role:      role,
		reachable: true,
		lagged:    lagged,
		lagErr:    lagErr,
	}
}

func (hc *HealthChecker) reportHealthError(shard int, err error) {
	if err == nil || hc.hooks.OnHealthError == nil {
		return
	}
	defer func() {
		if recover() != nil {
			return
		}
	}()
	hc.hooks.OnHealthError(shard, err)
}

func (hc *HealthChecker) safeHook(shard int, fn func()) {
	defer func() {
		if rec := recover(); rec != nil {
			hc.reportHealthError(shard, fmt.Errorf("sqlflux: hook panic: %v", rec))
		}
	}()
	fn()
}
