package sqlflux

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shohratd15/sqlflux/internal/rowerr"
	"github.com/shohratd15/sqlflux/internal/sharding"
	"github.com/shohratd15/sqlflux/internal/sqlparse"
	"github.com/shohratd15/sqlflux/internal/topology"
)

// Compile-time guarantee that ShardStrategy and internal sharding.Strategy stay aligned.
const (
	_ uint8 = uint8(ShardStrategyModulo) - uint8(sharding.StrategyModulo)
	_ uint8 = uint8(sharding.StrategyModulo) - uint8(ShardStrategyModulo)
	_ uint8 = uint8(ShardStrategyConsistentHash) - uint8(sharding.StrategyConsistentHash)
	_ uint8 = uint8(sharding.StrategyConsistentHash) - uint8(ShardStrategyConsistentHash)
)

// Router is the direct lock-free SQL routing client managing one or more shards
// (each with 1 Master and 0..N Slaves, or N peers in MultiPrimary mode).
type Router struct {
	cfg        Config
	shards     atomic.Pointer[sharding.Set]
	health     *topology.HealthChecker
	metrics    atomicMetrics
	closed     atomic.Bool
	reloadMu   sync.Mutex // control-plane only: serializes UpdateShards & Close
	stopCtx    context.Context
	stopCancel context.CancelFunc
	wg         sync.WaitGroup
}

// ShardCount returns the current number of configured shards.
func (r *Router) ShardCount() int {
	return r.shards.Load().Len()
}

// Stats returns a point-in-time snapshot of all lock-free telemetry counters,
// aggregating active and retired per-node Master/Slave query counts from a
// single immutable shard-set snapshot so counters remain strictly monotonic.
func (r *Router) Stats() Stats {
	var masterTotal, slaveTotal uint64
	if ss := r.shards.Load(); ss != nil {
		for _, c := range ss.Clusters() {
			for _, n := range c.Nodes() {
				masterTotal += n.MasterQueries()
				slaveTotal += n.SlaveQueries()
			}
		}
		for _, rc := range ss.RetiredCounters() {
			masterTotal += rc.MasterQueries()
			slaveTotal += rc.SlaveQueries()
		}
	}
	return r.metrics.snapshot(masterTotal, slaveTotal)
}

// Shard returns a value-typed ShardClient targeting the shard mapped to key
// without heap allocation.
func (r *Router) Shard(key string) ShardClient {
	return ShardClient{
		router: r,
		hasKey: true,
		key:    key,
	}
}

// ShardIndex returns a value-typed ShardClient pinned to shard idx in [0, ShardCount()).
// Returns ErrShardOutOfRange if idx is invalid.
func (r *Router) ShardIndex(idx int) (ShardClient, error) {
	ss, err := r.activeShardSet()
	if err != nil {
		return ShardClient{}, err
	}
	if _, err := ss.RouteIndex(idx); err != nil {
		return ShardClient{}, mapShardErr(err)
	}
	return ShardClient{
		router: r,
		hasIdx: true,
		idx:    idx,
	}, nil
}

// ExecContext executes a write or DDL statement on the target shard's Master node.
// The shard is resolved from ctx (WithShardIndex > WithShard > Shard 0).
func (r *Router) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	c, _, err := r.resolveFromContext(ctx)
	if err != nil {
		return nil, err
	}
	return r.execOnCluster(ctx, c, query, args...)
}

// QueryContext executes a query, routing read-only SQL to a healthy Slave and
// writes, locking reads, modifying CTEs, or WithMaster contexts to Master.
func (r *Router) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	c, scope, err := r.resolveFromContext(ctx)
	if err != nil {
		return nil, err
	}
	return r.queryOnCluster(ctx, c, scope.forceMaster, query, args...)
}

// QueryRowContext executes a query expected to return at most one row.
// Any routing or closed error is deferred to the returned *sql.Row's Scan method.
// Note: because *sql.Row defers execution errors to Scan, direct *Router callers
// that require passive circuit-breaker feedback and transparent read/failover
// retries on single-row queries should use QueryContext (or OpenDB).
func (r *Router) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	c, scope, err := r.resolveFromContext(ctx)
	if err != nil {
		return rowerr.New(ctx, err)
	}
	return r.queryRowOnCluster(ctx, c, scope.forceMaster, query, args...)
}

// BeginTx starts a transaction on the target shard.
// Transactions run strictly on Master by default, when sql.LevelSerializable is
// requested, or when WithMaster(ctx) is set. Explicit read-only transactions
// (opts != nil && opts.ReadOnly && opts.Isolation != sql.LevelSerializable) route
// to a healthy Slave (enabling PostgreSQL RLS SET LOCAL reads on replicas).
func (r *Router) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	c, scope, err := r.resolveFromContext(ctx)
	if err != nil {
		return nil, err
	}
	return r.beginTxOnCluster(ctx, c, scope.forceMaster, opts)
}

// PingContext verifies connectivity to the target shard's primary (or fallback read node).
func (r *Router) PingContext(ctx context.Context) error {
	c, _, err := r.resolveFromContext(ctx)
	if err != nil {
		return err
	}
	return r.pingCluster(ctx, c)
}

// Close performs a parallel, context-bounded graceful shutdown:
//  1. Atomically marks the Router closed, rejecting new operations with ErrClosed.
//  2. Cancels background HealthChecker goroutines and awaits them via WaitGroup.
//  3. Synchronizes with any in-flight UpdateShards so no newly opened pools leak.
//  4. Concurrently closes all owned *sql.DB pools across all shards while respecting ctx.
//  5. Returns all close errors aggregated via errors.Join.
//
// Subsequent calls to Close are idempotent no-ops returning nil.
func (r *Router) Close(ctx context.Context) error {
	if !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	r.stopCancel()
	r.wg.Wait()
	r.health.Shutdown()

	// Wait for any in-flight UpdateShards to finish or abort before draining owned pools.
	r.reloadMu.Lock()
	ss := r.shards.Load()
	r.reloadMu.Unlock()

	var ownedPools []*sql.DB
	if ss != nil {
		seen := make(map[*sql.DB]struct{})
		for _, c := range ss.Clusters() {
			for _, n := range c.Nodes() {
				if !n.Owned || n.DB == nil {
					continue
				}
				if _, ok := seen[n.DB]; ok {
					continue
				}
				seen[n.DB] = struct{}{}
				ownedPools = append(ownedPools, n.DB)
			}
		}
	}

	return closePoolsParallel(ctx, ownedPools)
}

// ShardClient is a lightweight stack-allocated handle executing statements scoped
// to a specific shard key or shard index (0 heap allocations per call).
type ShardClient struct {
	router *Router
	key    string
	idx    int
	hasKey bool
	hasIdx bool
}

func (sc ShardClient) resolveCluster() (*topology.Cluster, error) {
	if sc.router == nil {
		return nil, ErrClosed
	}
	ss, err := sc.router.activeShardSet()
	if err != nil {
		return nil, err
	}
	if sc.hasIdx {
		c, idxErr := ss.RouteIndex(sc.idx)
		return c, mapShardErr(idxErr)
	}
	if sc.hasKey {
		return ss.RouteKey(sc.key), nil
	}
	return ss.Clusters()[0], nil
}

// ExecContext executes a write or DDL statement on this shard's Master node.
func (sc ShardClient) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	c, err := sc.resolveCluster()
	if err != nil {
		return nil, err
	}
	return sc.router.execOnCluster(ctx, c, query, args...)
}

// QueryContext executes a query on this shard using automatic read/write routing.
func (sc ShardClient) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	c, err := sc.resolveCluster()
	if err != nil {
		return nil, err
	}
	return sc.router.queryOnCluster(ctx, c, IsForceMaster(ctx), query, args...)
}

// QueryRowContext executes a single-row query on this shard.
// See Router.QueryRowContext for breaker and retry semantics on *sql.Row.
func (sc ShardClient) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	c, err := sc.resolveCluster()
	if err != nil {
		return rowerr.New(ctx, err)
	}
	return sc.router.queryRowOnCluster(ctx, c, IsForceMaster(ctx), query, args...)
}

// BeginTx starts a transaction on this shard.
func (sc ShardClient) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	c, err := sc.resolveCluster()
	if err != nil {
		return nil, err
	}
	return sc.router.beginTxOnCluster(ctx, c, IsForceMaster(ctx), opts)
}

// PingContext verifies connectivity to this shard.
func (sc ShardClient) PingContext(ctx context.Context) error {
	c, err := sc.resolveCluster()
	if err != nil {
		return err
	}
	return sc.router.pingCluster(ctx, c)
}

func (r *Router) activeShardSet() (*sharding.Set, error) {
	if r.closed.Load() {
		return nil, ErrClosed
	}
	ss := r.shards.Load()
	if ss == nil || ss.Len() == 0 {
		return nil, ErrNoAvailableNodes
	}
	return ss, nil
}

// resolveFromContext performs a single ctx.Value lookup to obtain both the target
// shard cluster and ForceMaster routing flag.
func (r *Router) resolveFromContext(ctx context.Context) (*topology.Cluster, routeScope, error) {
	ss, err := r.activeShardSet()
	if err != nil {
		return nil, routeScope{}, err
	}
	scope := routeScopeFromContext(ctx)
	if scope.hasIdx {
		c, idxErr := ss.RouteIndex(scope.idx)
		return c, scope, mapShardErr(idxErr)
	}
	if scope.hasKey {
		return ss.RouteKey(scope.key), scope, nil
	}
	return ss.Clusters()[0], scope, nil
}

func mapShardErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sharding.ErrOutOfRange) {
		return fmt.Errorf("%w: %v", ErrShardOutOfRange, err)
	}
	return err
}

// mapTopologyErr translates internal topology sentinel errors without side effects.
func mapTopologyErr(err error) error {
	switch {
	case errors.Is(err, topology.ErrSplitBrain):
		return ErrSplitBrain
	case errors.Is(err, topology.ErrNoMaster):
		return ErrNoMaster
	case errors.Is(err, topology.ErrNoAvailableNodes):
		return ErrNoAvailableNodes
	default:
		return err
	}
}

func (r *Router) pickMasterForWrite(c *topology.Cluster, nowNano int64, exclude *topology.Node) (*topology.Node, error) {
	node, err := c.PickMasterExcluding(nowNano, exclude)
	if err != nil {
		mapped := mapTopologyErr(err)
		if errors.Is(mapped, ErrSplitBrain) {
			r.metrics.splitBrainErrors.Add(1)
		}
		return nil, mapped
	}
	return node, nil
}

func recordNodeQueryMetric(node *topology.Node) {
	if node.Role() == topology.RoleMaster {
		node.IncMasterQueries()
	} else {
		node.IncSlaveQueries()
	}
}

func (r *Router) recordMasterOutcome(ctx context.Context, node *topology.Node, startedNano int64, err error) bool {
	if err == nil {
		node.Breaker.RecordSuccessSince(startedNano)
		return false
	}
	if !isInfraError(ctx, err) {
		return false
	}
	if node.Breaker.RecordFailure(time.Now().UnixNano()) {
		r.metrics.circuitBreakerTrips.Add(1)
	}
	return true
}

// recordReadOutcome records passive circuit-breaker state for read-path operations.
// Only transport failures trip a replica breaker; read-only rejections (SQLSTATE 25006)
// are logical errors on healthy replicas and must not evict them.
func (r *Router) recordReadOutcome(ctx context.Context, node *topology.Node, startedNano int64, err error) bool {
	if err == nil {
		node.Breaker.RecordSuccessSince(startedNano)
		return false
	}
	if !isTransportError(ctx, err) {
		return false
	}
	if node.Breaker.RecordFailure(time.Now().UnixNano()) {
		r.metrics.circuitBreakerTrips.Add(1)
	}
	return true
}

func runOnMaster[T any](r *Router, ctx context.Context, c *topology.Cluster, fn func(context.Context, *sql.DB) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	started := time.Now().UnixNano()
	node, err := r.pickMasterForWrite(c, started, nil)
	if err != nil {
		return zero, err
	}
	node.IncMasterQueries()
	res, err := fn(ctx, node.DB)
	r.recordMasterOutcome(ctx, node, started, err)
	if err == nil || !isFailoverTrigger(ctx, err) {
		return res, err
	}

	// Honor DisableFailoverRetry for both reactive rediscovery and write retries.
	if r.cfg.DisableFailoverRetry {
		return zero, err
	}

	// In static single-master mode, a read-only rejection cannot be resolved by
	// rediscovery or peer failover, so avoid futilely retrying the same node.
	if r.health == nil && !c.MultiPrimary() && isReadOnlyError(ctx, err) {
		return zero, err
	}

	// Trigger immediate coalesced role rediscovery so subsequent traffic moves to the new Master.
	probeErr := r.triggerRediscovery(ctx, c)

	// Retry writes ONLY when the error guarantees the statement was not committed
	// (e.g. SQLSTATE 25006 / read-only, driver.ErrBadConn, pre-send dial refused).
	// Never blindly replay writes on ambiguous post-send EOF.
	if !isWriteRetrySafe(ctx, err) {
		return zero, err
	}

	lastErr := err
	failedNode := node
	for attempt := 0; attempt < r.cfg.MaxFailoverRetries; attempt++ {
		retryStart := time.Now().UnixNano()
		var exclude *topology.Node
		if c.MultiPrimary() {
			exclude = failedNode
		}
		nextNode, pickErr := r.pickMasterForWrite(c, retryStart, exclude)
		if pickErr != nil {
			if probeErr != nil && !errors.Is(pickErr, ErrSplitBrain) {
				return zero, errors.Join(pickErr, mapTopologyErr(probeErr))
			}
			return zero, pickErr
		}
		nextNode.IncMasterQueries()
		retryRes, retryErr := fn(ctx, nextNode.DB)
		r.recordMasterOutcome(ctx, nextNode, retryStart, retryErr)
		if retryErr == nil {
			return retryRes, nil
		}
		lastErr = retryErr
		failedNode = nextNode
		if r.health == nil && !c.MultiPrimary() && isReadOnlyError(ctx, retryErr) {
			return zero, retryErr
		}
		if !isWriteRetrySafe(ctx, retryErr) {
			if isFailoverTrigger(ctx, retryErr) {
				if pErr := r.triggerRediscovery(ctx, c); pErr != nil {
					return zero, errors.Join(retryErr, mapTopologyErr(pErr))
				}
			}
			return zero, retryErr
		}
		probeErr = r.triggerRediscovery(ctx, c)
	}

	return zero, lastErr
}

func runOnReadNode[T any](r *Router, ctx context.Context, c *topology.Cluster, fn func(context.Context, *sql.DB) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	nowNano := time.Now().UnixNano()
	node, err := c.PickSlave(nowNano)
	if err != nil {
		return zero, mapTopologyErr(err)
	}
	recordNodeQueryMetric(node)
	res, err := fn(ctx, node.DB)
	infraErr := r.recordReadOutcome(ctx, node, nowNano, err)
	if err == nil || !infraErr || r.cfg.DisableReadRetry {
		return res, err
	}

	retryNow := time.Now().UnixNano()
	alt, pickErr := c.PickSlaveExcluding(retryNow, node)
	if pickErr != nil {
		return zero, err
	}
	recordNodeQueryMetric(alt)
	res, retryErr := fn(ctx, alt.DB)
	r.recordReadOutcome(ctx, alt, retryNow, retryErr)
	return res, retryErr
}

func (r *Router) execOnCluster(ctx context.Context, c *topology.Cluster, query string, args ...any) (sql.Result, error) {
	return runOnMaster(r, ctx, c, func(ctx context.Context, db *sql.DB) (sql.Result, error) {
		return db.ExecContext(ctx, query, args...)
	})
}

func (r *Router) queryOnCluster(ctx context.Context, c *topology.Cluster, forceMaster bool, query string, args ...any) (*sql.Rows, error) {
	call := func(ctx context.Context, db *sql.DB) (*sql.Rows, error) {
		return db.QueryContext(ctx, query, args...)
	}
	if forceMaster || sqlparse.ShouldUseMaster(query) {
		return runOnMaster(r, ctx, c, call)
	}
	return runOnReadNode(r, ctx, c, call)
}

func (r *Router) queryRowOnCluster(ctx context.Context, c *topology.Cluster, forceMaster bool, query string, args ...any) *sql.Row {
	if ctx == nil {
		ctx = context.Background()
	}
	nowNano := time.Now().UnixNano()
	if forceMaster || sqlparse.ShouldUseMaster(query) {
		node, err := r.pickMasterForWrite(c, nowNano, nil)
		if err != nil {
			return rowerr.New(ctx, err)
		}
		node.IncMasterQueries()
		return node.DB.QueryRowContext(ctx, query, args...)
	}

	node, err := c.PickSlave(nowNano)
	if err != nil {
		return rowerr.New(ctx, mapTopologyErr(err))
	}
	recordNodeQueryMetric(node)
	return node.DB.QueryRowContext(ctx, query, args...)
}

func (r *Router) beginTxOnCluster(ctx context.Context, c *topology.Cluster, forceMaster bool, opts *sql.TxOptions) (*sql.Tx, error) {
	call := func(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
		return db.BeginTx(ctx, opts)
	}
	useSlave := opts != nil &&
		opts.ReadOnly &&
		opts.Isolation != sql.LevelSerializable &&
		!forceMaster
	if !useSlave {
		return runOnMaster(r, ctx, c, call)
	}
	return runOnReadNode(r, ctx, c, call)
}

func (r *Router) pingCluster(ctx context.Context, c *topology.Cluster) error {
	if ctx == nil {
		ctx = context.Background()
	}
	nowNano := time.Now().UnixNano()
	// Ping does not increment SplitBrainErrors because it is not a blocked write.
	node, err := c.PickMasterExcluding(nowNano, nil)
	if err != nil {
		mapped := mapTopologyErr(err)
		if errors.Is(mapped, ErrSplitBrain) {
			return mapped
		}
		node, err = c.PickSlave(nowNano)
		if err != nil {
			return mapTopologyErr(err)
		}
	}
	pingErr := node.DB.PingContext(ctx)
	r.recordReadOutcome(ctx, node, nowNano, pingErr)
	return pingErr
}
