package sqlflux

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/shohratd15/sqlflux/internal/sharding"
	"github.com/shohratd15/sqlflux/internal/topology"
)

type detectorAdapter struct {
	d RoleDetector
}

// DetectRole adapts RoleDetector.DetectRole to topology.Detector and validates
// that custom detectors only return known NodeRole enum values.
func (a detectorAdapter) DetectRole(ctx context.Context, db *sql.DB) (topology.Role, error) {
	role, err := a.d.DetectRole(ctx, db)
	if err != nil {
		return topology.RoleUnknown, err
	}
	if !role.isValid() {
		return topology.RoleUnknown, fmt.Errorf("sqlflux: detector returned invalid NodeRole %d", role)
	}
	return topology.Role(role), nil
}

// ReplicationLag adapts RoleDetector.ReplicationLag to topology.Detector.
func (a detectorAdapter) ReplicationLag(ctx context.Context, db *sql.DB) (time.Duration, error) {
	return a.d.ReplicationLag(ctx, db)
}

func isStaticDetector(d RoleDetector) bool {
	if d == nil {
		return true
	}
	sm, ok := d.(staticMarker)
	return ok && sm.isStaticDetector()
}

func (r *Router) initHealthChecker() {
	if isStaticDetector(r.cfg.detector) {
		return
	}
	r.health = topology.NewHealthChecker(topology.HealthCheckerConfig{
		BaseCtx:           r.stopCtx,
		Detector:          detectorAdapter{d: r.cfg.detector},
		Interval:          r.cfg.HealthCheckInterval,
		Timeout:           r.cfg.HealthCheckTimeout,
		FailureThreshold:  r.cfg.HealthCheckFailureThreshold,
		MaxReplicationLag: r.cfg.MaxReplicationLag,
		Hooks: topology.HealthHooks{
			OnRoleChange: func(shard int, node string, oldRole, newRole topology.Role) {
				if r.cfg.Hooks.OnRoleChange != nil {
					r.cfg.Hooks.OnRoleChange(shard, node, NodeRole(oldRole), NodeRole(newRole))
				}
			},
			OnFailover: r.cfg.Hooks.OnFailover,
			OnSplitBrain: func(shard int, masters []string) {
				if r.cfg.Hooks.OnSplitBrain != nil {
					r.cfg.Hooks.OnSplitBrain(shard, masters)
				}
			},
			OnHealthError: r.cfg.Hooks.OnHealthError,
			OnLagEviction: func() {
				r.metrics.lagEvictions.Add(1)
			},
			OnFailoverEvent: func() {
				r.metrics.failoverEvents.Add(1)
			},
		},
	})
}

func (r *Router) reportHealthError(shard int, err error) {
	if err == nil || r.cfg.Hooks.OnHealthError == nil {
		return
	}
	defer func() {
		if recover() != nil {
			return
		}
	}()
	r.cfg.Hooks.OnHealthError(shard, err)
}

func (r *Router) triggerRediscovery(ctx context.Context, c *topology.Cluster) error {
	if r.health == nil {
		return nil
	}
	probeCtx := ctx
	if probeCtx == nil || probeCtx.Err() != nil {
		probeCtx = r.stopCtx
	}
	if err := r.health.ProbeCluster(probeCtx, c); err != nil {
		r.reportHealthError(c.ShardID(), err)
		return err
	}
	return nil
}

func cloneShards(shards []ShardConfig) []ShardConfig {
	if len(shards) == 0 {
		return nil
	}
	out := make([]ShardConfig, len(shards))
	for i, sc := range shards {
		nodes := make([]NodeConfig, len(sc.Nodes))
		for j, nc := range sc.Nodes {
			if nc.Pool != nil {
				poolCopy := *nc.Pool
				nc.Pool = &poolCopy
			}
			nodes[j] = nc
		}
		out[i] = ShardConfig{
			ID:    sc.ID,
			Nodes: nodes,
		}
	}
	return out
}

func nodeIdentityKey(drv string, nc NodeConfig) string {
	if nc.DB != nil {
		return fmt.Sprintf("db:%p", nc.DB)
	}
	return "dsn:" + drv + "|" + nc.DSN
}

const defaultSQLMaxIdleConns = 2 // database/sql default when SetMaxIdleConns is never called

func applyPoolConfig(db *sql.DB, p PoolConfig, isUpdate bool) {
	if isUpdate || p.MaxOpenConns > 0 {
		db.SetMaxOpenConns(p.MaxOpenConns)
	}
	if p.MaxIdleConns > 0 {
		db.SetMaxIdleConns(p.MaxIdleConns)
	} else if isUpdate {
		// In database/sql, SetMaxIdleConns(0) disables idle pooling entirely.
		// Restore database/sql's default (2) when clearing an explicit limit on reload.
		db.SetMaxIdleConns(defaultSQLMaxIdleConns)
	}
	if isUpdate || p.ConnMaxLifetime > 0 {
		db.SetConnMaxLifetime(p.ConnMaxLifetime)
	}
	if isUpdate || p.ConnMaxIdleTime > 0 {
		db.SetConnMaxIdleTime(p.ConnMaxIdleTime)
	}
}

func buildClustersWithReuse(cfg Config, existing map[string]*topology.Node) ([]*topology.Cluster, []*sql.DB, error) {
	staticMode := isStaticDetector(cfg.detector)
	hasExplicitIDs := false
	for _, sc := range cfg.Shards {
		if sc.ID != 0 {
			hasExplicitIDs = true
			break
		}
	}

	var openedOwned []*sql.DB
	cleanup := func() error {
		return closePoolsParallel(context.Background(), openedOwned)
	}

	clusters := make([]*topology.Cluster, 0, len(cfg.Shards))
	for sIdx, sc := range cfg.Shards {
		shardID := sIdx
		if hasExplicitIDs {
			shardID = sc.ID
		}

		nodes := make([]*topology.Node, 0, len(sc.Nodes))
		for nIdx, nc := range sc.Nodes {
			drv := nc.DriverName
			if drv == "" {
				drv = cfg.DriverName
			}
			key := nodeIdentityKey(drv, nc)
			poolCfg := cfg.Pool
			if nc.Pool != nil {
				poolCfg = *nc.Pool
			}

			// Reuse an existing pool for unchanged DSN/DB without mutating the old
			// Node struct (which may still be read by in-flight queries or HealthChecker).
			if prev, ok := existing[key]; ok {
				delete(existing, key)
				if prev.DB != nil {
					if prev.FromDSN {
						applyPoolConfig(prev.DB, poolCfg, true)
					} else if nc.Pool != nil {
						applyPoolConfig(prev.DB, *nc.Pool, false)
					}
				}
				initialRole := topology.Role(nc.Role)
				if !staticMode {
					if prevRole := prev.Role(); prevRole != topology.RoleUnknown {
						initialRole = prevRole
					}
				}
				reused := &topology.Node{
					Key:         key,
					Label:       prev.Label,
					DB:          prev.DB,
					Owned:       prev.Owned,
					FromDSN:     prev.FromDSN,
					Weight:      nc.Weight,
					InitialRole: initialRole,
					Breaker:     prev.Breaker,
					Counters:    prev.Counters,
				}
				if !staticMode {
					reused.CopyLagStateFrom(prev)
				}
				nodes = append(nodes, reused)
				continue
			}

			var (
				db      *sql.DB
				owned   bool
				fromDSN bool
				label   string
			)

			if nc.DB != nil {
				db = nc.DB
				owned = cfg.CloseExternalPools
				label = fmt.Sprintf("shard-%d-node-%d", shardID, nIdx)
				if nc.Pool != nil {
					applyPoolConfig(db, *nc.Pool, false)
				}
			} else {
				label = SafeNodeLabel(nc.DSN)
				opened, err := sql.Open(drv, nc.DSN)
				if err != nil {
					openErr := fmt.Errorf("sqlflux: open shard %d node %s: %w", shardID, label, err)
					return nil, nil, errors.Join(openErr, cleanup())
				}
				applyPoolConfig(opened, poolCfg, false)
				db = opened
				owned = true
				fromDSN = true
				openedOwned = append(openedOwned, opened)
			}

			nodes = append(nodes, &topology.Node{
				Key:         key,
				Label:       label,
				DB:          db,
				Owned:       owned,
				FromDSN:     fromDSN,
				Weight:      nc.Weight,
				InitialRole: topology.Role(nc.Role),
				Breaker:     topology.NewBreaker(cfg.CircuitBreakerThreshold, cfg.CircuitBreakerCooldown),
				Counters:    topology.NewNodeCounters(),
			})
		}

		clusters = append(clusters, topology.NewCluster(topology.ClusterOptions{
			ShardID:                  shardID,
			Nodes:                    nodes,
			Balancer:                 cfg.balancer,
			ReadFromMasterIfNoSlaves: !cfg.DisableReadFallback,
			IncludeMasterInReads:     cfg.IncludeMasterInReads,
			MultiPrimary:             cfg.MultiPrimary,
		}))
	}

	return clusters, openedOwned, nil
}

// UpdateShards performs a zero-downtime live reload of shards and nodes.
//
// Guarantees:
//   - Validates the new shard configuration before touching live routing state;
//     invalid configurations leave the existing topology completely untouched.
//   - Reuses existing *sql.DB pools for nodes whose DSN or external *sql.DB is
//     unchanged while applying updated Weight and PoolConfig without data races.
//   - Runs initial role discovery via HealthChecker (when configured) before publishing.
//   - Serializes with Close(ctx) so newly opened pools can never leak during shutdown.
//   - Archives query counters of replaced nodes so Router.Stats() remains monotonic.
//   - Concurrently closes superseded owned pools while respecting ctx.
func (r *Router) UpdateShards(ctx context.Context, shards []ShardConfig) error {
	if r.closed.Load() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	r.reloadMu.Lock()
	defer r.reloadMu.Unlock()

	if r.closed.Load() {
		return ErrClosed
	}

	candidateCfg := r.cfg
	candidateCfg.Shards = shards
	if err := candidateCfg.Validate(); err != nil {
		return err
	}
	if err := candidateCfg.validateStaticTopology(); err != nil {
		return err
	}

	oldSet := r.shards.Load()
	existingByKey := make(map[string]*topology.Node)
	if oldSet != nil {
		for _, c := range oldSet.Clusters() {
			for _, n := range c.Nodes() {
				if n.Key != "" {
					existingByKey[n.Key] = n
				}
			}
		}
	}

	newClusters, newlyOpened, err := buildClustersWithReuse(candidateCfg, existingByKey)
	if err != nil {
		return err
	}

	if r.health != nil {
		if probeErr := r.health.ProbeAll(ctx, newClusters); probeErr != nil {
			closeErr := closePoolsParallel(ctx, newlyOpened)
			return errors.Join(
				fmt.Errorf("sqlflux: update shards initial probe failed: %w", mapTopologyErr(probeErr)),
				closeErr,
			)
		}
	}

	// Re-check closed gate before publishing so Close(ctx) can never miss newlyOpened pools.
	if r.closed.Load() {
		return errors.Join(ErrClosed, closePoolsParallel(ctx, newlyOpened))
	}

	// Track active pools and shared NodeCounters in the new shard set.
	activeDBs := make(map[*sql.DB]struct{})
	activeCounters := make(map[*topology.NodeCounters]struct{})
	for _, c := range newClusters {
		for _, n := range c.Nodes() {
			if n.DB != nil {
				activeDBs[n.DB] = struct{}{}
			}
			if n.Counters != nil {
				activeCounters[n.Counters] = struct{}{}
			}
		}
	}

	// Carry forward previously retired counters and archive counters of removed nodes
	// inside the new immutable sharding.Set so Stats() transitions atomically with
	// zero double-counting and zero lost in-flight increments.
	var retiredOwned []*sql.DB
	var nextRetired []*topology.NodeCounters
	if oldSet != nil {
		seenCounters := make(map[*topology.NodeCounters]struct{})
		for _, rc := range oldSet.RetiredCounters() {
			if rc == nil {
				continue
			}
			if _, active := activeCounters[rc]; active {
				continue
			}
			if _, dup := seenCounters[rc]; dup {
				continue
			}
			seenCounters[rc] = struct{}{}
			nextRetired = append(nextRetired, rc)
		}

		seenRetired := make(map[*sql.DB]struct{})
		for _, c := range oldSet.Clusters() {
			for _, n := range c.Nodes() {
				if n.Counters != nil {
					if _, active := activeCounters[n.Counters]; !active {
						if _, dup := seenCounters[n.Counters]; !dup {
							seenCounters[n.Counters] = struct{}{}
							nextRetired = append(nextRetired, n.Counters)
						}
					}
				}

				if !n.Owned || n.DB == nil {
					continue
				}
				if _, stillActive := activeDBs[n.DB]; stillActive {
					continue
				}
				if _, dup := seenRetired[n.DB]; dup {
					continue
				}
				seenRetired[n.DB] = struct{}{}
				retiredOwned = append(retiredOwned, n.DB)
			}
		}
	}

	// Atomically publish the new shard table and sync internal config snapshot.
	r.shards.Store(sharding.NewSetWithRetired(newClusters, sharding.Strategy(candidateCfg.ShardStrategy), nextRetired))
	r.cfg.Shards = cloneShards(shards)

	if len(retiredOwned) == 0 {
		return nil
	}
	return closePoolsParallel(ctx, retiredOwned)
}

func closePoolsParallel(ctx context.Context, pools []*sql.DB) error {
	if len(pools) == 0 {
		return nil
	}
	errCh := make(chan error, len(pools))
	for _, db := range pools {
		go func(pool *sql.DB) {
			errCh <- pool.Close()
		}(db)
	}

	var errs []error
	for remaining := len(pools); remaining > 0; remaining-- {
		select {
		case err := <-errCh:
			if err != nil {
				errs = append(errs, err)
			}
		case <-ctx.Done():
			errs = append(errs, ctx.Err())
			return errors.Join(errs...)
		}
	}
	return errors.Join(errs...)
}
