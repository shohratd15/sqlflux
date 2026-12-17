package sqlflux

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/shohratd15/sqlflux/internal/sharding"
	"github.com/shohratd15/sqlflux/internal/sqldriver"
	"github.com/shohratd15/sqlflux/internal/topology"
)

// New initializes a new Router from cfg and functional options.
// Pools opened from DSN strings are owned by the Router and closed by Close(ctx).
// Pre-configured external *sql.DB pools are not closed unless CloseExternalPools is true.
// When a dynamic RoleDetector is configured, New performs an initial discovery pass
// (succeeding in partial-availability mode as long as >= 1 node per shard is reachable)
// and launches the background HealthChecker goroutine if HealthCheckInterval > 0.
func New(cfg Config, opts ...Option) (*Router, error) {
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := cfg.validateStaticTopology(); err != nil {
		return nil, err
	}
	cfg.Shards = cloneShards(cfg.Shards)

	clusters, ownedPools, err := buildClustersWithReuse(cfg, nil)
	if err != nil {
		return nil, err
	}

	stopCtx, stopCancel := context.WithCancel(context.Background())
	r := &Router{
		cfg:        cfg,
		stopCtx:    stopCtx,
		stopCancel: stopCancel,
	}
	r.shards.Store(sharding.NewSet(clusters, sharding.Strategy(cfg.ShardStrategy)))
	r.initHealthChecker()

	if r.health != nil {
		if probeErr := r.health.ProbeAll(stopCtx, clusters); probeErr != nil {
			stopCancel()
			r.health.Shutdown()
			closeErr := closePoolsParallel(context.Background(), ownedPools)
			return nil, errors.Join(
				fmt.Errorf("sqlflux: initial role discovery failed: %w", mapTopologyErr(probeErr)),
				closeErr,
			)
		}
		r.health.Start(stopCtx, func() []*topology.Cluster {
			if ss := r.shards.Load(); ss != nil {
				return ss.Clusters()
			}
			return nil
		}, &r.wg)
	}

	return r, nil
}

// OpenDB constructs a standard *sql.DB backed by a virtual database/sql/driver
// wrapping the sqlflux routing, health-checking, and failover engine.
//
// OpenDB provides drop-in compatibility with database/sql, sqlx, GORM, sqlc, Bun,
// Ent, goose, and golang-migrate. Context helpers (WithMaster, WithShard,
// WithShardIndex) control routing per call without altering repository signatures.
//
// Outer *sql.DB pool limits are automatically synchronized with aggregate inner
// node pool sizing so the virtual pool never bottlenecks healthy replicas.
// Calling db.Close() gracefully shuts down the underlying Router and owned pools.
func OpenDB(cfg Config, opts ...Option) (*sql.DB, error) {
	r, err := New(cfg, opts...)
	if err != nil {
		return nil, err
	}

	db := sql.OpenDB(sqldriver.NewConnector(driverEngine{r: r}))
	syncOuterPoolConfig(db, r.cfg)
	return db, nil
}

// syncOuterPoolConfig aligns the outer virtual *sql.DB pool limits with the aggregate
// capacity of all configured inner node pools so the outer pool never throttles
// concurrent replica queries or retains excessive idle handles.
func syncOuterPoolConfig(db *sql.DB, cfg Config) {
	var (
		hasUnlimitedOpen bool
		totalMaxOpen     int
		totalMaxIdle     int
		maxLifetime      time.Duration
		maxIdleTime      time.Duration
	)

	for _, sc := range cfg.Shards {
		for _, nc := range sc.Nodes {
			if nc.DB != nil && nc.Pool == nil {
				extMax := nc.DB.Stats().MaxOpenConnections
				if extMax <= 0 {
					hasUnlimitedOpen = true
				} else {
					totalMaxOpen += extMax
				}
				if cfg.Pool.MaxIdleConns > 0 {
					totalMaxIdle += cfg.Pool.MaxIdleConns
				} else {
					totalMaxIdle += defaultSQLMaxIdleConns
				}
				continue
			}

			p := cfg.Pool
			if nc.Pool != nil {
				p = *nc.Pool
			}
			if p.MaxOpenConns == 0 {
				hasUnlimitedOpen = true
			} else {
				totalMaxOpen += p.MaxOpenConns
			}
			if p.MaxIdleConns > 0 {
				totalMaxIdle += p.MaxIdleConns
			} else {
				totalMaxIdle += defaultSQLMaxIdleConns
			}
			if p.ConnMaxLifetime > maxLifetime {
				maxLifetime = p.ConnMaxLifetime
			}
			if p.ConnMaxIdleTime > maxIdleTime {
				maxIdleTime = p.ConnMaxIdleTime
			}
		}
	}

	if !hasUnlimitedOpen && totalMaxOpen > 0 {
		db.SetMaxOpenConns(totalMaxOpen)
	}
	if totalMaxIdle > 0 {
		if !hasUnlimitedOpen && totalMaxOpen > 0 && totalMaxIdle > totalMaxOpen {
			totalMaxIdle = totalMaxOpen
		}
		db.SetMaxIdleConns(totalMaxIdle)
	}
	if maxLifetime > 0 {
		db.SetConnMaxLifetime(maxLifetime)
	}
	if maxIdleTime > 0 {
		db.SetConnMaxIdleTime(maxIdleTime)
	}
}

// driverEngine adapts *Router to sqldriver.Engine without exposing internal
// driver plumbing on Router's public API.
type driverEngine struct {
	r *Router
}

// ExecContext forwards write/DDL execution to the underlying Router.
func (e driverEngine) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return e.r.ExecContext(ctx, query, args...)
}

// QueryContext forwards read/write-routed queries to the underlying Router.
func (e driverEngine) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return e.r.QueryContext(ctx, query, args...)
}

// QueryPreparedContext executes a pre-classified virtual prepared statement via Router.
func (e driverEngine) QueryPreparedContext(ctx context.Context, query string, useMaster bool, args ...any) (*sql.Rows, error) {
	c, scope, err := e.r.resolveFromContext(ctx)
	if err != nil {
		return nil, err
	}
	call := func(ctx context.Context, db *sql.DB) (*sql.Rows, error) {
		return db.QueryContext(ctx, query, args...)
	}
	if scope.forceMaster || useMaster {
		return runOnMaster(e.r, ctx, c, call)
	}
	return runOnReadNode(e.r, ctx, c, call)
}

// BeginTx starts a pinned transaction on the target shard via Router.
func (e driverEngine) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	return e.r.BeginTx(ctx, opts)
}

// PingContext verifies shard connectivity via Router.
func (e driverEngine) PingContext(ctx context.Context) error {
	return e.r.PingContext(ctx)
}

// Close triggers graceful parallel shutdown of the underlying Router.
func (e driverEngine) Close(ctx context.Context) error {
	return e.r.Close(ctx)
}

// IsClosed reports whether the underlying Router has been closed.
func (e driverEngine) IsClosed() bool {
	return e.r.closed.Load()
}

// ClosedErr returns the exported ErrClosed sentinel.
func (e driverEngine) ClosedErr() error {
	return ErrClosed
}
