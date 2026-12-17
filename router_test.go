package sqlflux_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shohratd15/sqlflux"
)

// --- Lightweight thread-safe fake SQL driver for offline deterministic tests ---

var (
	fakeDriverOnce sync.Once
	fakeRegistry   sync.Map // dsn -> *fakeNodeState
)

const fakeDriverName = "sqlflux_fake"

type fakeNodeState struct {
	name            string
	execCount       atomic.Int64
	queryCount      atomic.Int64
	txCount         atomic.Int64
	readOnlyTxCount atomic.Int64
	closeCount      atomic.Int64

	mu         sync.RWMutex
	queryErr   error
	execErr    error
	txErr      error
	closeDelay time.Duration
	closeErr   error
}

func (s *fakeNodeState) setQueryErr(err error) {
	s.mu.Lock()
	s.queryErr = err
	s.mu.Unlock()
}

func (s *fakeNodeState) setTxErr(err error) {
	s.mu.Lock()
	s.txErr = err
	s.mu.Unlock()
}

func (s *fakeNodeState) setCloseDelay(d time.Duration) {
	s.mu.Lock()
	s.closeDelay = d
	s.mu.Unlock()
}

func registerFakeNode(t *testing.T, name string) (string, *fakeNodeState) {
	t.Helper()
	fakeDriverOnce.Do(func() {
		sql.Register(fakeDriverName, fakeDriver{})
	})
	dsn := fmt.Sprintf("fake://%s/%d", name, time.Now().UnixNano())
	state := &fakeNodeState{name: name}
	fakeRegistry.Store(dsn, state)
	t.Cleanup(func() {
		fakeRegistry.Delete(dsn)
	})
	return dsn, state
}

type fakeDriver struct{}

func (fakeDriver) Open(dsn string) (driver.Conn, error) {
	raw, ok := fakeRegistry.Load(dsn)
	if !ok {
		return nil, fmt.Errorf("unknown fake dsn: %s", dsn)
	}
	return &fakeConn{state: raw.(*fakeNodeState)}, nil
}

type fakeConn struct {
	state *fakeNodeState
}

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *fakeConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *fakeConn) Close() error {
	c.state.mu.RLock()
	delay := c.state.closeDelay
	closeErr := c.state.closeErr
	c.state.mu.RUnlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	c.state.closeCount.Add(1)
	return closeErr
}

func (c *fakeConn) Ping(ctx context.Context) error {
	return ctx.Err()
}

func (c *fakeConn) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.execCount.Add(1)
	c.state.mu.RLock()
	err := c.state.execErr
	c.state.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(1), nil
}

func (c *fakeConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.queryCount.Add(1)
	c.state.mu.RLock()
	err := c.state.queryErr
	c.state.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return &fakeRows{val: c.state.name}, nil
}

func (c *fakeConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.txCount.Add(1)
	if opts.ReadOnly {
		c.state.readOnlyTxCount.Add(1)
	}
	c.state.mu.RLock()
	err := c.state.txErr
	c.state.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return fakeTx{}, nil
}

type fakeTx struct{}

func (fakeTx) Commit() error   { return nil }
func (fakeTx) Rollback() error { return nil }

type fakeRows struct {
	val  string
	done bool
}

func (r *fakeRows) Columns() []string { return []string{"node"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

// --- Black-Box Table-Driven Tests ---

func TestContextHelpers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "nil context returns defaults safely",
			run: func(t *testing.T) {
				var nilCtx context.Context
				if sqlflux.IsForceMaster(nilCtx) {
					t.Fatalf("expected IsForceMaster(nil) == false")
				}
				if _, ok := sqlflux.ShardFromContext(nilCtx); ok {
					t.Fatalf("expected ShardFromContext(nil) == false")
				}
				if _, ok := sqlflux.ShardIndexFromContext(nilCtx); ok {
					t.Fatalf("expected ShardIndexFromContext(nil) == false")
				}
				if !sqlflux.IsForceMaster(sqlflux.WithMaster(nilCtx)) {
					t.Fatalf("WithMaster(nil) should force master")
				}
			},
		},
		{
			name: "WithMaster, WithShard, and WithShardIndex round-trip",
			run: func(t *testing.T) {
				ctx := context.Background()
				ctx = sqlflux.WithMaster(ctx)
				ctx = sqlflux.WithShard(ctx, "tenant-42")
				ctx = sqlflux.WithShardIndex(ctx, 3)

				if !sqlflux.IsForceMaster(ctx) {
					t.Fatalf("expected IsForceMaster == true")
				}
				key, ok := sqlflux.ShardFromContext(ctx)
				if !ok || key != "tenant-42" {
					t.Fatalf("ShardFromContext() = (%q, %v), want (tenant-42, true)", key, ok)
				}
				idx, ok := sqlflux.ShardIndexFromContext(ctx)
				if !ok || idx != 3 {
					t.Fatalf("ShardIndexFromContext() = (%d, %v), want (3, true)", idx, ok)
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

func TestRouterSingleNodeStartup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                string
		disableReadFallback bool
	}{
		{name: "zero-value default config", disableReadFallback: false},
		{name: "with DisableReadFallback true", disableReadFallback: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dsn, node := registerFakeNode(t, "single-node")
			r, err := sqlflux.New(sqlflux.Config{
				DriverName:          fakeDriverName,
				DisableReadFallback: tc.disableReadFallback,
				Shards: []sqlflux.ShardConfig{
					{Nodes: []sqlflux.NodeConfig{{DSN: dsn}}},
				},
			})
			if err != nil {
				t.Fatalf("New() failed: %v", err)
			}
			defer mustCloseRouter(t, r)

			ctx := context.Background()
			if _, err := r.ExecContext(ctx, "INSERT INTO items VALUES (1)"); err != nil {
				t.Fatalf("ExecContext failed: %v", err)
			}

			var got string
			if err := r.QueryRowContext(ctx, "SELECT name FROM items").Scan(&got); err != nil {
				t.Fatalf("QueryRowContext failed: %v", err)
			}
			if got != "single-node" {
				t.Fatalf("got node %q, want single-node", got)
			}
			if node.execCount.Load() != 1 || node.queryCount.Load() != 1 {
				t.Fatalf("unexpected counts exec=%d query=%d", node.execCount.Load(), node.queryCount.Load())
			}
		})
	}
}

func TestRouterReadWriteRouting(t *testing.T) {
	t.Parallel()

	mDSN, _ := registerFakeNode(t, "master")
	s1DSN, _ := registerFakeNode(t, "slave-1")
	s2DSN, _ := registerFakeNode(t, "slave-2")

	r, err := sqlflux.New(sqlflux.Config{
		DriverName: fakeDriverName,
		Shards: []sqlflux.ShardConfig{
			{
				Nodes: []sqlflux.NodeConfig{
					{DSN: mDSN, Role: sqlflux.RoleMaster},
					{DSN: s1DSN, Role: sqlflux.RoleSlave},
					{DSN: s2DSN, Role: sqlflux.RoleSlave},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}
	defer mustCloseRouter(t, r)

	tests := []struct {
		name       string
		ctx        context.Context
		query      string
		wantMaster bool
	}{
		{name: "plain SELECT routes to Slave", ctx: context.Background(), query: "SELECT id FROM users", wantMaster: false},
		{name: "read-only CTE routes to Slave", ctx: context.Background(), query: "WITH u AS (SELECT 1) SELECT * FROM u", wantMaster: false},
		{name: "WithMaster forces SELECT to Master", ctx: sqlflux.WithMaster(context.Background()), query: "SELECT id FROM users", wantMaster: true},
		{name: "sqlflux:master hint forces SELECT to Master", ctx: context.Background(), query: "/* sqlflux:master */ SELECT nextval('seq')", wantMaster: true},
		{name: "SELECT FOR UPDATE routes to Master", ctx: context.Background(), query: "SELECT * FROM accounts FOR UPDATE", wantMaster: true},
		{name: "modifying CTE routes to Master", ctx: context.Background(), query: "WITH d AS (DELETE FROM orders RETURNING *) SELECT * FROM d", wantMaster: true},
		{name: "EXPLAIN ANALYZE INSERT routes to Master", ctx: context.Background(), query: "EXPLAIN ANALYZE INSERT INTO t VALUES (1)", wantMaster: true},
		{name: "sqlflux:slave hint does not override INSERT", ctx: context.Background(), query: "/* sqlflux:slave */ INSERT INTO t VALUES (1)", wantMaster: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotNode string
			if err := r.QueryRowContext(tc.ctx, tc.query).Scan(&gotNode); err != nil {
				t.Fatalf("QueryRowContext(%q) failed: %v", tc.query, err)
			}
			isMaster := gotNode == "master"
			if isMaster != tc.wantMaster {
				t.Fatalf("query %q routed to %q (isMaster=%v), wantMaster=%v", tc.query, gotNode, isMaster, tc.wantMaster)
			}
		})
	}
}

func TestRouterBeginTxRouting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		ctx        context.Context
		opts       *sql.TxOptions
		wantMaster bool
	}{
		{name: "nil opts -> Master", ctx: context.Background(), opts: nil, wantMaster: true},
		{name: "ReadOnly false -> Master", ctx: context.Background(), opts: &sql.TxOptions{ReadOnly: false}, wantMaster: true},
		{name: "ReadOnly true (RLS) -> Slave", ctx: context.Background(), opts: &sql.TxOptions{ReadOnly: true}, wantMaster: false},
		{name: "ReadOnly true + WithMaster -> Master", ctx: sqlflux.WithMaster(context.Background()), opts: &sql.TxOptions{ReadOnly: true}, wantMaster: true},
		{name: "ReadOnly true + LevelSerializable -> Master", ctx: context.Background(), opts: &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelSerializable}, wantMaster: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mDSN, mState := registerFakeNode(t, "tx-master")
			sDSN, sState := registerFakeNode(t, "tx-slave")

			r, err := sqlflux.New(sqlflux.Config{
				DriverName: fakeDriverName,
				Shards: []sqlflux.ShardConfig{
					{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: sDSN, Role: sqlflux.RoleSlave},
						},
					},
				},
			})
			if err != nil {
				t.Fatalf("New() failed: %v", err)
			}
			defer mustCloseRouter(t, r)

			tx, err := r.BeginTx(tc.ctx, tc.opts)
			if err != nil {
				t.Fatalf("BeginTx failed: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("Rollback failed: %v", err)
			}

			if tc.wantMaster {
				if mState.txCount.Load() != 1 || sState.txCount.Load() != 0 {
					t.Fatalf("expected tx on Master, got master=%d slave=%d", mState.txCount.Load(), sState.txCount.Load())
				}
			} else {
				if sState.txCount.Load() != 1 || sState.readOnlyTxCount.Load() != 1 || mState.txCount.Load() != 0 {
					t.Fatalf("expected read-only tx on Slave, got master=%d slave=%d ro=%d",
						mState.txCount.Load(), sState.txCount.Load(), sState.readOnlyTxCount.Load())
				}
			}
		})
	}
}

func TestRouterSharding(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		strategy sqlflux.ShardStrategy
	}{
		{name: "modulo strategy", strategy: sqlflux.ShardStrategyModulo},
		{name: "consistent hash strategy", strategy: sqlflux.ShardStrategyConsistentHash},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s0DSN, _ := registerFakeNode(t, "shard-0")
			s1DSN, _ := registerFakeNode(t, "shard-1")
			s2DSN, _ := registerFakeNode(t, "shard-2")

			r, err := sqlflux.New(sqlflux.Config{
				DriverName:    fakeDriverName,
				ShardStrategy: tc.strategy,
				Shards: []sqlflux.ShardConfig{
					{ID: 10, Nodes: []sqlflux.NodeConfig{{DSN: s0DSN, Role: sqlflux.RoleMaster}}},
					{ID: 20, Nodes: []sqlflux.NodeConfig{{DSN: s1DSN, Role: sqlflux.RoleMaster}}},
					{ID: 30, Nodes: []sqlflux.NodeConfig{{DSN: s2DSN, Role: sqlflux.RoleMaster}}},
				},
			})
			if err != nil {
				t.Fatalf("New() failed: %v", err)
			}
			defer mustCloseRouter(t, r)

			if r.ShardCount() != 3 {
				t.Fatalf("ShardCount() = %d, want 3", r.ShardCount())
			}

			// Verify ShardIndex bounds checking.
			if _, err := r.ShardIndex(-1); !errors.Is(err, sqlflux.ErrShardOutOfRange) {
				t.Fatalf("ShardIndex(-1) = %v, want ErrShardOutOfRange", err)
			}
			if _, err := r.ShardIndex(3); !errors.Is(err, sqlflux.ErrShardOutOfRange) {
				t.Fatalf("ShardIndex(3) = %v, want ErrShardOutOfRange", err)
			}

			// Verify direct ShardIndex and WithShardIndex hit exact shards.
			for i, want := range []string{"shard-0", "shard-1", "shard-2"} {
				sc, err := r.ShardIndex(i)
				if err != nil {
					t.Fatalf("ShardIndex(%d) failed: %v", i, err)
				}
				var got string
				if err := sc.QueryRowContext(context.Background(), "SELECT 1").Scan(&got); err != nil {
					t.Fatalf("ShardIndex(%d) query failed: %v", i, err)
				}
				if got != want {
					t.Fatalf("ShardIndex(%d) got %q, want %q", i, got, want)
				}

				var gotCtx string
				ctx := sqlflux.WithShardIndex(context.Background(), i)
				if err := r.QueryRowContext(ctx, "SELECT 1").Scan(&gotCtx); err != nil {
					t.Fatalf("WithShardIndex(%d) query failed: %v", i, err)
				}
				if gotCtx != want {
					t.Fatalf("WithShardIndex(%d) got %q, want %q", i, gotCtx, want)
				}
			}

			// Verify direct Shard(key) and WithShard(ctx, key) match deterministically.
			seen := make(map[string]int)
			for i := range 60 {
				key := fmt.Sprintf("tenant-%d", i)
				var viaDirect, viaCtx string
				if err := r.Shard(key).QueryRowContext(context.Background(), "SELECT 1").Scan(&viaDirect); err != nil {
					t.Fatalf("Shard(%q) failed: %v", key, err)
				}
				if err := r.QueryRowContext(sqlflux.WithShard(context.Background(), key), "SELECT 1").Scan(&viaCtx); err != nil {
					t.Fatalf("WithShard(%q) failed: %v", key, err)
				}
				if viaDirect != viaCtx {
					t.Fatalf("key %q: direct=%q != ctx=%q", key, viaDirect, viaCtx)
				}
				seen[viaDirect]++
			}
			if len(seen) < 2 {
				t.Fatalf("expected keys distributed across multiple shards, got %v", seen)
			}

			// For ConsistentHash, reversing shard order in Config while keeping stable IDs
			// MUST route every key to the exact same logical shard!
			if tc.strategy == sqlflux.ShardStrategyConsistentHash {
				rRev, err := sqlflux.New(sqlflux.Config{
					DriverName:    fakeDriverName,
					ShardStrategy: sqlflux.ShardStrategyConsistentHash,
					Shards: []sqlflux.ShardConfig{
						{ID: 30, Nodes: []sqlflux.NodeConfig{{DSN: s2DSN, Role: sqlflux.RoleMaster}}},
						{ID: 20, Nodes: []sqlflux.NodeConfig{{DSN: s1DSN, Role: sqlflux.RoleMaster}}},
						{ID: 10, Nodes: []sqlflux.NodeConfig{{DSN: s0DSN, Role: sqlflux.RoleMaster}}},
					},
				})
				if err != nil {
					t.Fatalf("New(reversed) failed: %v", err)
				}
				defer mustCloseRouter(t, rRev)

				for i := range 30 {
					key := fmt.Sprintf("stable-key-%d", i)
					var n1, n2 string
					if err1 := r.Shard(key).QueryRowContext(context.Background(), "SELECT 1").Scan(&n1); err1 != nil {
						t.Fatalf("Shard(%q) failed: %v", key, err1)
					}
					if err2 := rRev.Shard(key).QueryRowContext(context.Background(), "SELECT 1").Scan(&n2); err2 != nil {
						t.Fatalf("rRev.Shard(%q) failed: %v", key, err2)
					}
					if n1 != n2 {
						t.Fatalf("consistent hash shifted key %q after config reorder: %q -> %q", key, n1, n2)
					}
				}
			}
		})
	}
}

func TestRouterReadRetryAndCircuitBreaker(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		injectErr         error
		cancelCtx         bool
		disableReadRetry  bool
		wantErr           bool
		wantTrips         uint64
		wantRetryOnSlave2 bool
	}{
		{
			name:              "infra error retries on alternate slave and trips breaker",
			injectErr:         io.EOF,
			wantErr:           false,
			wantTrips:         1,
			wantRetryOnSlave2: true,
		},
		{
			name:              "infra error with DisableReadRetry returns error and trips breaker",
			injectErr:         io.EOF,
			disableReadRetry:  true,
			wantErr:           true,
			wantTrips:         1,
			wantRetryOnSlave2: false,
		},
		{
			name:              "logical SQL error does not retry or trip breaker",
			injectErr:         errors.New("duplicate key value violates unique constraint"),
			wantErr:           true,
			wantTrips:         0,
			wantRetryOnSlave2: false,
		},
		{
			name:              "caller context.Canceled does not trip breaker",
			cancelCtx:         true,
			wantErr:           true,
			wantTrips:         0,
			wantRetryOnSlave2: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mDSN, _ := registerFakeNode(t, "m")
			s1DSN, s1 := registerFakeNode(t, "s1")
			s2DSN, s2 := registerFakeNode(t, "s2")
			s1.setQueryErr(tc.injectErr)

			r, err := sqlflux.New(sqlflux.Config{
				DriverName:              fakeDriverName,
				DisableReadRetry:        tc.disableReadRetry,
				CircuitBreakerThreshold: 1,
				CircuitBreakerCooldown:  5 * time.Second,
				Shards: []sqlflux.ShardConfig{
					{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
							{DSN: s2DSN, Role: sqlflux.RoleSlave},
						},
					},
				},
			})
			if err != nil {
				t.Fatalf("New() failed: %v", err)
			}
			defer mustCloseRouter(t, r)

			ctx := context.Background()
			if tc.cancelCtx {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			rows, err := r.QueryContext(ctx, "SELECT 1")
			if rows != nil {
				if closeErr := rows.Close(); closeErr != nil {
					t.Errorf("rows.Close() failed: %v", closeErr)
				}
			}

			if tc.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if gotTrips := r.Stats().CircuitBreakerTrips; gotTrips != tc.wantTrips {
				t.Fatalf("CircuitBreakerTrips = %d, want %d", gotTrips, tc.wantTrips)
			}
			if tc.wantRetryOnSlave2 && s2.queryCount.Load() == 0 {
				t.Fatalf("expected retry query on slave 2, got 0")
			}
		})
	}
}

func TestRouterCloseAndOwnership(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "DSN-owned pools closed, external pools preserved by default",
			run: func(t *testing.T) {
				ownedDSN, ownedState := registerFakeNode(t, "owned")
				extDSN, extState := registerFakeNode(t, "external")
				extDB, err := sql.Open(fakeDriverName, extDSN)
				if err != nil {
					t.Fatalf("sql.Open external failed: %v", err)
				}
				defer mustCloseDB(t, extDB)
				// Open one real connection so Close() invokes driver Conn.Close().
				if pingErr := extDB.Ping(); pingErr != nil {
					t.Fatalf("extDB.Ping failed: %v", pingErr)
				}

				r, err := sqlflux.New(sqlflux.Config{
					DriverName:         fakeDriverName,
					CloseExternalPools: false,
					Shards: []sqlflux.ShardConfig{
						{
							Nodes: []sqlflux.NodeConfig{
								{DSN: ownedDSN, Role: sqlflux.RoleMaster},
								{DB: extDB, Role: sqlflux.RoleSlave},
							},
						},
					},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				// Warm owned pool connection.
				if err := r.PingContext(context.Background()); err != nil {
					t.Fatalf("PingContext failed: %v", err)
				}

				if err := r.Close(context.Background()); err != nil {
					t.Fatalf("Close() failed: %v", err)
				}
				// Idempotent second Close.
				if err := r.Close(context.Background()); err != nil {
					t.Fatalf("second Close() failed: %v", err)
				}

				if ownedState.closeCount.Load() == 0 {
					t.Fatalf("expected owned pool to be closed")
				}
				if extState.closeCount.Load() != 0 {
					t.Fatalf("external pool must NOT be closed when CloseExternalPools=false")
				}

				// Operations after Close must return ErrClosed.
				if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); !errors.Is(err, sqlflux.ErrClosed) {
					t.Fatalf("ExecContext after Close = %v, want ErrClosed", err)
				}
				if _, err := r.QueryContext(context.Background(), "SELECT 1"); !errors.Is(err, sqlflux.ErrClosed) {
					t.Fatalf("QueryContext after Close = %v, want ErrClosed", err)
				}
				var v string
				if err := r.QueryRowContext(context.Background(), "SELECT 1").Scan(&v); !errors.Is(err, sqlflux.ErrClosed) {
					t.Fatalf("QueryRowContext.Scan after Close = %v, want ErrClosed", err)
				}
				if _, err := r.BeginTx(context.Background(), nil); !errors.Is(err, sqlflux.ErrClosed) {
					t.Fatalf("BeginTx after Close = %v, want ErrClosed", err)
				}
			},
		},
		{
			name: "CloseExternalPools=true closes external DB pools",
			run: func(t *testing.T) {
				extDSN, extState := registerFakeNode(t, "ext-owned")
				extDB, err := sql.Open(fakeDriverName, extDSN)
				if err != nil {
					t.Fatalf("sql.Open failed: %v", err)
				}
				if pingErr := extDB.Ping(); pingErr != nil {
					t.Fatalf("extDB.Ping failed: %v", pingErr)
				}

				r, err := sqlflux.New(
					sqlflux.Config{
						Shards: []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DB: extDB, Role: sqlflux.RoleMaster}}}},
					},
					sqlflux.WithCloseExternalPools(true),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				if err := r.Close(context.Background()); err != nil {
					t.Fatalf("Close() failed: %v", err)
				}
				if extState.closeCount.Load() == 0 {
					t.Fatalf("expected external pool to be closed when CloseExternalPools=true")
				}
			},
		},
		{
			name: "parallel Close closes 4 slow pools concurrently and respects context deadline",
			run: func(t *testing.T) {
				var shards []sqlflux.ShardConfig
				for i := range 4 {
					dsn, st := registerFakeNode(t, fmt.Sprintf("slow-%d", i))
					st.setCloseDelay(80 * time.Millisecond)
					shards = append(shards, sqlflux.ShardConfig{
						Nodes: []sqlflux.NodeConfig{{DSN: dsn, Role: sqlflux.RoleMaster}},
					})
				}

				r, err := sqlflux.New(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards:     shards,
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				for i := range 4 {
					sc, idxErr := r.ShardIndex(i)
					if idxErr != nil {
						t.Fatalf("ShardIndex(%d) failed: %v", i, idxErr)
					}
					if err := sc.PingContext(context.Background()); err != nil {
						t.Fatalf("warm shard %d failed: %v", i, err)
					}
				}

				start := time.Now()
				if err := r.Close(context.Background()); err != nil {
					t.Fatalf("Close() failed: %v", err)
				}
				elapsed := time.Since(start)
				// Sequential would be >= 320ms; parallel should finish well under 220ms.
				if elapsed >= 220*time.Millisecond {
					t.Fatalf("parallel Close took %v, expected concurrent close (< 220ms)", elapsed)
				}
			},
		},
		{
			name: "Close returns context.DeadlineExceeded when shutdown budget expires",
			run: func(t *testing.T) {
				dsn, st := registerFakeNode(t, "hung")
				st.setCloseDelay(200 * time.Millisecond)

				r, err := sqlflux.New(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: dsn, Role: sqlflux.RoleMaster}}}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				if pingErr := r.PingContext(context.Background()); pingErr != nil {
					t.Fatalf("warm PingContext failed: %v", pingErr)
				}

				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()
				err = r.Close(ctx)
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Close(expired) = %v, want context.DeadlineExceeded", err)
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

func TestRouterShardClientAndPoolConfig(t *testing.T) {
	t.Parallel()

	s0mDSN, s0m := registerFakeNode(t, "s0-m")
	s0sDSN, s0s := registerFakeNode(t, "s0-s")
	s1mDSN, s1m := registerFakeNode(t, "s1-m")

	r, err := sqlflux.New(sqlflux.Config{
		DriverName: fakeDriverName,
		Pool: sqlflux.PoolConfig{
			MaxOpenConns:    10,
			MaxIdleConns:    4,
			ConnMaxLifetime: 15 * time.Minute,
			ConnMaxIdleTime: 3 * time.Minute,
		},
		Shards: []sqlflux.ShardConfig{
			{
				ID: 1,
				Nodes: []sqlflux.NodeConfig{
					{DSN: s0mDSN, Role: sqlflux.RoleMaster},
					{DSN: s0sDSN, Role: sqlflux.RoleSlave, Pool: &sqlflux.PoolConfig{MaxOpenConns: 20, MaxIdleConns: 5}},
				},
			},
			{
				ID: 2,
				Nodes: []sqlflux.NodeConfig{
					{DSN: s1mDSN, Role: sqlflux.RoleMaster},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}
	defer mustCloseRouter(t, r)

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "ShardClient ExecContext, QueryContext, BeginTx, and PingContext on ShardIndex(0)",
			run: func(t *testing.T) {
				sc, scErr := r.ShardIndex(0)
				if scErr != nil {
					t.Fatalf("ShardIndex(0) failed: %v", scErr)
				}
				ctx := context.Background()
				if _, err := sc.ExecContext(ctx, "INSERT INTO t VALUES (1)"); err != nil {
					t.Fatalf("ShardClient.ExecContext failed: %v", err)
				}
				rows, err := sc.QueryContext(ctx, "SELECT 1")
				if err != nil {
					t.Fatalf("ShardClient.QueryContext failed: %v", err)
				}
				if closeErr := rows.Close(); closeErr != nil {
					t.Errorf("rows.Close() failed: %v", closeErr)
				}

				tx, err := sc.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("ShardClient.BeginTx failed: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("tx.Commit failed: %v", err)
				}
				if err := sc.PingContext(ctx); err != nil {
					t.Fatalf("ShardClient.PingContext failed: %v", err)
				}

				if s0m.execCount.Load() == 0 || s0s.queryCount.Load() == 0 || s0m.txCount.Load() == 0 {
					t.Fatalf("expected shard 0 master/slave activity, got mExec=%d sQuery=%d mTx=%d",
						s0m.execCount.Load(), s0s.queryCount.Load(), s0m.txCount.Load())
				}
				stats := r.Stats()
				if stats.MasterQueries < 2 || stats.SlaveQueries < 1 {
					t.Fatalf("expected per-node stats aggregated in Router.Stats(), got %+v", stats)
				}
			},
		},
		{
			name: "ShardClient ExecContext on ShardIndex(1) targets shard 1 master",
			run: func(t *testing.T) {
				sc, scErr := r.ShardIndex(1)
				if scErr != nil {
					t.Fatalf("ShardIndex(1) failed: %v", scErr)
				}
				if _, err := sc.ExecContext(context.Background(), "UPDATE t SET x = 1"); err != nil {
					t.Fatalf("ShardClient.ExecContext failed: %v", err)
				}
				if s1m.execCount.Load() == 0 {
					t.Fatalf("expected shard 1 master exec count > 0")
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tc.run(t)
		})
	}
}

func TestRouterErrorMappingAndTxRetry(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "SplitBrain blocks writes, PingContext returns ErrSplitBrain, and Stats increments",
			run: func(t *testing.T) {
				m1DSN, _ := registerFakeNode(t, "sb-m1")
				m2DSN, _ := registerFakeNode(t, "sb-m2")
				s1DSN, _ := registerFakeNode(t, "sb-s1")

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName: fakeDriverName,
						Shards: []sqlflux.ShardConfig{{
							Nodes: []sqlflux.NodeConfig{
								{DSN: m1DSN},
								{DSN: m2DSN},
								{DSN: s1DSN},
							},
						}},
					},
					sqlflux.WithDetector(sqlflux.CustomRoleDetector(
						func(ctx context.Context, db *sql.DB) (sqlflux.NodeRole, error) {
							var name string
							if qErr := db.QueryRowContext(ctx, "SELECT 1").Scan(&name); qErr != nil {
								return sqlflux.RoleUnknown, qErr
							}
							if name == "sb-s1" {
								return sqlflux.RoleSlave, nil
							}
							return sqlflux.RoleMaster, nil
						},
						nil,
					)),
					sqlflux.WithHealthCheckInterval(0),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); !errors.Is(err, sqlflux.ErrSplitBrain) {
					t.Fatalf("ExecContext = %v, want ErrSplitBrain", err)
				}
				// PingContext returns ErrSplitBrain but MUST NOT inflate SplitBrainErrors (blocked writes counter).
				if err := r.PingContext(context.Background()); !errors.Is(err, sqlflux.ErrSplitBrain) {
					t.Fatalf("PingContext = %v, want ErrSplitBrain", err)
				}
				if got := r.Stats().SplitBrainErrors; got != 1 {
					t.Fatalf("SplitBrainErrors = %d, want 1 (only blocked writes)", got)
				}
			},
		},
		{
			name: "NoMaster blocks writes while PingContext falls back to Slave",
			run: func(t *testing.T) {
				sDSN, _ := registerFakeNode(t, "only-slave-1")
				s2DSN, _ := registerFakeNode(t, "only-slave-2")

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName:          fakeDriverName,
						DisableReadFallback: true,
						Shards: []sqlflux.ShardConfig{{
							Nodes: []sqlflux.NodeConfig{
								{DSN: sDSN},
								{DSN: s2DSN},
							},
						}},
					},
					sqlflux.WithDetector(sqlflux.CustomRoleDetector(
						func(context.Context, *sql.DB) (sqlflux.NodeRole, error) {
							return sqlflux.RoleSlave, nil
						},
						nil,
					)),
					sqlflux.WithHealthCheckInterval(0),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); !errors.Is(err, sqlflux.ErrNoMaster) {
					t.Fatalf("ExecContext = %v, want ErrNoMaster", err)
				}
				if err := r.PingContext(context.Background()); err != nil {
					t.Fatalf("PingContext fallback to slave failed: %v", err)
				}
			},
		},
		{
			name: "NoAvailableNodes returned when DisableReadFallback is true and no Slaves exist",
			run: func(t *testing.T) {
				m1DSN, _ := registerFakeNode(t, "m1")
				uDSN, _ := registerFakeNode(t, "unknown")

				r, err := sqlflux.New(sqlflux.Config{
					DriverName:          fakeDriverName,
					DisableReadFallback: true,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: m1DSN, Role: sqlflux.RoleMaster},
							{DSN: uDSN, Role: sqlflux.RoleUnknown},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if _, err := r.QueryContext(context.Background(), "SELECT 1"); !errors.Is(err, sqlflux.ErrNoAvailableNodes) {
					t.Fatalf("QueryContext = %v, want ErrNoAvailableNodes", err)
				}
			},
		},
		{
			name: "ReadOnly BeginTx retries on alternate healthy Slave when first Slave fails",
			run: func(t *testing.T) {
				mDSN, _ := registerFakeNode(t, "ro-m")
				s1DSN, s1 := registerFakeNode(t, "ro-s1")
				s2DSN, s2 := registerFakeNode(t, "ro-s2")
				s1.setTxErr(io.EOF)

				r, err := sqlflux.New(sqlflux.Config{
					DriverName:              fakeDriverName,
					CircuitBreakerThreshold: 1,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
							{DSN: s2DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				tx, err := r.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
				if err != nil {
					t.Fatalf("BeginTx(ReadOnly) retry failed: %v", err)
				}
				if rbErr := tx.Rollback(); rbErr != nil {
					t.Errorf("tx.Rollback() failed: %v", rbErr)
				}

				if s2.readOnlyTxCount.Load() == 0 {
					t.Fatalf("expected fallback read-only tx on s2")
				}
				if r.Stats().CircuitBreakerTrips != 1 {
					t.Fatalf("CircuitBreakerTrips = %d, want 1", r.Stats().CircuitBreakerTrips)
				}
			},
		},
		{
			name: "read-only SQLSTATE 25006 on replicas must NOT trip breaker or trigger read retry",
			run: func(t *testing.T) {
				mDSN, m := registerFakeNode(t, "ro-err-m")
				s1DSN, s1 := registerFakeNode(t, "ro-err-s1")
				s2DSN, s2 := registerFakeNode(t, "ro-err-s2")
				roErr := errors.New("ERROR: cannot execute nextval() in a read-only transaction (SQLSTATE 25006)")
				s1.setQueryErr(roErr)
				s2.setQueryErr(roErr)

				r, err := sqlflux.New(sqlflux.Config{
					DriverName:              fakeDriverName,
					CircuitBreakerThreshold: 1,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
							{DSN: s2DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				for range 6 {
					rows, qErr := r.QueryContext(context.Background(), "SELECT custom_func()")
					if qErr == nil {
						if closeErr := rows.Close(); closeErr != nil {
							t.Errorf("rows.Close() failed: %v", closeErr)
						}
						t.Fatalf("expected read-only error from replica")
					}
				}
				if got := r.Stats().CircuitBreakerTrips; got != 0 {
					t.Fatalf("CircuitBreakerTrips = %d, want 0 (read-only is logical on replicas)", got)
				}
				if got := m.queryCount.Load(); got != 0 {
					t.Fatalf("master queryCount = %d, want 0 (replicas must not fall back to master)", got)
				}
				if got := s1.queryCount.Load() + s2.queryCount.Load(); got != 6 {
					t.Fatalf("total replica queries = %d, want 6 (no read retry on 25006)", got)
				}
			},
		},
		{
			name: "default per-shard RoundRobin prevents replica starvation across shards",
			run: func(t *testing.T) {
				m0DSN, _ := registerFakeNode(t, "rr-m0")
				a0DSN, a0 := registerFakeNode(t, "rr-a0")
				a1DSN, a1 := registerFakeNode(t, "rr-a1")
				m1DSN, _ := registerFakeNode(t, "rr-m1")
				b0DSN, b0 := registerFakeNode(t, "rr-b0")
				b1DSN, b1 := registerFakeNode(t, "rr-b1")

				r, err := sqlflux.New(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{
						{Nodes: []sqlflux.NodeConfig{
							{DSN: m0DSN, Role: sqlflux.RoleMaster},
							{DSN: a0DSN, Role: sqlflux.RoleSlave},
							{DSN: a1DSN, Role: sqlflux.RoleSlave},
						}},
						{Nodes: []sqlflux.NodeConfig{
							{DSN: m1DSN, Role: sqlflux.RoleMaster},
							{DSN: b0DSN, Role: sqlflux.RoleSlave},
							{DSN: b1DSN, Role: sqlflux.RoleSlave},
						}},
					},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				s0, err := r.ShardIndex(0)
				if err != nil {
					t.Fatalf("ShardIndex(0) failed: %v", err)
				}
				s1, err := r.ShardIndex(1)
				if err != nil {
					t.Fatalf("ShardIndex(1) failed: %v", err)
				}
				for range 20 {
					for _, sc := range []sqlflux.ShardClient{s0, s1} {
						rows, qErr := sc.QueryContext(context.Background(), "SELECT 1")
						if qErr != nil {
							t.Fatalf("QueryContext failed: %v", qErr)
						}
						if closeErr := rows.Close(); closeErr != nil {
							t.Fatalf("rows.Close() failed: %v", closeErr)
						}
					}
				}
				if a0.queryCount.Load() != 10 || a1.queryCount.Load() != 10 {
					t.Fatalf("shard 0 replicas skewed: a0=%d a1=%d, want 10/10", a0.queryCount.Load(), a1.queryCount.Load())
				}
				if b0.queryCount.Load() != 10 || b1.queryCount.Load() != 10 {
					t.Fatalf("shard 1 replicas skewed: b0=%d b1=%d, want 10/10", b0.queryCount.Load(), b1.queryCount.Load())
				}
			},
		},
		{
			name: "static multi-node topology fails fast on 0 or >1 masters in New and UpdateShards",
			run: func(t *testing.T) {
				n1DSN, _ := registerFakeNode(t, "st-n1")
				n2DSN, _ := registerFakeNode(t, "st-n2")

				_, err := sqlflux.New(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: n1DSN, Role: sqlflux.RoleSlave},
							{DSN: n2DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if !errors.Is(err, sqlflux.ErrInvalidConfig) {
					t.Fatalf("New(0 static masters) = %v, want ErrInvalidConfig", err)
				}

				_, err = sqlflux.New(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: n1DSN, Role: sqlflux.RoleMaster},
							{DSN: n2DSN, Role: sqlflux.RoleMaster},
						},
					}},
				})
				if !errors.Is(err, sqlflux.ErrInvalidConfig) {
					t.Fatalf("New(2 static masters) = %v, want ErrInvalidConfig", err)
				}

				// Valid router rejects invalid static UpdateShards without modifying live topology.
				r, err := sqlflux.New(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: n1DSN, Role: sqlflux.RoleMaster},
							{DSN: n2DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New(valid static) failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if updErr := r.UpdateShards(context.Background(), []sqlflux.ShardConfig{{
					Nodes: []sqlflux.NodeConfig{
						{DSN: n1DSN, Role: sqlflux.RoleMaster},
						{DSN: n2DSN, Role: sqlflux.RoleMaster},
					},
				}}); !errors.Is(updErr, sqlflux.ErrInvalidConfig) {
					t.Fatalf("UpdateShards(2 static masters) = %v, want ErrInvalidConfig", updErr)
				}
			},
		},
		{
			name: "static single-master does not futilely retry read-only error on the same node",
			run: func(t *testing.T) {
				mDSN, m := registerFakeNode(t, "st-ro-m")
				sDSN, _ := registerFakeNode(t, "st-ro-s")
				m.mu.Lock()
				m.execErr = errors.New("ERROR: cannot execute INSERT in a read-only transaction (SQLSTATE 25006)")
				m.mu.Unlock()

				r, err := sqlflux.New(sqlflux.Config{
					DriverName:         fakeDriverName,
					MaxFailoverRetries: 3,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: sDSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); err == nil {
					t.Fatalf("expected read-only error")
				}
				if got := m.execCount.Load(); got != 1 {
					t.Fatalf("static master execCount = %d, want 1 (must not retry read-only on same static node)", got)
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

func BenchmarkRouterHotPath(b *testing.B) {
	fakeDriverOnce.Do(func() {
		sql.Register(fakeDriverName, fakeDriver{})
	})

	newBenchNode := func(name string) *sql.DB {
		dsn := fmt.Sprintf("fake://bench-%s/%d", name, time.Now().UnixNano())
		fakeRegistry.Store(dsn, &fakeNodeState{name: name})
		db, err := sql.Open(fakeDriverName, dsn)
		if err != nil {
			b.Fatal(err)
		}
		db.SetMaxOpenConns(64)
		db.SetMaxIdleConns(64)
		b.Cleanup(func() {
			if closeErr := db.Close(); closeErr != nil {
				b.Errorf("db.Close() failed: %v", closeErr)
			}
			fakeRegistry.Delete(dsn)
		})
		return db
	}

	r, err := sqlflux.New(sqlflux.Config{
		ShardStrategy: sqlflux.ShardStrategyConsistentHash,
		Shards: []sqlflux.ShardConfig{
			{
				ID: 1,
				Nodes: []sqlflux.NodeConfig{
					{DB: newBenchNode("s0-m"), Role: sqlflux.RoleMaster},
					{DB: newBenchNode("s0-s1"), Role: sqlflux.RoleSlave},
					{DB: newBenchNode("s0-s2"), Role: sqlflux.RoleSlave},
				},
			},
			{
				ID: 2,
				Nodes: []sqlflux.NodeConfig{
					{DB: newBenchNode("s1-m"), Role: sqlflux.RoleMaster},
					{DB: newBenchNode("s1-s1"), Role: sqlflux.RoleSlave},
					{DB: newBenchNode("s1-s2"), Role: sqlflux.RoleSlave},
				},
			},
		},
	}, sqlflux.WithBalancer(sqlflux.RandomBalancer()))
	if err != nil {
		b.Fatal(err)
	}
	defer mustCloseRouter(b, r)

	ctx := context.Background()
	shardedCtx := sqlflux.WithShard(ctx, "tenant-42")

	b.Run("ExecContext_Master", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := r.ExecContext(shardedCtx, "INSERT INTO t VALUES (1)"); err != nil {
					b.Fatal(err)
				}
			}
		})
	})

	b.Run("QueryContext_Slave", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				rows, err := r.QueryContext(shardedCtx, "SELECT id FROM users")
				if err != nil {
					b.Fatal(err)
				}
				if closeErr := rows.Close(); closeErr != nil {
					b.Fatal(closeErr)
				}
			}
		})
	})

	b.Run("DirectShard_QueryContext", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				rows, err := r.Shard("tenant-42").QueryContext(ctx, "SELECT id FROM users")
				if err != nil {
					b.Fatal(err)
				}
				if closeErr := rows.Close(); closeErr != nil {
					b.Fatal(closeErr)
				}
			}
		})
	})
}
