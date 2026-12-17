package sqlflux_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shohratd15/sqlflux"
)

// --- Dynamic multi-dialect fake SQL driver for failover, lag, split-brain & reload tests ---

var (
	haDriverOnce sync.Once
	haRegistry   sync.Map // dsn -> *haNodeState
)

const haDriverName = "sqlflux_ha_fake"

type haNodeState struct {
	name string

	mu                 sync.RWMutex
	down               bool
	inRecovery         bool          // PostgreSQL pg_is_in_recovery() / MySQL @@read_only
	lagSeconds         float64       // Replication lag in seconds
	denyWalReceiver    bool          // Simulate PG restricted stats permissions
	mysqlLegacyStatus  bool          // Fail SHOW REPLICA STATUS, succeed SHOW SLAVE STATUS
	mysqlStoppedRepl   bool          // Simulate Replica_IO_Running = "No", Seconds_Behind_Source = NULL
	chReadonlyTables   int64         // ClickHouse system.replicas is_readonly count
	execErr            error         // Custom write error override
	queryErr           error         // Custom read error override
	probeDelay         time.Duration // Optional probe latency to test coalescing
	failWritesWhenSlav bool          // Automatically return PG SQLSTATE 25006 when inRecovery=true

	execCount  atomic.Int64
	queryCount atomic.Int64
	probeCount atomic.Int64
	closeCount atomic.Int64
}

func (s *haNodeState) setRole(isSlave bool) {
	s.mu.Lock()
	s.inRecovery = isSlave
	s.mu.Unlock()
}

func (s *haNodeState) setDown(down bool) {
	s.mu.Lock()
	s.down = down
	s.mu.Unlock()
}

func (s *haNodeState) setLag(d time.Duration) {
	s.mu.Lock()
	s.lagSeconds = d.Seconds()
	s.mu.Unlock()
}

func (s *haNodeState) setExecErr(err error) {
	s.mu.Lock()
	s.execErr = err
	s.mu.Unlock()
}

func (s *haNodeState) setCHReadonly(n int64) {
	s.mu.Lock()
	s.chReadonlyTables = n
	s.mu.Unlock()
}

func registerHANode(t *testing.T, name string, isSlave bool) (string, *haNodeState) {
	t.Helper()
	haDriverOnce.Do(func() {
		sql.Register(haDriverName, haDriver{})
	})
	dsn := fmt.Sprintf("postgres://app:secret@%s:5432/app?id=%d", name, time.Now().UnixNano())
	st := &haNodeState{
		name:               name,
		inRecovery:         isSlave,
		failWritesWhenSlav: true,
	}
	haRegistry.Store(dsn, st)
	t.Cleanup(func() {
		haRegistry.Delete(dsn)
	})
	return dsn, st
}

type haDriver struct{}

func (haDriver) Open(dsn string) (driver.Conn, error) {
	raw, ok := haRegistry.Load(dsn)
	if !ok {
		return nil, fmt.Errorf("unknown ha dsn: %s", dsn)
	}
	return &haConn{state: raw.(*haNodeState)}, nil
}

type haConn struct {
	state *haNodeState
}

func (c *haConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *haConn) Begin() (driver.Tx, error)           { return haTx{}, nil }
func (c *haConn) Close() error {
	c.state.closeCount.Add(1)
	return nil
}

func (c *haConn) ExecContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.mu.RLock()
	down := c.state.down
	inRecovery := c.state.inRecovery
	execErr := c.state.execErr
	failRO := c.state.failWritesWhenSlav
	c.state.mu.RUnlock()

	c.state.execCount.Add(1)
	if down {
		return nil, driver.ErrBadConn
	}
	if execErr != nil {
		return nil, execErr
	}
	if failRO && inRecovery {
		return nil, errors.New("ERROR: cannot execute INSERT in a read-only transaction (SQLSTATE 25006)")
	}
	return driver.RowsAffected(1), nil
}

func (c *haConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.state.mu.RLock()
	down := c.state.down
	inRecovery := c.state.inRecovery
	lagSec := c.state.lagSeconds
	denyWal := c.state.denyWalReceiver
	mysqlLegacy := c.state.mysqlLegacyStatus
	mysqlStopped := c.state.mysqlStoppedRepl
	chRO := c.state.chReadonlyTables
	queryErr := c.state.queryErr
	probeDelay := c.state.probeDelay
	c.state.mu.RUnlock()

	q := strings.ToLower(strings.TrimSpace(query))

	// Intercept role & lag detector queries.
	switch {
	case strings.Contains(q, "pg_is_in_recovery"):
		if probeDelay > 0 {
			time.Sleep(probeDelay)
		}
		c.state.probeCount.Add(1)
		if down {
			return nil, errors.New("dial tcp: connection refused")
		}
		return &haRows{cols: []string{"pg_is_in_recovery"}, row: []driver.Value{inRecovery}}, nil

	case strings.Contains(q, "pg_last_xact_replay_timestamp"):
		if down {
			return nil, errors.New("dial tcp: connection refused")
		}
		if denyWal && strings.Contains(q, "pg_stat_wal_receiver") {
			return nil, errors.New("permission denied for view pg_stat_wal_receiver")
		}
		return &haRows{cols: []string{"lag"}, row: []driver.Value{lagSec}}, nil

	case strings.Contains(q, "@@read_only") || strings.Contains(q, "@@innodb_read_only"):
		c.state.probeCount.Add(1)
		if down {
			return nil, errors.New("dial tcp: connection refused")
		}
		var ro int64
		if inRecovery {
			ro = 1
		}
		return &haRows{cols: []string{"ro"}, row: []driver.Value{ro}}, nil

	case q == "show replica status":
		if down {
			return nil, errors.New("dial tcp: connection refused")
		}
		if mysqlLegacy {
			return nil, errors.New("You have an error in your SQL syntax near 'REPLICA STATUS'")
		}
		if mysqlStopped {
			return &haRows{
				cols: []string{"Replica_IO_Running", "Replica_SQL_Running", "Seconds_Behind_Source"},
				row:  []driver.Value{"No", "Yes", nil},
			}, nil
		}
		return &haRows{
			cols: []string{"Replica_IO_Running", "Replica_SQL_Running", "Seconds_Behind_Source"},
			row:  []driver.Value{"Yes", "Yes", fmt.Sprintf("%.2f", lagSec)},
		}, nil

	case q == "show slave status":
		if down {
			return nil, errors.New("dial tcp: connection refused")
		}
		return &haRows{
			cols: []string{"Slave_IO_Running", "Slave_SQL_Running", "Seconds_Behind_Master"},
			row:  []driver.Value{"Yes", "Yes", fmt.Sprintf("%.2f", lagSec)},
		}, nil

	case q == "select 1":
		c.state.probeCount.Add(1)
		if down {
			return nil, errors.New("dial tcp: connection refused")
		}
		return &haRows{cols: []string{"1"}, row: []driver.Value{int64(1)}}, nil

	case strings.Contains(q, "countif(is_readonly"):
		if down {
			return nil, errors.New("dial tcp: connection refused")
		}
		return &haRows{cols: []string{"cnt"}, row: []driver.Value{chRO}}, nil

	case strings.Contains(q, "max(absolute_delay)"):
		if down {
			return nil, errors.New("dial tcp: connection refused")
		}
		return &haRows{cols: []string{"lag"}, row: []driver.Value{lagSec}}, nil
	}

	// Normal application query.
	c.state.queryCount.Add(1)
	if down {
		return nil, driver.ErrBadConn
	}
	if queryErr != nil {
		return nil, queryErr
	}
	return &haRows{cols: []string{"node"}, row: []driver.Value{c.state.name}}, nil
}

type haTx struct{}

func (haTx) Commit() error   { return nil }
func (haTx) Rollback() error { return nil }

type haRows struct {
	cols []string
	row  []driver.Value
	done bool
}

func (r *haRows) Columns() []string { return r.cols }
func (r *haRows) Close() error      { return nil }
func (r *haRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.row)
	return nil
}

func mustCloseRouter(tb testing.TB, r *sqlflux.Router) {
	tb.Helper()
	if err := r.Close(context.Background()); err != nil {
		tb.Errorf("Router.Close() failed: %v", err)
	}
}

func mustCloseDB(tb testing.TB, db *sql.DB) {
	tb.Helper()
	if err := db.Close(); err != nil {
		tb.Errorf("sql.DB.Close() failed: %v", err)
	}
}

// --- Table-Driven Tests ---

func TestRoleDetectors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		detector   sqlflux.RoleDetector
		setup      func(*haNodeState)
		wantRole   sqlflux.NodeRole
		wantLag    time.Duration
		wantErr    bool
		wantLagErr bool
	}{
		{
			name:     "Postgres master with 0 lag",
			detector: sqlflux.PostgresRoleDetector(),
			setup:    func(s *haNodeState) { s.setRole(false); s.setLag(0) },
			wantRole: sqlflux.RoleMaster,
			wantLag:  0,
		},
		{
			name:     "Postgres slave with 750ms lag",
			detector: sqlflux.PostgresRoleDetector(),
			setup:    func(s *haNodeState) { s.setRole(true); s.setLag(750 * time.Millisecond) },
			wantRole: sqlflux.RoleSlave,
			wantLag:  750 * time.Millisecond,
		},
		{
			name:     "Postgres slave falls back when pg_stat_wal_receiver denied",
			detector: sqlflux.PostgresRoleDetector(),
			setup: func(s *haNodeState) {
				s.setRole(true)
				s.setLag(2 * time.Second)
				s.mu.Lock()
				s.denyWalReceiver = true
				s.mu.Unlock()
			},
			wantRole: sqlflux.RoleSlave,
			wantLag:  2 * time.Second,
		},
		{
			name:     "MySQL / Aurora master",
			detector: sqlflux.MySQLRoleDetector(),
			setup:    func(s *haNodeState) { s.setRole(false) },
			wantRole: sqlflux.RoleMaster,
			wantLag:  0,
		},
		{
			name:     "MySQL 8 slave with SHOW REPLICA STATUS lag",
			detector: sqlflux.MySQLRoleDetector(),
			setup:    func(s *haNodeState) { s.setRole(true); s.setLag(1500 * time.Millisecond) },
			wantRole: sqlflux.RoleSlave,
			wantLag:  1500 * time.Millisecond,
		},
		{
			name:     "MySQL legacy slave falls back to SHOW SLAVE STATUS",
			detector: sqlflux.MySQLRoleDetector(),
			setup: func(s *haNodeState) {
				s.setRole(true)
				s.setLag(3 * time.Second)
				s.mu.Lock()
				s.mysqlLegacyStatus = true
				s.mu.Unlock()
			},
			wantRole: sqlflux.RoleSlave,
			wantLag:  3 * time.Second,
		},
		{
			name:     "MySQL stopped replica with NULL Seconds_Behind_Source returns lag error",
			detector: sqlflux.MySQLRoleDetector(),
			setup: func(s *haNodeState) {
				s.setRole(true)
				s.mu.Lock()
				s.mysqlStoppedRepl = true
				s.mu.Unlock()
			},
			wantRole:   sqlflux.RoleSlave,
			wantLagErr: true,
		},
		{
			name:     "ClickHouse healthy peer with 200ms delay",
			detector: sqlflux.ClickHouseRoleDetector(),
			setup:    func(s *haNodeState) { s.setCHReadonly(0); s.setLag(200 * time.Millisecond) },
			wantRole: sqlflux.RoleMaster,
			wantLag:  200 * time.Millisecond,
		},
		{
			name:     "ClickHouse readonly Keeper-disconnected node returns error",
			detector: sqlflux.ClickHouseRoleDetector(),
			setup:    func(s *haNodeState) { s.setCHReadonly(2) },
			wantRole: sqlflux.RoleUnknown,
			wantErr:  true,
		},
		{
			name: "CustomRoleDetector delegates to callbacks",
			detector: sqlflux.CustomRoleDetector(
				func(context.Context, *sql.DB) (sqlflux.NodeRole, error) { return sqlflux.RoleSlave, nil },
				func(context.Context, *sql.DB) (time.Duration, error) { return 400 * time.Millisecond, nil },
			),
			setup:    func(*haNodeState) {},
			wantRole: sqlflux.RoleSlave,
			wantLag:  400 * time.Millisecond,
		},
		{
			name:     "StaticRoleDetector executes zero queries",
			detector: sqlflux.StaticRoleDetector(),
			setup:    func(*haNodeState) {},
			wantRole: sqlflux.RoleUnknown,
			wantLag:  0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dsn, st := registerHANode(t, "det-"+t.Name(), false)
			tc.setup(st)

			db, err := sql.Open(haDriverName, dsn)
			if err != nil {
				t.Fatalf("sql.Open failed: %v", err)
			}
			defer mustCloseDB(t, db)

			role, err := tc.detector.DetectRole(context.Background(), db)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("DetectRole failed: %v", err)
			}
			if role != tc.wantRole {
				t.Fatalf("DetectRole() = %v, want %v", role, tc.wantRole)
			}

			lag, err := tc.detector.ReplicationLag(context.Background(), db)
			if tc.wantLagErr {
				if err == nil {
					t.Fatalf("expected ReplicationLag error, got nil (lag=%v)", lag)
				}
				return
			}
			if err != nil {
				t.Fatalf("ReplicationLag failed: %v", err)
			}
			if lag != tc.wantLag {
				t.Fatalf("ReplicationLag() = %v, want %v", lag, tc.wantLag)
			}
		})
	}
}

func TestReactiveFailoverAndWriteRetrySafety(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "SQLSTATE 25006 demotion triggers reactive rediscovery and transparent retry on new Master",
			run: func(t *testing.T) {
				n1DSN, n1 := registerHANode(t, "pg-1", false) // starts Master
				n2DSN, n2 := registerHANode(t, "pg-2", true)  // starts Slave

				var failoverCount atomic.Int64
				var roleChangeCount atomic.Int64
				var newMasterLabel atomic.Value

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName:          haDriverName,
						HealthCheckInterval: 0, // Disable background ticker to test pure reactive failover!
						Shards: []sqlflux.ShardConfig{{
							Nodes: []sqlflux.NodeConfig{{DSN: n1DSN}, {DSN: n2DSN}},
						}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(0),
					sqlflux.WithHooks(sqlflux.Hooks{
						OnFailover: func(_ int, newMaster string) {
							failoverCount.Add(1)
							newMasterLabel.Store(newMaster)
						},
						OnRoleChange: func(_ int, _ string, _, _ sqlflux.NodeRole) {
							roleChangeCount.Add(1)
						},
					}),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				// Simulate Patroni/RDS leader switch: pg-1 demotes to Slave, pg-2 promotes to Master.
				n1.setRole(true)
				n2.setRole(false)

				// Write hits demoted pg-1 (SQLSTATE 25006), rediscovers pg-2 as Master, retries and succeeds!
				if _, err := r.ExecContext(context.Background(), "INSERT INTO orders VALUES (1)"); err != nil {
					t.Fatalf("reactive failover write failed: %v", err)
				}

				if n2.execCount.Load() != 1 {
					t.Fatalf("expected 1 write on newly promoted pg-2, got %d", n2.execCount.Load())
				}
				if r.Stats().FailoverEvents != 1 || failoverCount.Load() != 1 {
					t.Fatalf("expected 1 failover event, got stats=%d hook=%d", r.Stats().FailoverEvents, failoverCount.Load())
				}
				if gotLabel, _ := newMasterLabel.Load().(string); strings.Contains(gotLabel, "secret") {
					t.Fatalf("hook leaked password in newMaster label: %q", gotLabel)
				}
				if roleChangeCount.Load() < 2 {
					t.Fatalf("expected role change hooks to fire, got %d", roleChangeCount.Load())
				}
			},
		},
		{
			name: "ambiguous post-send io.EOF triggers rediscovery without blindly replaying write",
			run: func(t *testing.T) {
				n1DSN, n1 := registerHANode(t, "eof-1", false)
				n2DSN, n2 := registerHANode(t, "eof-2", true)

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: n1DSN}, {DSN: n2DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(0),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				// Inject ambiguous post-send EOF on old Master while n2 has already been promoted.
				n1.setExecErr(io.EOF)
				n1.setRole(true)
				n2.setRole(false)

				// First write MUST return io.EOF (no blind duplicate replay on n2!).
				if _, err := r.ExecContext(context.Background(), "INSERT INTO payments VALUES (1)"); !errors.Is(err, io.EOF) {
					t.Fatalf("expected io.EOF without write replay, got %v", err)
				}
				if n2.execCount.Load() != 0 {
					t.Fatalf("ambiguous io.EOF must NOT replay write on n2, got execCount=%d", n2.execCount.Load())
				}

				// Subsequent write immediately hits newly discovered Master n2!
				if _, err := r.ExecContext(context.Background(), "INSERT INTO payments VALUES (2)"); err != nil {
					t.Fatalf("subsequent write after EOF rediscovery failed: %v", err)
				}
				if n2.execCount.Load() != 1 {
					t.Fatalf("expected subsequent write on n2, got %d", n2.execCount.Load())
				}
			},
		},
		{
			name: "concurrent write failures coalesce into minimal probes under race detector",
			run: func(t *testing.T) {
				n1DSN, n1 := registerHANode(t, "sf-1", false)
				n2DSN, n2 := registerHANode(t, "sf-2", true)

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: n1DSN}, {DSN: n2DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(0),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				// Reset probe counter and add slight delay so concurrent callers overlap on singleflight.
				n1.probeCount.Store(0)
				n1.mu.Lock()
				n1.probeDelay = 25 * time.Millisecond
				n1.mu.Unlock()
				n1.setRole(true)
				n2.setRole(false)

				const workers = 16
				var wg sync.WaitGroup
				errCh := make(chan error, workers)
				for range workers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						_, execErr := r.ExecContext(context.Background(), "INSERT INTO events VALUES (1)")
						errCh <- execErr
					}()
				}
				wg.Wait()
				close(errCh)

				for execErr := range errCh {
					if execErr != nil {
						t.Fatalf("concurrent failover write failed: %v", execErr)
					}
				}
				// Coalescing ensures far fewer than 16 discovery probes ran.
				if probes := n1.probeCount.Load(); probes > 4 {
					t.Fatalf("expected coalesced probes <= 4, got %d", probes)
				}
			},
		},
		{
			name: "DisableFailoverRetry disables both reactive rediscovery and write retries",
			run: func(t *testing.T) {
				n1DSN, n1 := registerHANode(t, "dfr-1", false)
				n2DSN, n2 := registerHANode(t, "dfr-2", true)

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: n1DSN}, {DSN: n2DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(0),
					sqlflux.WithRetryOnFailover(false),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				n1.probeCount.Store(0)
				n2.probeCount.Store(0)
				n1.setRole(true)
				n2.setRole(false)

				if _, err := r.ExecContext(context.Background(), "INSERT INTO orders VALUES (1)"); err == nil {
					t.Fatalf("expected write error when DisableFailoverRetry is true")
				}
				if n1.probeCount.Load() != 0 || n2.probeCount.Load() != 0 {
					t.Fatalf("expected 0 reactive probes when DisableFailoverRetry=true, got n1=%d n2=%d",
						n1.probeCount.Load(), n2.probeCount.Load())
				}
				if n2.execCount.Load() != 0 {
					t.Fatalf("expected 0 retries on n2 when DisableFailoverRetry=true, got %d", n2.execCount.Load())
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

func TestHealthCheckerLagSplitBrainAndHookPanic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "MaxReplicationLag evicts lagging replica and restores it once caught up",
			run: func(t *testing.T) {
				mDSN, _ := registerHANode(t, "lag-m", false)
				s1DSN, s1 := registerHANode(t, "lag-s1", true)
				s2DSN, _ := registerHANode(t, "lag-s2", true)
				s1.setLag(2 * time.Second) // exceeds 500ms threshold

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName:        haDriverName,
						MaxReplicationLag: 500 * time.Millisecond,
						Shards:            []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: mDSN}, {DSN: s1DSN}, {DSN: s2DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(25*time.Millisecond),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				// All reads must go only to healthy lag-s2.
				for range 6 {
					var got string
					if err := r.QueryRowContext(context.Background(), "SELECT id FROM orders").Scan(&got); err != nil {
						t.Fatalf("read failed: %v", err)
					}
					if got != "lag-s2" {
						t.Fatalf("expected reads only on lag-s2 while lag-s1 is evicted, got %q", got)
					}
				}
				// Wait across multiple HealthCheckInterval ticks to confirm LagEvictions is edge-triggered.
				time.Sleep(80 * time.Millisecond)
				if got := r.Stats().LagEvictions; got != 1 {
					t.Fatalf("LagEvictions = %d, want 1 (edge-triggered, not per-tick)", got)
				}

				// Replica catches up -> background HealthChecker restores lag-s1.
				s1.setLag(50 * time.Millisecond)
				deadline := time.Now().Add(500 * time.Millisecond)
				restored := false
				for time.Now().Before(deadline) {
					var got string
					if err := r.QueryRowContext(context.Background(), "SELECT id FROM orders").Scan(&got); err == nil && got == "lag-s1" {
						restored = true
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				if !restored {
					t.Fatalf("expected lag-s1 to return to rotation after lag recovered")
				}
			},
		},
		{
			name: "Split-Brain blocks writes with ErrSplitBrain and recovers once resolved",
			run: func(t *testing.T) {
				m1DSN, _ := registerHANode(t, "sb-m1", false)
				m2DSN, m2 := registerHANode(t, "sb-m2", false) // Dual master!

				var sbHookFired atomic.Int64
				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: m1DSN}, {DSN: m2DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(25*time.Millisecond),
					sqlflux.WithHooks(sqlflux.Hooks{
						OnSplitBrain: func(_ int, masters []string) {
							if len(masters) == 2 {
								sbHookFired.Add(1)
							}
						},
					}),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); !errors.Is(err, sqlflux.ErrSplitBrain) {
					t.Fatalf("expected ErrSplitBrain, got %v", err)
				}
				// Wait across multiple HealthCheckInterval ticks to confirm OnSplitBrain is edge-triggered.
				time.Sleep(80 * time.Millisecond)
				if got := sbHookFired.Load(); got != 1 {
					t.Fatalf("OnSplitBrain fired %d times, want 1 (edge-triggered, not per-tick)", got)
				}

				// Resolve split-brain by demoting m2 -> writes recover automatically.
				m2.setRole(true)
				deadline := time.Now().Add(500 * time.Millisecond)
				recovered := false
				for time.Now().Before(deadline) {
					if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (2)"); err == nil {
						recovered = true
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				if !recovered {
					t.Fatalf("expected writes to recover after split-brain resolved")
				}
			},
		},
		{
			name: "panicking user hooks are recovered without crashing HealthChecker",
			run: func(t *testing.T) {
				n1DSN, n1 := registerHANode(t, "panic-1", false)
				n2DSN, n2 := registerHANode(t, "panic-2", true)

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: n1DSN}, {DSN: n2DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(20*time.Millisecond),
					sqlflux.WithHooks(sqlflux.Hooks{
						OnRoleChange: func(int, string, sqlflux.NodeRole, sqlflux.NodeRole) {
							panic("boom in OnRoleChange")
						},
						OnFailover: func(int, string) {
							panic("boom in OnFailover")
						},
					}),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				n1.setRole(true)
				n2.setRole(false)

				deadline := time.Now().Add(500 * time.Millisecond)
				ok := false
				for time.Now().Before(deadline) {
					if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); err == nil && n2.execCount.Load() > 0 {
						ok = true
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				if !ok {
					t.Fatalf("HealthChecker stopped working after hook panic")
				}
			},
		},
		{
			name: "partial availability startup succeeds with 1 of 3 nodes down, fails if all down",
			run: func(t *testing.T) {
				mDSN, _ := registerHANode(t, "pa-m", false)
				s1DSN, s1 := registerHANode(t, "pa-s1", true)
				s1.setDown(true)

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: mDSN}, {DSN: s1DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(0),
				)
				if err != nil {
					t.Fatalf("expected partial-availability startup to succeed, got %v", err)
				}
				mustCloseRouter(t, r)

				// All nodes down -> must return ErrNoAvailableNodes.
				d1DSN, d1 := registerHANode(t, "down-1", false)
				d1.setDown(true)
				_, err = sqlflux.New(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: d1DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(0),
				)
				if !errors.Is(err, sqlflux.ErrNoAvailableNodes) {
					t.Fatalf("all-nodes-down startup = %v, want ErrNoAvailableNodes", err)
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

func TestMultiPrimaryPeerMode(t *testing.T) {
	t.Parallel()

	p1DSN, p1 := registerHANode(t, "ch-1", false)
	p2DSN, p2 := registerHANode(t, "ch-2", false)
	p3DSN, p3 := registerHANode(t, "ch-3", false)
	p3.setCHReadonly(1) // Keeper disconnected -> unhealthy peer

	r, err := sqlflux.New(
		sqlflux.Config{
			DriverName:   haDriverName,
			MultiPrimary: true,
			Shards:       []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: p1DSN}, {DSN: p2DSN}, {DSN: p3DSN}}}},
		},
		sqlflux.WithDetector(sqlflux.ClickHouseRoleDetector()),
		sqlflux.WithHealthCheckInterval(0),
	)
	if err != nil {
		t.Fatalf("New(MultiPrimary) failed: %v", err)
	}
	defer mustCloseRouter(t, r)

	// Writes must balance across healthy peers p1 and p2 without SplitBrain, skipping p3.
	for range 10 {
		if _, err := r.ExecContext(context.Background(), "INSERT INTO metrics VALUES (1)"); err != nil {
			t.Fatalf("MultiPrimary write failed: %v", err)
		}
	}
	if p1.execCount.Load() == 0 || p2.execCount.Load() == 0 {
		t.Fatalf("expected writes balanced across p1 and p2, got p1=%d p2=%d", p1.execCount.Load(), p2.execCount.Load())
	}
	if p3.execCount.Load() != 0 {
		t.Fatalf("unhealthy ClickHouse peer p3 should receive 0 writes, got %d", p3.execCount.Load())
	}

	// Verify MultiPrimary write retry excludes failed peer even with StaticRoleDetector.
	t.Run("static MultiPrimary write retry excludes failed peer", func(t *testing.T) {
		sp1DSN, sp1 := registerHANode(t, "mp-1", false)
		sp2DSN, sp2 := registerHANode(t, "mp-2", false)
		sp1.setExecErr(driver.ErrBadConn)

		sr, srErr := sqlflux.New(
			sqlflux.Config{
				DriverName:   haDriverName,
				MultiPrimary: true,
				Shards:       []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: sp1DSN}, {DSN: sp2DSN}}}},
			},
			sqlflux.WithDetector(sqlflux.StaticRoleDetector()),
		)
		if srErr != nil {
			t.Fatalf("New(static MultiPrimary) failed: %v", srErr)
		}
		defer mustCloseRouter(t, sr)

		if _, execErr := sr.ExecContext(context.Background(), "INSERT INTO metrics VALUES (2)"); execErr != nil {
			t.Fatalf("MultiPrimary write retry failed: %v", execErr)
		}
		if sp2.execCount.Load() == 0 {
			t.Fatalf("expected retry to route to healthy peer sp2")
		}
	})
}

func TestUpdateShardsHotReload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "invalid config rejected without affecting live traffic",
			run: func(t *testing.T) {
				mDSN, _ := registerHANode(t, "hr-inv-m", false)
				r, err := sqlflux.New(sqlflux.Config{
					DriverName: haDriverName,
					Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: mDSN, Role: sqlflux.RoleMaster}}}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if err := r.UpdateShards(context.Background(), nil); !errors.Is(err, sqlflux.ErrInvalidConfig) {
					t.Fatalf("UpdateShards(nil) = %v, want ErrInvalidConfig", err)
				}
				if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); err != nil {
					t.Fatalf("live traffic broke after rejected UpdateShards: %v", err)
				}
			},
		},
		{
			name: "hot reload reuses unchanged pool, closes retired owned pool, and keeps Stats monotonic",
			run: func(t *testing.T) {
				mDSN, mState := registerHANode(t, "hr-m", false)
				s1DSN, s1State := registerHANode(t, "hr-s1", true)
				s2DSN, _ := registerHANode(t, "hr-s2", true)

				r, err := sqlflux.New(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: mDSN}, {DSN: s1DSN}}}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(0),
				)
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				// Execute queries on Master and s1 before reload.
				if _, execErr := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); execErr != nil {
					t.Fatalf("pre-reload write failed: %v", execErr)
				}
				var got string
				if scanErr := r.QueryRowContext(context.Background(), "SELECT id FROM orders").Scan(&got); scanErr != nil || got != "hr-s1" {
					t.Fatalf("pre-reload read = (%q, %v), want hr-s1", got, scanErr)
				}
				beforeStats := r.Stats()

				// Replace s1 with s2 while keeping mDSN unchanged.
				err = r.UpdateShards(context.Background(), []sqlflux.ShardConfig{
					{Nodes: []sqlflux.NodeConfig{{DSN: mDSN}, {DSN: s2DSN}}},
				})
				if err != nil {
					t.Fatalf("UpdateShards failed: %v", err)
				}

				if mState.closeCount.Load() != 0 {
					t.Fatalf("unchanged Master pool must be reused, not closed (closeCount=%d)", mState.closeCount.Load())
				}
				if s1State.closeCount.Load() == 0 {
					t.Fatalf("retired owned Slave s1 pool must be closed on UpdateShards")
				}

				// Reads now hit s2, and Stats() stays monotonic (includes archived s1 queries!).
				if err := r.QueryRowContext(context.Background(), "SELECT id FROM orders").Scan(&got); err != nil || got != "hr-s2" {
					t.Fatalf("post-reload read = (%q, %v), want hr-s2", got, err)
				}
				afterStats := r.Stats()
				if afterStats.SlaveQueries <= beforeStats.SlaveQueries {
					t.Fatalf("Stats().SlaveQueries did not stay monotonic: before=%d after=%d", beforeStats.SlaveQueries, afterStats.SlaveQueries)
				}
			},
		},
		{
			name: "UpdateShards on closed router returns ErrClosed",
			run: func(t *testing.T) {
				mDSN, _ := registerHANode(t, "hr-closed", false)
				r, err := sqlflux.New(sqlflux.Config{
					DriverName: haDriverName,
					Shards:     []sqlflux.ShardConfig{{Nodes: []sqlflux.NodeConfig{{DSN: mDSN, Role: sqlflux.RoleMaster}}}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				mustCloseRouter(t, r)

				if err := r.UpdateShards(context.Background(), []sqlflux.ShardConfig{
					{Nodes: []sqlflux.NodeConfig{{DSN: mDSN, Role: sqlflux.RoleMaster}}},
				}); !errors.Is(err, sqlflux.ErrClosed) {
					t.Fatalf("UpdateShards after Close = %v, want ErrClosed", err)
				}
			},
		},
		{
			name: "UpdateShards applies updated Weight on reused DSN without closing pool",
			run: func(t *testing.T) {
				mDSN, _ := registerHANode(t, "w-m", false)
				s1DSN, s1 := registerHANode(t, "w-s1", true)
				s2DSN, s2 := registerHANode(t, "w-s2", true)

				r, err := sqlflux.New(sqlflux.Config{
					DriverName: haDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave, Weight: 1},
							{DSN: s2DSN, Role: sqlflux.RoleSlave, Weight: 1},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				// Update s1 Weight from 1 -> 3 while reusing both pools.
				err = r.UpdateShards(context.Background(), []sqlflux.ShardConfig{{
					Nodes: []sqlflux.NodeConfig{
						{DSN: mDSN, Role: sqlflux.RoleMaster},
						{DSN: s1DSN, Role: sqlflux.RoleSlave, Weight: 3},
						{DSN: s2DSN, Role: sqlflux.RoleSlave, Weight: 1},
					},
				}})
				if err != nil {
					t.Fatalf("UpdateShards(weight) failed: %v", err)
				}
				if s1.closeCount.Load() != 0 || s2.closeCount.Load() != 0 {
					t.Fatalf("reused slave pools must not be closed on Weight update")
				}

				counts := map[string]int{}
				for range 40 {
					var got string
					if scanErr := r.QueryRowContext(context.Background(), "SELECT id FROM orders").Scan(&got); scanErr != nil {
						t.Fatalf("read failed: %v", scanErr)
					}
					counts[got]++
				}
				if counts["w-s1"] != 30 || counts["w-s2"] != 10 {
					t.Fatalf("expected 30/10 weighted distribution after UpdateShards, got %v", counts)
				}
			},
		},
		{
			name: "concurrent UpdateShards and Close under race detector leaks zero pools",
			run: func(t *testing.T) {
				mDSN, _ := registerHANode(t, "rc-m", false)
				s1DSN, _ := registerHANode(t, "rc-s1", true)
				s2DSN, _ := registerHANode(t, "rc-s2", true)

				r, err := sqlflux.New(sqlflux.Config{
					DriverName: haDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}

				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					if updErr := r.UpdateShards(context.Background(), []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s2DSN, Role: sqlflux.RoleSlave},
						},
					}}); updErr != nil && !errors.Is(updErr, sqlflux.ErrClosed) {
						t.Errorf("unexpected UpdateShards error: %v", updErr)
					}
				}()
				go func() {
					defer wg.Done()
					if closeErr := r.Close(context.Background()); closeErr != nil {
						t.Errorf("Close() error: %v", closeErr)
					}
				}()
				wg.Wait()
			},
		},
		{
			name: "Stats remains strictly monotonic with zero double-counting during concurrent UpdateShards",
			run: func(t *testing.T) {
				mDSN, _ := registerHANode(t, "mono-m", false)
				s1DSN, _ := registerHANode(t, "mono-s1", true)
				s2DSN, _ := registerHANode(t, "mono-s2", true)

				r, err := sqlflux.New(sqlflux.Config{
					DriverName: haDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				// Pre-load counters so any 2x double-count window would immediately spike and drop.
				for range 50 {
					if _, execErr := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); execErr != nil {
						t.Fatalf("seed write failed: %v", execErr)
					}
				}

				stop := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					var prevMaster, prevSlave uint64
					for {
						select {
						case <-stop:
							return
						default:
							st := r.Stats()
							if st.MasterQueries < prevMaster {
								t.Errorf("MasterQueries decreased during UpdateShards: prev=%d cur=%d", prevMaster, st.MasterQueries)
							}
							if st.SlaveQueries < prevSlave {
								t.Errorf("SlaveQueries decreased during UpdateShards: prev=%d cur=%d", prevSlave, st.SlaveQueries)
							}
							prevMaster = st.MasterQueries
							prevSlave = st.SlaveQueries
						}
					}
				}()
				go func() {
					defer wg.Done()
					for range 20 {
						if _, execErr := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); execErr != nil {
							t.Errorf("concurrent write failed: %v", execErr)
						}
					}
				}()

				for i := range 10 {
					slaveDSN := s2DSN
					if i%2 == 1 {
						slaveDSN = s1DSN
					}
					if updErr := r.UpdateShards(context.Background(), []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: slaveDSN, Role: sqlflux.RoleSlave},
						},
					}}); updErr != nil {
						t.Fatalf("UpdateShards iter %d failed: %v", i, updErr)
					}
				}
				close(stop)
				wg.Wait()

				if got := r.Stats().MasterQueries; got != 70 {
					t.Fatalf("final MasterQueries = %d, want 70 (zero lost increments)", got)
				}
			},
		},
		{
			name: "static UpdateShards applies Master/Slave role swap while reusing pools",
			run: func(t *testing.T) {
				aDSN, a := registerHANode(t, "swap-a", false)
				bDSN, b := registerHANode(t, "swap-b", true)

				r, err := sqlflux.New(sqlflux.Config{
					DriverName: haDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: aDSN, Role: sqlflux.RoleMaster},
							{DSN: bDSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); err != nil {
					t.Fatalf("initial write failed: %v", err)
				}
				if a.execCount.Load() != 1 || b.execCount.Load() != 0 {
					t.Fatalf("before swap exec counts = (a=%d, b=%d), want (1, 0)", a.execCount.Load(), b.execCount.Load())
				}

				// Manual switchover: swap roles on the same DSNs.
				a.setRole(true)
				b.setRole(false)
				if err := r.UpdateShards(context.Background(), []sqlflux.ShardConfig{{
					Nodes: []sqlflux.NodeConfig{
						{DSN: aDSN, Role: sqlflux.RoleSlave},
						{DSN: bDSN, Role: sqlflux.RoleMaster},
					},
				}}); err != nil {
					t.Fatalf("UpdateShards(swap) failed: %v", err)
				}

				if _, err := r.ExecContext(context.Background(), "INSERT INTO t VALUES (2)"); err != nil {
					t.Fatalf("post-swap write failed: %v", err)
				}
				if b.execCount.Load() != 1 {
					t.Fatalf("after swap b.execCount = %d, want 1 (a=%d)", b.execCount.Load(), a.execCount.Load())
				}
				var readNode string
				if err := r.QueryRowContext(context.Background(), "SELECT id FROM orders").Scan(&readNode); err != nil {
					t.Fatalf("post-swap read failed: %v", err)
				}
				if readNode != "swap-a" {
					t.Fatalf("after swap read routed to %q, want swap-a", readNode)
				}
				if a.closeCount.Load() != 0 || b.closeCount.Load() != 0 {
					t.Fatalf("expected reused pools to stay open, got closes a=%d b=%d", a.closeCount.Load(), b.closeCount.Load())
				}
			},
		},
		{
			name: "UpdateShards preserves external DB pool sizing even when CloseExternalPools is true",
			run: func(t *testing.T) {
				extDSN, _ := registerHANode(t, "ext-pool", false)
				extDB, err := sql.Open(haDriverName, extDSN)
				if err != nil {
					t.Fatalf("sql.Open failed: %v", err)
				}
				extDB.SetMaxOpenConns(60)

				r, err := sqlflux.New(sqlflux.Config{
					DriverName:         haDriverName,
					CloseExternalPools: true,
					Pool:               sqlflux.PoolConfig{MaxOpenConns: 20},
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{{DB: extDB, Role: sqlflux.RoleMaster}},
					}},
				})
				if err != nil {
					t.Fatalf("New() failed: %v", err)
				}
				defer mustCloseRouter(t, r)

				if err := r.UpdateShards(context.Background(), []sqlflux.ShardConfig{{
					Nodes: []sqlflux.NodeConfig{{DB: extDB, Role: sqlflux.RoleMaster, Weight: 2}},
				}}); err != nil {
					t.Fatalf("UpdateShards failed: %v", err)
				}
				if got := extDB.Stats().MaxOpenConnections; got != 60 {
					t.Fatalf("external DB MaxOpenConnections overwritten to %d, want 60", got)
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
