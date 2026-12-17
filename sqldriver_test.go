package sqlflux_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/shohratd15/sqlflux"
)

func TestOpenDBRoutingShardingAndTransactions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "ExecContext, QueryContext, QueryRowContext, WithMaster, and WithShard route identically to Router",
			run: func(t *testing.T) {
				s0mDSN, s0m := registerFakeNode(t, "odb-s0-m")
				s0r1DSN, s0r1 := registerFakeNode(t, "odb-s0-r1")
				s0r2DSN, s0r2 := registerFakeNode(t, "odb-s0-r2")
				s1mDSN, s1m := registerFakeNode(t, "odb-s1-m")
				s1r1DSN, s1r1 := registerFakeNode(t, "odb-s1-r1")

				db, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{
						{
							ID: 0,
							Nodes: []sqlflux.NodeConfig{
								{DSN: s0mDSN, Role: sqlflux.RoleMaster},
								{DSN: s0r1DSN, Role: sqlflux.RoleSlave},
								{DSN: s0r2DSN, Role: sqlflux.RoleSlave},
							},
						},
						{
							ID: 1,
							Nodes: []sqlflux.NodeConfig{
								{DSN: s1mDSN, Role: sqlflux.RoleMaster},
								{DSN: s1r1DSN, Role: sqlflux.RoleSlave},
							},
						},
					},
				})
				if err != nil {
					t.Fatalf("OpenDB() failed: %v", err)
				}
				defer mustCloseDB(t, db)

				if err := db.PingContext(context.Background()); err != nil {
					t.Fatalf("PingContext failed: %v", err)
				}

				// Writes go to shard 0 Master by default.
				if _, err := db.ExecContext(context.Background(), "INSERT INTO users VALUES ($1)", "alice"); err != nil {
					t.Fatalf("ExecContext failed: %v", err)
				}
				if s0m.execCount.Load() != 1 || s1m.execCount.Load() != 0 {
					t.Fatalf("exec counts = (s0m=%d, s1m=%d), want (1, 0)", s0m.execCount.Load(), s1m.execCount.Load())
				}

				// Reads balance across shard 0 Slaves.
				for range 6 {
					var node string
					if err := db.QueryRowContext(context.Background(), "SELECT id FROM users").Scan(&node); err != nil {
						t.Fatalf("QueryRowContext failed: %v", err)
					}
					if node != "odb-s0-r1" && node != "odb-s0-r2" {
						t.Fatalf("read routed to %q, want shard 0 replica", node)
					}
				}
				if s0r1.queryCount.Load() != 3 || s0r2.queryCount.Load() != 3 {
					t.Fatalf("replica counts = (%d, %d), want (3, 3)", s0r1.queryCount.Load(), s0r2.queryCount.Load())
				}

				// WithMaster forces SELECT to Master.
				var got string
				if err := db.QueryRowContext(sqlflux.WithMaster(context.Background()), "SELECT id FROM users").Scan(&got); err != nil {
					t.Fatalf("WithMaster QueryRowContext failed: %v", err)
				}
				if got != "odb-s0-m" {
					t.Fatalf("WithMaster read routed to %q, want odb-s0-m", got)
				}

				// Locking read routes to Master.
				if err := db.QueryRowContext(context.Background(), "SELECT id FROM users FOR UPDATE").Scan(&got); err != nil {
					t.Fatalf("FOR UPDATE QueryRowContext failed: %v", err)
				}
				if got != "odb-s0-m" {
					t.Fatalf("FOR UPDATE routed to %q, want odb-s0-m", got)
				}

				// WithShardIndex routes to shard 1.
				s1Ctx := sqlflux.WithShardIndex(context.Background(), 1)
				if _, err := db.ExecContext(s1Ctx, "UPDATE users SET active = true"); err != nil {
					t.Fatalf("shard 1 ExecContext failed: %v", err)
				}
				if err := db.QueryRowContext(s1Ctx, "SELECT id FROM users").Scan(&got); err != nil {
					t.Fatalf("shard 1 QueryRowContext failed: %v", err)
				}
				if got != "odb-s1-r1" || s1m.execCount.Load() != 1 || s1r1.queryCount.Load() != 1 {
					t.Fatalf("shard 1 routing mismatch: got=%q s1m=%d s1r1=%d", got, s1m.execCount.Load(), s1r1.queryCount.Load())
				}
			},
		},
		{
			name: "BeginTx pins Master by default and Slave for ReadOnly transactions without WithMaster",
			run: func(t *testing.T) {
				mDSN, m := registerFakeNode(t, "tx-m")
				sDSN, s := registerFakeNode(t, "tx-s")

				db, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: sDSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("OpenDB() failed: %v", err)
				}
				defer mustCloseDB(t, db)

				// Default RW transaction pins Master for BOTH Exec and SELECT.
				tx, err := db.BeginTx(context.Background(), nil)
				if err != nil {
					t.Fatalf("BeginTx(nil) failed: %v", err)
				}
				if _, execErr := tx.ExecContext(context.Background(), "INSERT INTO orders VALUES (1)"); execErr != nil {
					t.Fatalf("tx.ExecContext failed: %v", execErr)
				}
				var got string
				if scanErr := tx.QueryRowContext(context.Background(), "SELECT id FROM orders").Scan(&got); scanErr != nil {
					t.Fatalf("tx.QueryRowContext failed: %v", scanErr)
				}
				if got != "tx-m" {
					t.Fatalf("SELECT inside RW tx routed to %q, want tx-m", got)
				}
				if commitErr := tx.Commit(); commitErr != nil {
					t.Fatalf("tx.Commit failed: %v", commitErr)
				}
				if m.txCount.Load() != 1 || s.txCount.Load() != 0 || s.queryCount.Load() != 0 {
					t.Fatalf("RW tx leaked to slave: m.tx=%d s.tx=%d s.q=%d", m.txCount.Load(), s.txCount.Load(), s.queryCount.Load())
				}

				// Explicit ReadOnly tx pins Slave (enabling PG RLS SET LOCAL reads on replicas).
				roTx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
				if err != nil {
					t.Fatalf("BeginTx(ReadOnly) failed: %v", err)
				}
				if _, execErr := roTx.ExecContext(context.Background(), "SELECT set_config('app.tenant', '1', true)"); execErr != nil {
					t.Fatalf("roTx.ExecContext failed: %v", execErr)
				}
				if scanErr := roTx.QueryRowContext(context.Background(), "SELECT id FROM invoices").Scan(&got); scanErr != nil {
					t.Fatalf("roTx.QueryRowContext failed: %v", scanErr)
				}
				if got != "tx-s" {
					t.Fatalf("SELECT inside ReadOnly tx routed to %q, want tx-s", got)
				}
				if rbErr := roTx.Rollback(); rbErr != nil {
					t.Fatalf("roTx.Rollback failed: %v", rbErr)
				}
				if s.readOnlyTxCount.Load() != 1 {
					t.Fatalf("expected readOnlyTxCount on slave = 1, got %d", s.readOnlyTxCount.Load())
				}

				// Serializable ReadOnly tx MUST still pin Master.
				serTx, err := db.BeginTx(context.Background(), &sql.TxOptions{
					ReadOnly:  true,
					Isolation: sql.LevelSerializable,
				})
				if err != nil {
					t.Fatalf("BeginTx(Serializable ReadOnly) failed: %v", err)
				}
				if rbErr := serTx.Rollback(); rbErr != nil {
					t.Fatalf("serTx.Rollback failed: %v", rbErr)
				}
				if m.txCount.Load() != 2 {
					t.Fatalf("expected serializable read-only tx on master (m.tx=2), got %d", m.txCount.Load())
				}
			},
		},
		{
			name: "virtual prepared statements load-balance across replicas and survive failover without pinning",
			run: func(t *testing.T) {
				n1DSN, n1 := registerHANode(t, "ps-1", false)
				n2DSN, n2 := registerHANode(t, "ps-2", true)
				n3DSN, n3 := registerHANode(t, "ps-3", true)

				db, err := sqlflux.OpenDB(
					sqlflux.Config{
						DriverName: haDriverName,
						Shards: []sqlflux.ShardConfig{{
							Nodes: []sqlflux.NodeConfig{{DSN: n1DSN}, {DSN: n2DSN}, {DSN: n3DSN}},
						}},
					},
					sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
					sqlflux.WithHealthCheckInterval(0),
				)
				if err != nil {
					t.Fatalf("OpenDB() failed: %v", err)
				}
				defer mustCloseDB(t, db)

				readStmt, err := db.PrepareContext(context.Background(), "SELECT id FROM items WHERE id = $1")
				if err != nil {
					t.Fatalf("PrepareContext(read) failed: %v", err)
				}
				defer func() {
					if closeErr := readStmt.Close(); closeErr != nil {
						t.Errorf("readStmt.Close() failed: %v", closeErr)
					}
				}()

				writeStmt, err := db.PrepareContext(context.Background(), "INSERT INTO items VALUES ($1)")
				if err != nil {
					t.Fatalf("PrepareContext(write) failed: %v", err)
				}
				defer func() {
					if closeErr := writeStmt.Close(); closeErr != nil {
						t.Errorf("writeStmt.Close() failed: %v", closeErr)
					}
				}()

				// Prepared SELECT balances across BOTH replicas (never pinned to one physical conn).
				seen := make(map[string]int)
				for range 6 {
					var node string
					if err := readStmt.QueryRowContext(context.Background(), 42).Scan(&node); err != nil {
						t.Fatalf("readStmt.QueryRowContext failed: %v", err)
					}
					seen[node]++
				}
				if seen["ps-2"] != 3 || seen["ps-3"] != 3 {
					t.Fatalf("prepared SELECT distribution = %v, want ps-2=3 ps-3=3", seen)
				}

				// WithMaster works per-call on the same prepared statement.
				var masterNode string
				if err := readStmt.QueryRowContext(sqlflux.WithMaster(context.Background()), 42).Scan(&masterNode); err != nil {
					t.Fatalf("readStmt with WithMaster failed: %v", err)
				}
				if masterNode != "ps-1" {
					t.Fatalf("readStmt(WithMaster) routed to %q, want ps-1", masterNode)
				}

				// Failover: demote ps-1 to replica, promote ps-2 to Master.
				// The ALREADY-PREPARED writeStmt must seamlessly failover to ps-2!
				n1.setRole(true)
				n2.setRole(false)
				if _, err := writeStmt.ExecContext(context.Background(), 100); err != nil {
					t.Fatalf("pre-prepared writeStmt failed across failover: %v", err)
				}
				if n2.execCount.Load() != 1 {
					t.Fatalf("expected failover writeStmt to execute on promoted ps-2, got n2.execCount=%d (n3=%d)",
						n2.execCount.Load(), n3.execCount.Load())
				}
			},
		},
		{
			name: "tx.StmtContext executes pre-prepared statements inside pinned tx without deadlock or cache poisoning",
			run: func(t *testing.T) {
				mDSN, m := registerFakeNode(t, "txstmt-m")
				sDSN, s := registerFakeNode(t, "txstmt-s")

				// MaxOpenConns=1 on Master proves tx.StmtContext reuses the pinned tx connection
				// rather than deadlocking on a second pool checkout!
				db, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster, Pool: &sqlflux.PoolConfig{MaxOpenConns: 1}},
							{DSN: sDSN, Role: sqlflux.RoleSlave, Pool: &sqlflux.PoolConfig{MaxOpenConns: 1}},
						},
					}},
				})
				if err != nil {
					t.Fatalf("OpenDB() failed: %v", err)
				}
				defer mustCloseDB(t, db)

				writeStmt, err := db.PrepareContext(context.Background(), "INSERT INTO ledger VALUES ($1)")
				if err != nil {
					t.Fatalf("PrepareContext(write) failed: %v", err)
				}
				defer func() {
					if closeErr := writeStmt.Close(); closeErr != nil {
						t.Errorf("writeStmt.Close() failed: %v", closeErr)
					}
				}()

				readStmt, err := db.PrepareContext(context.Background(), "SELECT id FROM ledger WHERE id = $1")
				if err != nil {
					t.Fatalf("PrepareContext(read) failed: %v", err)
				}
				defer func() {
					if closeErr := readStmt.Close(); closeErr != nil {
						t.Errorf("readStmt.Close() failed: %v", closeErr)
					}
				}()

				// Case A: warm stmt.css on the virtual conn first, then run inside BeginTx.
				if _, execErr := writeStmt.ExecContext(context.Background(), 1); execErr != nil {
					t.Fatalf("warm writeStmt failed: %v", execErr)
				}

				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				defer cancel()

				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx failed: %v", err)
				}
				if _, execErr := tx.StmtContext(ctx, writeStmt).ExecContext(ctx, 2); execErr != nil {
					t.Fatalf("tx.StmtContext(writeStmt) deadlocked or failed: %v", execErr)
				}
				// readStmt inside RW tx MUST execute on Master (never escape to Slave!).
				var node string
				if scanErr := tx.StmtContext(ctx, readStmt).QueryRowContext(ctx, 2).Scan(&node); scanErr != nil {
					t.Fatalf("tx.StmtContext(readStmt) failed: %v", scanErr)
				}
				if node != "txstmt-m" || s.queryCount.Load() != 0 {
					t.Fatalf("tx.StmtContext(readStmt) escaped transaction to %q (slave queries=%d)", node, s.queryCount.Load())
				}
				if commitErr := tx.Commit(); commitErr != nil {
					t.Fatalf("tx.Commit failed: %v", commitErr)
				}

				// Case B: after tx.Commit(), readStmt MUST still work outside transactions
				// (no poisoned closed txStmt cached in parentStmt.css) and route to Slave!
				for range 4 {
					if scanErr := readStmt.QueryRowContext(context.Background(), 2).Scan(&node); scanErr != nil {
						t.Fatalf("post-commit readStmt failed: %v", scanErr)
					}
					if node != "txstmt-s" {
						t.Fatalf("post-commit readStmt routed to %q, want txstmt-s", node)
					}
				}
				if m.execCount.Load() != 2 {
					t.Fatalf("master execCount = %d, want 2", m.execCount.Load())
				}
			},
		},
		{
			name: "OpenDB QueryRowContext transparently retries on alternate Slave after transport error",
			run: func(t *testing.T) {
				mDSN, _ := registerFakeNode(t, "qr-m")
				s1DSN, s1 := registerFakeNode(t, "qr-s1")
				s2DSN, s2 := registerFakeNode(t, "qr-s2")
				s1.setQueryErr(io.EOF)

				db, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
							{DSN: s2DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("OpenDB() failed: %v", err)
				}
				defer mustCloseDB(t, db)

				var got string
				if err := db.QueryRowContext(context.Background(), "SELECT 1").Scan(&got); err != nil {
					t.Fatalf("QueryRowContext retry failed: %v", err)
				}
				if got != "qr-s2" || s2.queryCount.Load() != 1 {
					t.Fatalf("expected transparent read retry onto qr-s2, got=%q s2.q=%d", got, s2.queryCount.Load())
				}
			},
		},
		{
			name: "outer database/sql does NOT double-retry driver.ErrBadConn behind Router",
			run: func(t *testing.T) {
				mDSN, m := registerFakeNode(t, "nobad-m")
				s1DSN, s1 := registerFakeNode(t, "nobad-s1")
				m.mu.Lock()
				m.execErr = driver.ErrBadConn
				m.mu.Unlock()
				s1.setQueryErr(driver.ErrBadConn)

				db, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName:           fakeDriverName,
					DisableReadRetry:     true,
					DisableFailoverRetry: true,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("OpenDB() failed: %v", err)
				}
				defer mustCloseDB(t, db)

				// Note: inner *sql.DB itself runs up to maxBadConnRetries(2)+1 = 3 attempts per call;
				// if outer *sql.DB ALSO saw driver.ErrBadConn it would multiply that by 3 (9 attempts!).
				if _, err := db.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); err == nil {
					t.Fatalf("expected error from master")
				}
				if got := m.execCount.Load(); got > 3 {
					t.Fatalf("master execCount = %d, want <= 3 (outer database/sql must not double-retry ErrBadConn)", got)
				}

				if _, err := db.QueryContext(context.Background(), "SELECT 1"); err == nil {
					t.Fatalf("expected error from slave")
				}
				if got := s1.queryCount.Load(); got > 3 {
					t.Fatalf("slave queryCount = %d, want <= 3 (outer database/sql must not double-retry ErrBadConn)", got)
				}
			},
		},
		{
			name: "Pool Sizing Sync aligns outer *sql.DB MaxOpenConns with aggregate inner node pools",
			run: func(t *testing.T) {
				mDSN, _ := registerFakeNode(t, "psync-m")
				s1DSN, _ := registerFakeNode(t, "psync-s1")
				s2DSN, _ := registerFakeNode(t, "psync-s2")

				// 1 Master (50 override) + 2 Slaves (25 default) => outer MaxOpenConns = 100.
				db, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName: fakeDriverName,
					Pool: sqlflux.PoolConfig{
						MaxOpenConns:    25,
						MaxIdleConns:    10,
						ConnMaxLifetime: 30 * time.Minute,
						ConnMaxIdleTime: 5 * time.Minute,
					},
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster, Pool: &sqlflux.PoolConfig{MaxOpenConns: 50, MaxIdleConns: 20}},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
							{DSN: s2DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("OpenDB() failed: %v", err)
				}
				defer mustCloseDB(t, db)

				if got := db.Stats().MaxOpenConnections; got != 100 {
					t.Fatalf("outer MaxOpenConnections = %d, want 100", got)
				}

				// If any node has unlimited MaxOpenConns (0), outer must stay unlimited (0).
				dbUnlimited, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName: fakeDriverName,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DSN: mDSN, Role: sqlflux.RoleMaster, Pool: &sqlflux.PoolConfig{MaxOpenConns: 0}},
							{DSN: s1DSN, Role: sqlflux.RoleSlave, Pool: &sqlflux.PoolConfig{MaxOpenConns: 25}},
						},
					}},
				})
				if err != nil {
					t.Fatalf("OpenDB(mixed unlimited) failed: %v", err)
				}
				defer mustCloseDB(t, dbUnlimited)

				if got := dbUnlimited.Stats().MaxOpenConnections; got != 0 {
					t.Fatalf("mixed-unlimited outer MaxOpenConnections = %d, want 0", got)
				}

				// External *sql.DB pool capacity (60) is respected without throttling to Config.Pool (25).
				extDB, err := sql.Open(fakeDriverName, mDSN)
				if err != nil {
					t.Fatalf("sql.Open external failed: %v", err)
				}
				defer mustCloseDB(t, extDB)
				extDB.SetMaxOpenConns(60)

				dbExt, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName: fakeDriverName,
					Pool:       sqlflux.PoolConfig{MaxOpenConns: 25},
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DB: extDB, Role: sqlflux.RoleMaster},
							{DSN: s1DSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("OpenDB(external) failed: %v", err)
				}
				defer mustCloseDB(t, dbExt)

				if got := dbExt.Stats().MaxOpenConnections; got != 85 {
					t.Fatalf("external+DSN outer MaxOpenConnections = %d, want 85 (60 + 25)", got)
				}
			},
		},
		{
			name: "db.Close shuts down owned pools, respects CloseExternalPools, and rejects subsequent calls",
			run: func(t *testing.T) {
				extDSN, extState := registerFakeNode(t, "ext-m")
				extDB, err := sql.Open(fakeDriverName, extDSN)
				if err != nil {
					t.Fatalf("sql.Open external failed: %v", err)
				}
				defer mustCloseDB(t, extDB)

				ownedDSN, ownedState := registerFakeNode(t, "owned-s")

				db, err := sqlflux.OpenDB(sqlflux.Config{
					DriverName:         fakeDriverName,
					CloseExternalPools: false,
					Shards: []sqlflux.ShardConfig{{
						Nodes: []sqlflux.NodeConfig{
							{DB: extDB, Role: sqlflux.RoleMaster},
							{DSN: ownedDSN, Role: sqlflux.RoleSlave},
						},
					}},
				})
				if err != nil {
					t.Fatalf("OpenDB() failed: %v", err)
				}

				// Warm both pools so physical connections exist before Close.
				if _, err := db.ExecContext(context.Background(), "INSERT INTO t VALUES (1)"); err != nil {
					t.Fatalf("warm master failed: %v", err)
				}
				var got string
				if err := db.QueryRowContext(context.Background(), "SELECT 1").Scan(&got); err != nil {
					t.Fatalf("warm slave failed: %v", err)
				}

				if err := db.Close(); err != nil {
					t.Fatalf("db.Close() failed: %v", err)
				}
				if ownedState.closeCount.Load() == 0 {
					t.Fatalf("expected owned DSN pool to be closed on db.Close()")
				}
				if extState.closeCount.Load() != 0 {
					t.Fatalf("external DB must NOT be closed when CloseExternalPools=false")
				}
				if err := extDB.PingContext(context.Background()); err != nil {
					t.Fatalf("external DB should still be open: %v", err)
				}
				if _, err := db.ExecContext(context.Background(), "INSERT INTO t VALUES (2)"); err == nil {
					t.Fatalf("expected error after db.Close()")
				}
			},
		},
		{
			name: "OpenDB rejects invalid config cleanly",
			run: func(t *testing.T) {
				if _, err := sqlflux.OpenDB(sqlflux.Config{}); !errors.Is(err, sqlflux.ErrInvalidConfig) {
					t.Fatalf("OpenDB(empty) = %v, want ErrInvalidConfig", err)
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

func BenchmarkOpenDBHotPath(b *testing.B) {
	fakeDriverOnce.Do(func() {
		sql.Register(fakeDriverName, fakeDriver{})
	})
	mDSN := "fake://bench-odb-m"
	s1DSN := "fake://bench-odb-s1"
	s2DSN := "fake://bench-odb-s2"
	fakeRegistry.Store(mDSN, &fakeNodeState{name: "bench-odb-m"})
	fakeRegistry.Store(s1DSN, &fakeNodeState{name: "bench-odb-s1"})
	fakeRegistry.Store(s2DSN, &fakeNodeState{name: "bench-odb-s2"})
	defer func() {
		fakeRegistry.Delete(mDSN)
		fakeRegistry.Delete(s1DSN)
		fakeRegistry.Delete(s2DSN)
	}()

	db, err := sqlflux.OpenDB(sqlflux.Config{
		DriverName: fakeDriverName,
		Shards: []sqlflux.ShardConfig{{
			Nodes: []sqlflux.NodeConfig{
				{DSN: mDSN, Role: sqlflux.RoleMaster},
				{DSN: s1DSN, Role: sqlflux.RoleSlave},
				{DSN: s2DSN, Role: sqlflux.RoleSlave},
			},
		}},
	})
	if err != nil {
		b.Fatalf("OpenDB() failed: %v", err)
	}
	defer mustCloseDB(b, db)

	ctx := context.Background()

	b.Run("ExecContext_Master", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, execErr := db.ExecContext(ctx, "UPDATE users SET active = true WHERE id = 1"); execErr != nil {
				b.Fatal(execErr)
			}
		}
	})

	b.Run("QueryContext_Slave", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			rows, qErr := db.QueryContext(ctx, "SELECT id, name FROM users WHERE id = $1 AND active = $2", 1, true)
			if qErr != nil {
				b.Fatal(qErr)
			}
			if closeErr := rows.Close(); closeErr != nil {
				b.Fatal(closeErr)
			}
		}
	})

	stmt, err := db.PrepareContext(ctx, "SELECT id, name FROM users WHERE id = $1 AND active = $2")
	if err != nil {
		b.Fatalf("PrepareContext failed: %v", err)
	}
	defer func() {
		if closeErr := stmt.Close(); closeErr != nil {
			b.Errorf("stmt.Close() failed: %v", closeErr)
		}
	}()

	b.Run("Prepared_QueryContext_Slave", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			rows, qErr := stmt.QueryContext(ctx, 1, true)
			if qErr != nil {
				b.Fatal(qErr)
			}
			if closeErr := rows.Close(); closeErr != nil {
				b.Fatal(closeErr)
			}
		}
	})
}
