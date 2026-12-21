//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/shohratd15/sqlflux"
)

const (
	defaultMasterDSN   = "postgres://postgres:password@127.0.0.1:15432/app?sslmode=disable"
	defaultReplica1DSN = "postgres://postgres:password@127.0.0.1:15433/app?sslmode=disable"
	defaultReplica2DSN = "postgres://postgres:password@127.0.0.1:15434/app?sslmode=disable"
)

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// Run against the local compose cluster:
//
//	cd integration
//	docker compose up -d --wait
//	go test -tags=integration -v -race -count=1 ./...
//	docker compose down -v
func TestPostgresReadWriteSplittingAndFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	masterDSN := envOrDefault("PG_MASTER_DSN", defaultMasterDSN)
	replica1DSN := envOrDefault("PG_REPLICA1_DSN", defaultReplica1DSN)
	replica2DSN := envOrDefault("PG_REPLICA2_DSN", defaultReplica2DSN)

	var failoverCount atomic.Uint64
	var splitBrainCount atomic.Uint64

	cfg := sqlflux.Config{
		DriverName:          "pgx",
		HealthCheckInterval: 500 * time.Millisecond,
		HealthCheckTimeout:  2 * time.Second,
		MaxReplicationLag:   1 * time.Second,
		Shards: []sqlflux.ShardConfig{
			{
				ID: 0,
				Nodes: []sqlflux.NodeConfig{
					{DSN: masterDSN},
					{DSN: replica1DSN},
					{DSN: replica2DSN},
				},
			},
		},
	}

	router, err := sqlflux.New(
		cfg,
		sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
		sqlflux.WithHooks(sqlflux.Hooks{
			OnFailover: func(_ int, newMaster string) {
				failoverCount.Add(1)
				t.Logf("failover detected: new master=%s", newMaster)
			},
			OnSplitBrain: func(_ int, masters []string) {
				splitBrainCount.Add(1)
				t.Logf("split-brain detected: masters=%v", masters)
			},
			OnHealthError: func(_ int, hErr error) {
				t.Logf("health error: %v", hErr)
			},
		}),
	)
	if err != nil {
		t.Fatalf("sqlflux.New failed: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := router.Close(context.Background()); closeErr != nil {
			t.Errorf("router.Close failed: %v", closeErr)
		}
	})

	t.Run("read_write_splitting", func(t *testing.T) {
		var id int64
		if err := router.QueryRowContext(ctx,
			"INSERT INTO sqlflux_probe (payload) VALUES ($1) RETURNING id",
			"initial-write",
		).Scan(&id); err != nil {
			t.Fatalf("insert failed: %v", err)
		}

		// WithMaster must read from primary (not in recovery).
		var masterRecovery bool
		if err := router.QueryRowContext(sqlflux.WithMaster(ctx), "SELECT pg_is_in_recovery()").Scan(&masterRecovery); err != nil {
			t.Fatalf("master read failed: %v", err)
		}
		if masterRecovery {
			t.Fatalf("expected WithMaster query to run on primary, got pg_is_in_recovery()=true")
		}

		// Default SELECT must hit a streaming replica (in recovery).
		var sawReplica bool
		for i := 0; i < 6; i++ {
			var inRecovery bool
			if err := router.QueryRowContext(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
				t.Fatalf("replica read %d failed: %v", i, err)
			}
			if inRecovery {
				sawReplica = true
				break
			}
		}
		if !sawReplica {
			t.Fatalf("expected at least one SELECT to execute on a standby replica")
		}

		stats := router.Stats()
		if stats.MasterQueries == 0 || stats.SlaveQueries == 0 {
			t.Fatalf("expected both master and slave queries, got %+v", stats)
		}
	})

	t.Run("virtual_sqldb_prepared_and_readonly_tx", func(t *testing.T) {
		sqlDB, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
		if err != nil {
			t.Fatalf("sqlflux.OpenDB failed: %v", err)
		}
		defer func() {
			if closeErr := sqlDB.Close(); closeErr != nil {
				t.Errorf("sqlDB.Close failed: %v", closeErr)
			}
		}()

		stmt, err := sqlDB.PrepareContext(ctx, "SELECT pg_is_in_recovery()")
		if err != nil {
			t.Fatalf("PrepareContext failed: %v", err)
		}
		defer func() {
			if closeErr := stmt.Close(); closeErr != nil {
				t.Errorf("stmt.Close failed: %v", closeErr)
			}
		}()

		var inRecovery bool
		if scanErr := stmt.QueryRowContext(ctx).Scan(&inRecovery); scanErr != nil {
			t.Fatalf("prepared QueryRowContext failed: %v", scanErr)
		}

		tx, err := sqlDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("BeginTx(ReadOnly) failed: %v", err)
		}
		defer func() {
			if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
				t.Errorf("tx.Rollback failed: %v", rbErr)
			}
		}()

		if err := tx.QueryRowContext(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
			t.Fatalf("tx QueryRowContext failed: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("tx Commit failed: %v", err)
		}
	})

	t.Run("lag_eviction_and_recovery", func(t *testing.T) {
		if os.Getenv("SQLFLUX_TEST_DESTRUCTIVE") != "1" {
			t.Skip("set SQLFLUX_TEST_DESTRUCTIVE=1 to run WAL replay pause lag-eviction test")
		}

		rep1, err := sql.Open("pgx", replica1DSN)
		if err != nil {
			t.Fatalf("open replica1: %v", err)
		}
		defer func() {
			if closeErr := rep1.Close(); closeErr != nil {
				t.Errorf("close replica1: %v", closeErr)
			}
		}()

		if _, err := rep1.ExecContext(ctx, "SELECT pg_wal_replay_pause()"); err != nil {
			t.Fatalf("pg_wal_replay_pause failed: %v", err)
		}
		defer func() {
			if _, resumeErr := rep1.ExecContext(context.Background(), "SELECT pg_wal_replay_resume()"); resumeErr != nil {
				t.Errorf("pg_wal_replay_resume failed: %v", resumeErr)
			}
		}()

		// Generate WAL traffic on primary so replay lag exceeds MaxReplicationLag (1s).
		if _, err := router.ExecContext(ctx,
			"INSERT INTO sqlflux_probe (payload) SELECT repeat('x', 64) FROM generate_series(1, 500)",
		); err != nil {
			t.Fatalf("wal traffic insert failed: %v", err)
		}

		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if router.Stats().LagEvictions > 0 {
				return
			}
			time.Sleep(300 * time.Millisecond)
		}
		t.Fatalf("expected LagEvictions > 0 after pausing WAL replay on replica1")
	})

	t.Run("replica_promotion_failover", func(t *testing.T) {
		if os.Getenv("SQLFLUX_TEST_DESTRUCTIVE") != "1" {
			t.Skip("set SQLFLUX_TEST_DESTRUCTIVE=1 to run destructive replica promotion failover test")
		}

		rep1, err := sql.Open("pgx", replica1DSN)
		if err != nil {
			t.Fatalf("open replica1: %v", err)
		}
		defer func() {
			if closeErr := rep1.Close(); closeErr != nil {
				t.Errorf("close replica1: %v", closeErr)
			}
		}()

		// Promote replica-1. While old primary is still running, split-brain guard
		// should trigger; once old primary is stopped, writes should land on replica-1.
		var promoted bool
		if err := rep1.QueryRowContext(ctx, "SELECT pg_promote(true, 10)").Scan(&promoted); err != nil {
			t.Fatalf("pg_promote failed: %v", err)
		}
		if !promoted {
			t.Fatalf("pg_promote returned false")
		}

		// Verify split-brain guard catches dual masters within a few health ticks.
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			_, writeErr := router.ExecContext(ctx, "INSERT INTO sqlflux_probe (payload) VALUES ($1)", "during-dual-master")
			if errors.Is(writeErr, sqlflux.ErrSplitBrain) || splitBrainCount.Load() > 0 {
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
		t.Fatalf("expected ErrSplitBrain or OnSplitBrain after promoting replica-1 while primary is still up (failovers=%d)",
			failoverCount.Load())
	})

	t.Logf("final stats: %+v", router.Stats())
}
