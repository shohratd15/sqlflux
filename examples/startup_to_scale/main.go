// Command startup_to_scale demonstrates the three-stage sqlflux adoption path:
//  1. Single node (zero-overhead fast path)
//  2. Master + weighted Read Replicas with auto-discovery and lag protection
//  3. Multi-shard consistent-hash cluster with zero-downtime UpdateShards
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/shohratd15/sqlflux"
)

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("example failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	primaryDSN := os.Getenv("PG_PRIMARY_DSN")
	if primaryDSN == "" {
		fmt.Println("Set PG_PRIMARY_DSN (and optionally PG_REPLICA1_DSN, PG_REPLICA2_DSN, PG_SHARD2_DSN) to run against live PostgreSQL.")
		return nil
	}

	replica1DSN := os.Getenv("PG_REPLICA1_DSN")
	replica2DSN := os.Getenv("PG_REPLICA2_DSN")
	shard2DSN := os.Getenv("PG_SHARD2_DSN")

	if err := runSingleNode(ctx, primaryDSN); err != nil {
		return fmt.Errorf("stage 1 (single node): %w", err)
	}

	if replica1DSN != "" {
		if err := runMasterReplicas(ctx, primaryDSN, replica1DSN, replica2DSN); err != nil {
			return fmt.Errorf("stage 2 (master+replicas): %w", err)
		}
	}

	if shard2DSN != "" {
		if err := runShardedWithHotReload(ctx, primaryDSN, replica1DSN, shard2DSN); err != nil {
			return fmt.Errorf("stage 3 (sharded): %w", err)
		}
	}

	return nil
}

func runSingleNode(ctx context.Context, dsn string) error {
	router, err := sqlflux.New(sqlflux.Config{
		DriverName: "pgx",
		Shards: []sqlflux.ShardConfig{
			{
				ID: 0,
				Nodes: []sqlflux.NodeConfig{
					{DSN: dsn, Role: sqlflux.RoleMaster},
				},
			},
		},
	})
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := router.Close(ctx); closeErr != nil {
			slog.Warn("close single-node router", "err", closeErr)
		}
	}()

	var one int
	if err := router.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		return err
	}
	fmt.Printf("stage 1 ok: SELECT 1 => %d (stats=%+v)\n", one, router.Stats())
	return nil
}

func runMasterReplicas(ctx context.Context, primaryDSN, replica1DSN, replica2DSN string) error {
	nodes := []sqlflux.NodeConfig{
		{DSN: primaryDSN, Weight: 1},
		{DSN: replica1DSN, Weight: 2},
	}
	if replica2DSN != "" {
		nodes = append(nodes, sqlflux.NodeConfig{DSN: replica2DSN, Weight: 1})
	}

	hooks := sqlflux.Hooks{
		OnRoleChange: func(shard int, node string, oldRole, newRole sqlflux.NodeRole) {
			slog.Info("role change", "shard", shard, "node", node, "from", oldRole, "to", newRole)
		},
		OnFailover: func(shard int, newMaster string) {
			slog.Warn("failover", "shard", shard, "new_master", newMaster)
		},
		OnSplitBrain: func(shard int, masters []string) {
			slog.Error("split-brain detected", "shard", shard, "masters", masters)
		},
		OnHealthError: func(shard int, err error) {
			slog.Warn("health check error", "shard", shard, "err", err)
		},
	}

	router, err := sqlflux.New(
		sqlflux.Config{
			DriverName:          "pgx",
			HealthCheckInterval: 2 * time.Second,
			HealthCheckTimeout:  1 * time.Second,
			MaxReplicationLag:   5 * time.Second,
			Pool: sqlflux.PoolConfig{
				MaxOpenConns:    25,
				MaxIdleConns:    10,
				ConnMaxLifetime: 30 * time.Minute,
			},
			Shards: []sqlflux.ShardConfig{
				{ID: 0, Nodes: nodes},
			},
		},
		sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
		sqlflux.WithHooks(hooks),
	)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := router.Close(ctx); closeErr != nil {
			slog.Warn("close master+replicas router", "err", closeErr)
		}
	}()

	// Routed to a healthy replica.
	var inRecovery bool
	if err := router.QueryRowContext(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
		return err
	}

	// Read-Your-Writes forced to Master.
	var masterRecovery bool
	if err := router.QueryRowContext(sqlflux.WithMaster(ctx), "SELECT pg_is_in_recovery()").Scan(&masterRecovery); err != nil {
		return err
	}

	fmt.Printf("stage 2 ok: replica_recovery=%v master_recovery=%v (stats=%+v)\n",
		inRecovery, masterRecovery, router.Stats())
	return nil
}

func runShardedWithHotReload(ctx context.Context, primaryDSN, replica1DSN, shard2DSN string) error {
	shard0Nodes := []sqlflux.NodeConfig{{DSN: primaryDSN, Role: sqlflux.RoleMaster}}
	if replica1DSN != "" {
		shard0Nodes = append(shard0Nodes, sqlflux.NodeConfig{DSN: replica1DSN, Role: sqlflux.RoleSlave})
	}

	router, err := sqlflux.New(
		sqlflux.Config{
			DriverName:    "pgx",
			ShardStrategy: sqlflux.ShardStrategyConsistentHash,
			Shards: []sqlflux.ShardConfig{
				{ID: 0, Nodes: shard0Nodes},
			},
		},
		sqlflux.WithDetector(sqlflux.StaticRoleDetector()),
	)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := router.Close(ctx); closeErr != nil {
			slog.Warn("close sharded router", "err", closeErr)
		}
	}()

	// Live zero-downtime topology reload adding a second shard.
	// Existing shard-0 pools are reused automatically.
	updated := []sqlflux.ShardConfig{
		{ID: 0, Nodes: shard0Nodes},
		{ID: 1, Nodes: []sqlflux.NodeConfig{{DSN: shard2DSN, Role: sqlflux.RoleMaster}}},
	}
	if err := router.UpdateShards(ctx, updated); err != nil {
		return err
	}

	var one int
	if err := router.Shard("tenant-42").QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		return err
	}
	fmt.Printf("stage 3 ok: shards=%d tenant-42=>%d (stats=%+v)\n",
		router.ShardCount(), one, router.Stats())
	return nil
}
