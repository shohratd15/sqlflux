package sqlflux_test

import (
	"context"
	"fmt"
	"time"

	"github.com/shohratd15/sqlflux"
)

func ExampleNew() {
	cfg := sqlflux.Config{
		DriverName:        "pgx",
		MaxReplicationLag: 500 * time.Millisecond,
		Shards: []sqlflux.ShardConfig{
			{
				ID: 0,
				Nodes: []sqlflux.NodeConfig{
					{DSN: "postgres://app:secret@pg-primary:5432/app?sslmode=require"},
					{DSN: "postgres://app:secret@pg-replica-1:5432/app?sslmode=require", Weight: 2},
					{DSN: "postgres://app:secret@pg-replica-2:5432/app?sslmode=require", Weight: 1},
				},
			},
		},
	}

	router, err := sqlflux.New(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
	if err != nil {
		return
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if closeErr := router.Close(shutdownCtx); closeErr != nil {
			fmt.Println(closeErr)
		}
	}()

	ctx := context.Background()
	if _, execErr := router.Shard("tenant-42").ExecContext(ctx, "INSERT INTO events (name) VALUES ($1)", "signup"); execErr != nil {
		return
	}
	rows, err := router.Shard("tenant-42").QueryContext(ctx, "SELECT id, name FROM events LIMIT 10")
	if err != nil {
		return
	}
	if closeErr := rows.Close(); closeErr != nil {
		fmt.Println(closeErr)
	}
}

func ExampleOpenDB() {
	cfg := sqlflux.Config{
		DriverName: "pgx",
		Pool: sqlflux.PoolConfig{
			MaxOpenConns:    25,
			MaxIdleConns:    10,
			ConnMaxLifetime: 30 * time.Minute,
		},
		Shards: []sqlflux.ShardConfig{
			{
				Nodes: []sqlflux.NodeConfig{
					{DSN: "postgres://app:secret@pg-primary:5432/app?sslmode=require"},
					{DSN: "postgres://app:secret@pg-replica:5432/app?sslmode=require"},
				},
			},
		},
	}

	db, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
	if err != nil {
		return
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			fmt.Println(closeErr)
		}
	}()

	// Automatically routed to a healthy Slave replica:
	rows, err := db.QueryContext(context.Background(), "SELECT id FROM users LIMIT 10")
	if err != nil {
		return
	}
	if closeErr := rows.Close(); closeErr != nil {
		fmt.Println(closeErr)
	}

	// Read-Your-Writes pinned to Master via context:
	masterCtx := sqlflux.WithMaster(context.Background())
	rows, err = db.QueryContext(masterCtx, "SELECT id FROM users WHERE id = $1", 1)
	if err != nil {
		return
	}
	if closeErr := rows.Close(); closeErr != nil {
		fmt.Println(closeErr)
	}
}

func ExampleWithMaster() {
	ctx := context.Background()
	fmt.Println("default:", sqlflux.IsForceMaster(ctx))

	masterCtx := sqlflux.WithMaster(ctx)
	fmt.Println("pinned:", sqlflux.IsForceMaster(masterCtx))
	// Output:
	// default: false
	// pinned: true
}

func ExampleWithShard() {
	ctx := sqlflux.WithShard(context.Background(), "tenant-42")
	key, ok := sqlflux.ShardFromContext(ctx)
	fmt.Println(key, ok)
	// Output:
	// tenant-42 true
}
