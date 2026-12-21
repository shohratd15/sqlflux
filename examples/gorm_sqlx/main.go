// Command gorm_sqlx demonstrates using sqlflux.OpenDB as a drop-in *sql.DB
// with jmoiron/sqlx (PostgreSQL and MySQL) and gorm.io/gorm, propagating
// Read-Your-Writes (WithMaster) and sharding (WithShard) through context.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	"github.com/shohratd15/sqlflux"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type User struct {
	ID       int64  `db:"id" gorm:"primaryKey"`
	TenantID string `db:"tenant_id" gorm:"index"`
	Email    string `db:"email"`
}

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("example failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	pgPrimary := os.Getenv("PG_PRIMARY_DSN")
	mysqlPrimary := os.Getenv("MYSQL_PRIMARY_DSN")

	if pgPrimary == "" && mysqlPrimary == "" {
		fmt.Println("Set PG_PRIMARY_DSN (and optionally PG_REPLICA1_DSN) or MYSQL_PRIMARY_DSN to run this example.")
		return nil
	}

	if pgPrimary != "" {
		if err := runPostgres(ctx, pgPrimary, os.Getenv("PG_REPLICA1_DSN")); err != nil {
			return fmt.Errorf("postgres: %w", err)
		}
	}

	if mysqlPrimary != "" {
		if err := runMySQL(ctx, mysqlPrimary, os.Getenv("MYSQL_REPLICA1_DSN")); err != nil {
			return fmt.Errorf("mysql: %w", err)
		}
	}

	return nil
}

func runPostgres(ctx context.Context, primaryDSN, replicaDSN string) error {
	nodes := []sqlflux.NodeConfig{{DSN: primaryDSN}}
	if replicaDSN != "" {
		nodes = append(nodes, sqlflux.NodeConfig{DSN: replicaDSN})
	}

	sqlDB, err := sqlflux.OpenDB(
		sqlflux.Config{
			DriverName:          "pgx",
			HealthCheckInterval: 2 * time.Second,
			Shards: []sqlflux.ShardConfig{
				{ID: 0, Nodes: nodes},
			},
		},
		sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
	)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := sqlDB.Close(); closeErr != nil {
			slog.Warn("close postgres sqlflux db", "err", closeErr)
		}
	}()

	if err := runSQLXExample(ctx, sqlDB); err != nil {
		return fmt.Errorf("sqlx: %w", err)
	}
	if err := runGORMExample(ctx, sqlDB); err != nil {
		return fmt.Errorf("gorm: %w", err)
	}
	return nil
}

func runSQLXExample(ctx context.Context, sqlDB *sql.DB) error {
	db := sqlx.NewDb(sqlDB, "pgx")

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS users (
			id BIGSERIAL PRIMARY KEY,
			tenant_id TEXT NOT NULL,
			email TEXT NOT NULL
		)`); err != nil {
		return err
	}

	tenantCtx := sqlflux.WithShard(ctx, "tenant-acme")

	// Write routes automatically to Master.
	var userID int64
	if err := db.QueryRowContext(
		tenantCtx,
		`INSERT INTO users (tenant_id, email) VALUES ($1, $2) RETURNING id`,
		"tenant-acme",
		"alice@example.com",
	).Scan(&userID); err != nil {
		return err
	}

	// Immediate Read-Your-Writes forced to Master.
	var created User
	if err := db.GetContext(
		sqlflux.WithMaster(tenantCtx),
		&created,
		`SELECT id, tenant_id, email FROM users WHERE id = $1`,
		userID,
	); err != nil {
		return err
	}

	// Eventual read routed to a healthy Slave.
	var users []User
	if err := db.SelectContext(
		tenantCtx,
		&users,
		`SELECT id, tenant_id, email FROM users WHERE tenant_id = $1 LIMIT 10`,
		"tenant-acme",
	); err != nil {
		return err
	}

	fmt.Printf("sqlx ok: created=%+v count=%d\n", created, len(users))
	return nil
}

func runGORMExample(ctx context.Context, sqlDB *sql.DB) error {
	gdb, err := gorm.Open(postgres.New(postgres.Config{
		Conn:                 sqlDB,
		PreferSimpleProtocol: true, // Recommended for replica pools and PgBouncer.
	}), &gorm.Config{})
	if err != nil {
		return err
	}

	tenantCtx := sqlflux.WithShard(ctx, "tenant-acme")
	u := User{TenantID: "tenant-acme", Email: "bob@example.com"}

	// Create routes to Master.
	if createErr := gdb.WithContext(tenantCtx).Create(&u).Error; createErr != nil {
		return createErr
	}

	// Read-Your-Writes on Master.
	var got User
	if firstErr := gdb.WithContext(sqlflux.WithMaster(tenantCtx)).First(&got, u.ID).Error; firstErr != nil {
		return firstErr
	}

	// Read-only transaction pinned to a healthy Slave (falls back to Master if none).
	tx, err := sqlDB.BeginTx(tenantCtx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() {
		if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
			slog.Warn("rollback readonly tx", "err", rbErr)
		}
	}()

	var count int
	if err := tx.QueryRowContext(tenantCtx, "SELECT COUNT(*) FROM users WHERE tenant_id = $1", "tenant-acme").Scan(&count); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	fmt.Printf("gorm ok: created=%+v tx_count=%d\n", got, count)
	return nil
}

func runMySQL(ctx context.Context, primaryDSN, replicaDSN string) error {
	nodes := []sqlflux.NodeConfig{{DSN: primaryDSN}}
	if replicaDSN != "" {
		nodes = append(nodes, sqlflux.NodeConfig{DSN: replicaDSN})
	}

	sqlDB, err := sqlflux.OpenDB(
		sqlflux.Config{
			DriverName:          "mysql",
			HealthCheckInterval: 2 * time.Second,
			Shards: []sqlflux.ShardConfig{
				{ID: 0, Nodes: nodes},
			},
		},
		sqlflux.WithDetector(sqlflux.MySQLRoleDetector()),
	)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := sqlDB.Close(); closeErr != nil {
			slog.Warn("close mysql sqlflux db", "err", closeErr)
		}
	}()

	db := sqlx.NewDb(sqlDB, "mysql")
	var one int
	if err := db.GetContext(ctx, &one, "SELECT 1"); err != nil {
		return err
	}
	fmt.Printf("mysql sqlx ok: SELECT 1 => %d\n", one)
	return nil
}
