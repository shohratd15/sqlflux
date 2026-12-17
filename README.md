<div align="center">
  <img src="assets/logo.svg" alt="sqlflux logo" width="440" />
</div>

<p align="center">
  <strong>Zero-dependency, lock-free adaptive SQL router, automatic failover engine, and virtual <code>database/sql/driver</code> for Go 1.22+.</strong>
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/shohratd15/sqlflux"><img src="https://img.shields.io/badge/go.dev-reference-007d9c?logo=go&logoColor=white" alt="Go Reference" /></a>
  <img src="https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go&logoColor=white" alt="Go 1.22+" />
  <img src="https://img.shields.io/badge/dependencies-0%20external-22C55E" alt="Zero Dependencies" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue.svg" alt="Apache 2.0 License" /></a>
</p>

---

## Philosophy: Zero-Migration Application Code

Start your Go service with **1 database node**. As your workload grows, evolve seamlessly to **Master + Read Replicas**, **Auto-Failover**, and **Horizontal Sharding** without rewriting your repositories, ORM calls, or SQL queries. *(Note: `sqlflux` handles query routing across shards; moving existing data when adding new shards remains a separate operational step.)*

```text
Day 1 (1 Node)  ──▶  Growth (Master + N Replicas + Auto-Failover)  ──▶  Scale (K Shards × HA Clusters)
   0 overhead              Automatic R/W split & lag protection          Modulo or Consistent Hashing
```

---

## Key Features

- **Zero External Dependencies & Broad SQL Compatibility:** Core module uses **only** the Go 1.22+ standard library. Works with **any** `database/sql` driver — **PostgreSQL** (`pgx`, `lib/pq`), **MySQL / MariaDB**, **ClickHouse** (`clickhouse-go/v2`), **CockroachDB**, **TiDB**, **YugabyteDB**, **TimescaleDB**, **SQLite / Turso**, **DuckDB**, **MSSQL**, **Oracle**, **Spanner**, **Trino**, **Snowflake**, and custom SQL adapters.
- **Dual API over One Engine:**
  - **Virtual SQL Driver (`sqlflux.OpenDB(cfg)` -> `*sql.DB`):** Drop-in compatibility with `database/sql`, `jmoiron/sqlx`, `gorm.io/gorm`, `sqlc`, `Bun`, `Ent`, `Squirrel`, `Jet`, `goose`, `golang-migrate`, and `Atlas`.
  - **Direct Client (`sqlflux.New(cfg)` -> `*sqlflux.Router`):** Typed, low-overhead client (`router.Shard(key).QueryContext(...)`) without `database/sql/driver` indirection.
- **100% Lock-Free Hot Path:** Zero `sync.Mutex` / `sync.RWMutex` on query execution. Cluster snapshots live inside `atomic.Pointer[Topology]`; balancers (`RoundRobin`, `Random`), passive circuit breakers, and `Stats` counters are fully atomic.
- **Dynamic Role Discovery & Reactive Auto-Failover:**
  - Built-in `RoleDetector` for **PostgreSQL** (`pg_is_in_recovery()`), **MySQL / MariaDB** (`@@read_only`), **ClickHouse** (`system.replicas`), **Static / Single-Node**, plus `CustomRoleDetector` for MSSQL, Oracle, or custom proxies.
  - Background `HealthChecker` plus **On-Error Discovery & `RetryOnFailover`** for sub-second leader transitions (Patroni, repmgr, AWS RDS, Cloud SQL, Yandex Managed PostgreSQL) without restarting your service.
- **Production-Hardened Protections:**
  - **Zero-Alloc SQL Classifier:** Strips comments, supports `/* sqlflux:master */` hints, routes read-only `SELECT` / `WITH ... SELECT` / `SHOW` to Slaves, and routes writes, data-modifying CTEs, `EXPLAIN ANALYZE` writes, `SELECT ... INTO`, multi-statement batches, and locking reads (`SELECT ... FOR UPDATE/SHARE`, `LOCK IN SHARE MODE`) strictly to Master.
  - **Context Overrides:** `sqlflux.WithMaster(ctx)` (Read-Your-Writes) and `sqlflux.WithShard(ctx, key)` (transparent sharding for ORMs).
  - **Replication Lag Guard (`MaxReplicationLag`):** Evicts lagging replicas automatically and restores them once caught up.
  - **Split-Brain Guard (`ErrSplitBrain`):** Detects dual-Master anomalies, blocks unsafe writes immediately, and triggers `OnSplitBrain` hooks.
  - **Passive Circuit Breaker:** Instantly puts flaky nodes into cooldown after consecutive failures without waiting for the next health check tick.
  - **Failover-Safe Prepared Statements:** Virtual `driver.Stmt` avoids permanent physical connection pinning — compatible with replica rotation, failover, and `PgBouncer`.
  - **Ownership Rule & Parallel Graceful Shutdown:** `Close(ctx)` drains cleanly with zero goroutine leaks, closing only owned pools in parallel within `ctx`'s deadline.
  - **Hot Reload:** Live cluster updates via `router.UpdateShards(ctx, shards)`.

---

## Architecture at a Glance

```mermaid
flowchart LR
    App["App / GORM / sqlx / sqlc"] --> API["Dual API\nOpenDB (*sql.DB) | New (*Router)"]
    API --> Parse["Zero-Alloc SQL Classifier\n+ Context (WithMaster / WithShard)"]
    Parse --> Shards["Router (Shard Manager)\n1-Shard Fast Path | Modulo | ConsistentHash"]
    Shards --> Topo["Cluster: atomic.Pointer[Topology]\nLock-Free RoundRobin / Random + Breaker"]
    Topo --> Master[("Master Pool")]
    Topo --> Slaves[("Slave Pools 1..N")]
    HC["Background HealthChecker\n& Reactive Failover"] -. "atomic.Store(newTopo)" .-> Topo
```

---

## Quick Start

### 1. Drop-In `*sql.DB` (Works with `database/sql`, `sqlx`, `GORM`, `sqlc`)

```go
package main

import (
	"context"
	"log"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/shohratd15/sqlflux"
)

func main() {
	cfg := sqlflux.Config{
		DriverName:          "pgx",
		HealthCheckInterval: 2 * time.Second,
		MaxReplicationLag:   500 * time.Millisecond,
		// Read fallback, failover retry, and read retry are enabled by default.
		Shards: []sqlflux.ShardConfig{
			{
				Nodes: []sqlflux.NodeConfig{
					{DSN: "postgres://user:pass@pg-node-1:5432/app"},
					{DSN: "postgres://user:pass@pg-node-2:5432/app"},
					{DSN: "postgres://user:pass@pg-node-3:5432/app"},
				},
			},
		},
	}

	db, err := sqlflux.OpenDB(
		cfg,
		sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
		sqlflux.WithBalancer(sqlflux.RoundRobinBalancer()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()

	// Automatically routed to Master:
	if _, err := db.ExecContext(ctx, "INSERT INTO orders (id, amount) VALUES ($1, $2)", 101, 4990); err != nil {
		log.Fatal(err)
	}

	// Automatically balanced across healthy Slaves:
	var count int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM orders").Scan(&count); err != nil {
		log.Fatal(err)
	}

	// Read-Your-Writes: force SELECT to Master:
	var amount int
	if err := db.QueryRowContext(sqlflux.WithMaster(ctx), "SELECT amount FROM orders WHERE id = $1", 101).Scan(&amount); err != nil {
		log.Fatal(err)
	}

	// Sharded query via context (works identically in GORM / sqlx / sqlc):
	if err := db.QueryRowContext(sqlflux.WithShard(ctx, "tenant-42"), "SELECT amount FROM orders WHERE id = $1", 101).Scan(&amount); err != nil {
		log.Fatal(err)
	}
}
```

### 2. Direct Typed Client (`*sqlflux.Router`)

```go
router, err := sqlflux.New(
	cfg,
	sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
	sqlflux.WithShardStrategy(sqlflux.ShardStrategyConsistentHash),
	sqlflux.WithHooks(sqlflux.Hooks{
		OnFailover: func(shard int, newMaster string) {
			log.Printf("shard %d failed over to %s", shard, newMaster)
		},
		OnSplitBrain: func(shard int, masters []string) {
			log.Printf("ALERT: split-brain detected on shard %d (%d masters)", shard, len(masters))
		},
	}),
)
if err != nil {
	log.Fatal(err)
}
defer func() {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = router.Close(shutdownCtx)
}()

// Direct shard targeting with zero extra sql.DB wrapper overhead:
row := router.Shard("tenant-42").QueryRowContext(ctx, "SELECT status FROM orders WHERE id = $1", 101)
_ = row

// Lock-free observability snapshot:
stats := router.Stats()
log.Printf("master=%d slave=%d failovers=%d lag_evictions=%d",
	stats.MasterQueries, stats.SlaveQueries, stats.FailoverEvents, stats.LagEvictions)
```

---

## Documentation

| Guide | Description |
| :--- | :--- |
| [Configuration Guide](docs/configuration.md) | Copy-paste config recipes (1-node, PG HA, ClickHouse, Multi-Shard) & complete field reference |
| [Documentation Index](docs/README.md) | Complete guide and ADR navigation |
| [Architecture Overview](docs/architecture.md) | Two-tier topology, lock-free `atomic.Pointer[Topology]`, SQL parser & Dual API |
| [Zero-Migration Scaling Guide](docs/scaling-guide.md) | Scaling from 1 Node -> Master/Slaves -> Shards via configuration only |
| [Auto-Failover, Lag & Split-Brain](docs/failover-and-lag.md) | `RoleDetector`, `HealthChecker`, reactive retries, `MaxReplicationLag`, Circuit Breaker |
| [Databases, Frameworks & Proxies](docs/integrations.md) | PostgreSQL, MySQL, ClickHouse, CockroachDB, TiDB, SQLite, DuckDB, MSSQL, ORMs & `PgBouncer` |
| [Best Practices & Pool Sizing](docs/best-practices.md) | Pool synchronization, Ownership Rule, Read-Your-Writes, observability & shutdown |
| [Engineering Roadmap](docs/roadmap.md) | Phased implementation plan & release readiness checklist |
| [Architecture Decision Records](docs/adr/) | ADRs `0001` through `0006` |

---

## License

`sqlflux` is licensed under the [Apache License 2.0](LICENSE).
