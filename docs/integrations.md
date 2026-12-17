# Databases, Frameworks, ORMs & Proxy Integrations

Because `sqlflux` is **driver-agnostic** and `sqlflux.OpenDB(cfg)` returns a standard `*sql.DB`, it works with **any database that provides a Go `database/sql` driver** and integrates out of the box with the entire Go SQL ecosystem — while keeping the `sqlflux` core module 100% free of third-party dependencies.

---

## 1. Supported SQL & SQL-Compatible Databases

Any engine with a Go `database/sql/driver` works with `sqlflux`. Pick a built-in `RoleDetector`, or supply a 5-line `CustomRoleDetector` for specialized engines.

| Category | Databases | Recommended Go Driver | `RoleDetector` | Notes |
| :--- | :--- | :--- | :--- | :--- |
| **PostgreSQL & PG-Wire** | PostgreSQL, TimescaleDB, Citus, AWS Aurora PG, AlloyDB, Neon, Supabase, Patroni, repmgr | `pgx/v5/stdlib`, `lib/pq` | `PostgresRoleDetector()` | Full role discovery, LSN-aware lag guard, `SQLSTATE 25006` reactive failover |
| **Distributed PG-Wire** | CockroachDB, YugabyteDB | `pgx/v5/stdlib` | `StaticRoleDetector()` / Multi-Primary Peer Mode | Symmetric multi-writer consensus — balance reads and writes across all healthy peer nodes (Split-Brain Guard disabled in peer mode) |
| **MySQL & MySQL-Wire** | MySQL 8+, MariaDB, AWS Aurora MySQL, Percona, SingleStore | `go-sql-driver/mysql` | `MySQLRoleDetector()` | Checks `@@read_only OR @@super_read_only OR @@innodb_read_only` (Aurora v3 safe), replica lag detection, error `1290`/`1836` failover |
| **Distributed MySQL-Wire** | TiDB, Vitess, PlanetScale, StarRocks, Apache Doris | `go-sql-driver/mysql` | Multi-Primary Peer Mode / `MySQLRoleDetector()` | TiDB gateways accept writes on every node; use peer mode so no single gateway becomes a SPOF |
| **OLAP / Analytical SQL** | **ClickHouse**, DuckDB, Trino / Presto, Snowflake, BigQuery | `clickhouse-go/v2`, `go-duckdb`, `trino-go-client`, `gosnowflake` | `ClickHouseRoleDetector()` (Peer Mode) / `StaticRoleDetector()` | In ClickHouse `is_readonly` signals Keeper loss (unhealthy node), not a slave; peer mode balances reads and writes across healthy replicas |
| **Embedded & Edge SQL** | SQLite, Turso / libSQL, rqlite | `modernc.org/sqlite`, `mattn/go-sqlite3`, `libsql-client-go` | `StaticRoleDetector()` | Zero-overhead 1-node startup or primary + read-only embedded replicas |
| **Enterprise RDBMS** | Microsoft SQL Server (MSSQL), Oracle, IBM Db2 | `go-mssqldb`, `godror`, `go-ora` | `CustomRoleDetector` / `StaticRoleDetector()` | Plug in AlwaysOn AG / Data Guard role query in 5 lines |
| **Cloud & SQL-Like Engines** | Google Cloud Spanner, ScyllaDB/Cassandra SQL adapters, custom proxies | `go-sql-spanner` or any `database/sql/driver` | `StaticRoleDetector()` / `CustomRoleDetector` | Anything implementing `database/sql/driver` works immediately |

---

## 2. Database Examples

### Standard `database/sql` (PostgreSQL / MySQL / SQLite)

```go
import (
    "context"
    "database/sql"

    _ "github.com/jackc/pgx/v5/stdlib"
    "github.com/shohratd15/sqlflux"
)

db, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
if err != nil {
    return err
}
defer db.Close()

// Routed to a healthy Slave:
rows, err := db.QueryContext(ctx, "SELECT id, email FROM users WHERE active = $1", true)

// Routed to Master:
_, err = db.ExecContext(ctx, "UPDATE users SET last_seen = NOW() WHERE id = $1", userID)

// Read-Your-Writes forced to Master:
row := db.QueryRowContext(sqlflux.WithMaster(ctx), "SELECT email FROM users WHERE id = $1", userID)

// Sharded query via context:
row = db.QueryRowContext(sqlflux.WithShard(ctx, tenantID), "SELECT name FROM tenants WHERE id = $1", tenantID)
```

### ClickHouse (`clickhouse-go/v2`)

Use `clickhouse-go/v2`'s `database/sql` registration to distribute analytical `SELECT` queries across ClickHouse nodes with passive Circuit Breaker protection:

```go
import (
    _ "github.com/ClickHouse/clickhouse-go/v2"
    "github.com/shohratd15/sqlflux"
)

cfg := sqlflux.Config{
    DriverName:          "clickhouse",
    HealthCheckInterval: 5 * time.Second,
    MultiPrimary:        true, // Required: ClickHouseRoleDetector reports RoleMaster on all healthy peers
    Shards: []sqlflux.ShardConfig{
        {
            Nodes: []sqlflux.NodeConfig{
                {DSN: "clickhouse://default:pass@ch-1:9000/analytics"},
                {DSN: "clickhouse://default:pass@ch-2:9000/analytics"},
                {DSN: "clickhouse://default:pass@ch-3:9000/analytics"},
            },
        },
    },
}

db, err := sqlflux.OpenDB(
    cfg,
    sqlflux.WithDetector(sqlflux.ClickHouseRoleDetector()),
    sqlflux.WithBalancer(sqlflux.RoundRobinBalancer()),
)
```

### CockroachDB / TiDB / YugabyteDB / Distributed SQL

Distributed SQL databases typically expose symmetric read/write nodes. Enable `MultiPrimary: true` with `StaticRoleDetector()` (or a custom health probe) to load-balance both reads and writes across all healthy gateway nodes with passive circuit breaking:

```go
cfg := sqlflux.Config{
    DriverName:   "pgx", // or "mysql" for TiDB
    MultiPrimary: true,  // Balance reads and writes across all peers; Split-Brain Guard disabled
    Shards: []sqlflux.ShardConfig{
        {
            Nodes: []sqlflux.NodeConfig{
                {DSN: os.Getenv("CRDB_NODE_1")},
                {DSN: os.Getenv("CRDB_NODE_2")},
                {DSN: os.Getenv("CRDB_NODE_3")},
            },
        },
    },
}
db, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.StaticRoleDetector()))
```

---

## 3. Supported Go ORMs, Query Builders & Migration Tools

| Tool | Integration Method | Works with `WithMaster` & `WithShard`? |
| :--- | :--- | :--- |
| **`database/sql`** | `sqlflux.OpenDB(cfg)` returns `*sql.DB` directly | Yes |
| **`jmoiron/sqlx`** | `sqlx.NewDb(sqlDB, dialect)` | Yes |
| **`gorm.io/gorm`** | `postgres.Config{Conn: sqlDB}` / `mysql.Config{Conn: sqlDB}` | Yes (via `gdb.WithContext(ctx)`) |
| **`sqlc`** | `dbgen.New(sqlDB)` or `dbgen.New(router)` | Yes |
| **`uptrace/bun`** | `bun.NewDB(sqlDB, dialect)` | Yes |
| **`entgo.io/ent`** | `entsql.OpenDB(dialect.Postgres, sqlDB)` | Yes (via `ctx`) |
| **`Masterminds/squirrel` / `go-jet/jet` / `goqu`** | Pass `sqlDB` as `RunWith(sqlDB)` / executor | Yes |
| **`pressly/goose` / `golang-migrate` / `Atlas`** | Pass `sqlDB` with `sqlflux.WithMaster(ctx)` | Yes (Master pinned) |

### `jmoiron/sqlx`

Wrap the `*sql.DB` returned by `sqlflux.OpenDB` using `sqlx.NewDb` and specify the dialect driver name (`"pgx"`, `"postgres"`, `"mysql"`, `"clickhouse"`) so `sqlx.Rebind` generates the correct placeholders (`$1` vs `?`):

```go
rawDB, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
if err != nil {
    return err
}
defer rawDB.Close()

db := sqlx.NewDb(rawDB, "pgx")

var users []User
// Automatically routed to a Slave:
err = db.SelectContext(ctx, &users, "SELECT id, name FROM users LIMIT 50")

// Force Master on Shard for tenantID:
rCtx := sqlflux.WithMaster(sqlflux.WithShard(ctx, tenantID))
var u User
err = db.GetContext(rCtx, &u, "SELECT id, name FROM users WHERE id = $1", userID)
```

### `gorm.io/gorm`

Pass `*sql.DB` via `Conn` in the GORM dialect config (`postgres.Config`, `mysql.Config`, or `clickhouse.Config`):

```go
sqlDB, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
if err != nil {
    return err
}
defer sqlDB.Close()

gdb, err := gorm.Open(postgres.New(postgres.Config{
    Conn:                 sqlDB,
    PreferSimpleProtocol: true, // Recommended for PgBouncer & replica pools
}), &gorm.Config{})

// Read (Slave):
var user User
gdb.WithContext(ctx).First(&user, "id = ?", id)

// Write (Master):
gdb.WithContext(ctx).Create(&newUser)

// Read-Your-Writes + Sharding:
ctx = sqlflux.WithMaster(sqlflux.WithShard(ctx, tenantID))
gdb.WithContext(ctx).First(&user, "id = ?", newUser.ID)
```

### `entgo.io/ent`

```go
import (
    "entgo.io/ent/dialect"
    entsql "entgo.io/ent/dialect/sql"
)

sqlDB, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
drv := entsql.OpenDB(dialect.Postgres, sqlDB)
client := ent.NewClient(ent.Driver(drv))

// Automatically routed via Ent's context propagation:
u, err := client.User.Get(sqlflux.WithShard(ctx, tenantID), userID)
```

### `sqlc` & `uptrace/bun`

`sqlc`'s generated `DBTX` interface requires `PrepareContext(context.Context, string) (*sql.Stmt, error)`. Pass the `*sql.DB` returned by `sqlflux.OpenDB(cfg)` so prepared statements use `sqlflux`'s failover-safe virtual `driver.Stmt` (see [ADR 0004](./adr/0004-virtual-prepared-statements.md)):

```go
// sqlc (use sqlflux.OpenDB):
queries := dbgen.New(sqlDB)
user, err := queries.GetUser(sqlflux.WithShard(ctx, tenantID), userID)

// Bun:
bunDB := bun.NewDB(sqlDB, pgdialect.New())
```

### Schema Migrations (`goose`, `golang-migrate`, `Atlas`)

Migration tools acquire advisory locks, execute DDL (`CREATE TABLE`, `ALTER TABLE`), and read/write schema version tables. Always run migrations with `sqlflux.WithMaster(ctx)` or inside a transaction so reading the migration history table never sees stale replica state. For multi-shard setups, iterate over all shards cleanly using `router.ShardCount()` and `router.ShardIndex(i)`.

---

## 4. Connection Poolers & Proxies (`PgBouncer`, `ProxySQL`, `Odyssey`)

`sqlflux` works cleanly in front of `PgBouncer`, `Odyssey`, and `ProxySQL` (including **Transaction Pooling** mode):

1. **Pool Sizing Sync:** `sqlflux.OpenDB(cfg)` synchronizes outer `*sql.DB` pool settings with inner node pools so the outer virtual pool never bottlenecks replicas or leaks idle handles.
2. **Prepared Statement Safety:** Virtual `driver.Stmt` does not pin prepared statements to a single physical backend connection, preventing `prepared statement "..." does not exist` errors in transaction pooling mode. Combine with `default_query_exec_mode=simple_protocol` (for `pgx`) when using PgBouncer without protocol-level prepared statement caching.
3. **Session State Rule:** Never rely on session-level state (`SET search_path`, `SET LOCAL`, `CREATE TEMP TABLE`, `pg_advisory_lock`) outside a transaction (`BeginTx`). Only `BeginTx` pins a single physical connection for the duration of the unit of work (on `Master` by default, or on a healthy `Slave` when using `&sql.TxOptions{ReadOnly: true}` — ideal for PostgreSQL RLS `SET LOCAL` reads):
   ```go
   tx, err := db.BeginTx(ctx, nil)
   if err != nil {
       return err
   }
   defer tx.Rollback()

   if _, err := tx.ExecContext(ctx, "SET LOCAL statement_timeout = '5s'"); err != nil {
       return err
   }
   if _, err := tx.ExecContext(ctx, "CREATE TEMP TABLE stage_items (id BIGINT) ON COMMIT DROP"); err != nil {
       return err
   }
   return tx.Commit()
   ```

---

## 5. Pre-Configured External Pools (Cloud IAM, mTLS, Custom Connectors)

When your environment requires custom `sql.OpenDB(connector)` setup (GCP Cloud SQL Connector, AWS RDS IAM token rotation, mTLS), pass the pre-built `*sql.DB` directly in `NodeConfig.DB`:

```go
cfg := sqlflux.Config{
    CloseExternalPools: false, // Default: caller retains lifecycle ownership
    Shards: []sqlflux.ShardConfig{
        {
            Nodes: []sqlflux.NodeConfig{
                {DB: customMasterPool},
                {DB: customReplicaPool},
            },
        },
    },
}
```
