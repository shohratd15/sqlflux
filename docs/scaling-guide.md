# Zero-Migration Scaling Guide

The core promise of `sqlflux` is **Zero-Migration Application Code**: write your repositories and SQL queries once against a single database, and evolve through read replicas, automatic failover, and horizontal sharding without rewriting your Go data-access layer.

> [!IMPORTANT]
> **Sharding & Data Migration:** `sqlflux` handles **query routing** across shards, not online data movement. When expanding from 1 shard to $K$ shards (or adding new shards later), migrating/rebalancing existing rows between shards is an operational step outside `sqlflux`. `ShardStrategyModulo` remaps most keys when $K$ changes; `ShardStrategyConsistentHash` (keyed by stable `ShardConfig.ID`) limits remapping to roughly $1/K$ of keys.

```mermaid
flowchart LR
    S1["Stage 1: Startup\n1 Database Node\n(0 overhead)"]
    -->|"Add replica DSNs\n+ RoleDetector"| S2["Stage 2: High Read Load\n1 Master + N Slaves\n(Auto-Failover & R/W Split)"]
    -->|"Add shards\n+ WithShard(ctx, key)"| S3["Stage 3: Massive Scale\nK Shards x (Master + Slaves)\n(Modulo / ConsistentHash)"]
```

---

## Stage 1: Day One — Single Database Node

When launching a new service, you only have one database instance. Connect it through `sqlflux.OpenDB` (or `sqlflux.New`) from day one.

- **Routing behavior:** Single-shard fast path + single-node cluster fast path. Every query executes directly against the lone pool with no role-discovery queries required (`StaticRoleDetector`).
- **Migration cost:** Zero. Your application consumes a standard `*sql.DB`.

```go
cfg := sqlflux.Config{
    DriverName: "pgx",
    Shards: []sqlflux.ShardConfig{
        {
            Nodes: []sqlflux.NodeConfig{
                {DSN: os.Getenv("DATABASE_URL"), Role: sqlflux.RoleMaster},
            },
        },
    },
}

db, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.StaticRoleDetector()))
if err != nil {
    log.Fatal(err)
}
defer db.Close()
```

Your repository layer receives `*sql.DB` (or `*sqlx.DB` / `*gorm.DB` backed by it) and remains completely unaware of cluster topology:

```go
func (r *OrderRepo) GetOrder(ctx context.Context, id string) (*Order, error) {
    row := r.db.QueryRowContext(ctx, `SELECT id, total, status FROM orders WHERE id = $1`, id)
    // ...
}

func (r *OrderRepo) CreateOrder(ctx context.Context, o *Order) error {
    _, err := r.db.ExecContext(ctx, `INSERT INTO orders (id, total, status) VALUES ($1, $2, $3)`, o.ID, o.Total, o.Status)
    return err
}
```

---

## Stage 2: Growing Read Traffic — Master + Read Replicas + Auto-Failover

When read traffic saturates your primary instance, provision read replicas (e.g., PostgreSQL streaming replication, Patroni, AWS RDS Read Replicas, or MySQL replicas) and update **only the configuration**:

```go
cfg := sqlflux.Config{
    DriverName:          "pgx",
    HealthCheckInterval: 2 * time.Second,
    MaxReplicationLag:   500 * time.Millisecond,
    // Read fallback, failover retry, and read retry are enabled by default.
    Shards: []sqlflux.ShardConfig{
        {
            Nodes: []sqlflux.NodeConfig{
                {DSN: os.Getenv("DB_NODE_1")},
                {DSN: os.Getenv("DB_NODE_2")},
                {DSN: os.Getenv("DB_NODE_3")},
            },
        },
    },
}

db, err := sqlflux.OpenDB(
    cfg,
    sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
    sqlflux.WithBalancer(sqlflux.RoundRobinBalancer()),
)
```

### What Changes Automatically (Zero Repository Changes)
1. **No hardcoded Master/Slave labels:** `PostgresRoleDetector` executes `SELECT pg_is_in_recovery()` on every node and builds the initial `Topology` snapshot automatically.
2. **Automatic Read/Write Split:**
   - `GetOrder` (`SELECT ...`) automatically load-balances across healthy replicas.
   - `CreateOrder` (`INSERT ...`), `SELECT ... FOR UPDATE`, and `BeginTx` route strictly to the discovered Master.
3. **Read-Your-Writes Consistency:**
   Where immediate read-after-write consistency is required (for example, rendering a user's profile right after updating it), wrap the `context.Context`:
   ```go
   readCtx := sqlflux.WithMaster(ctx)
   order, err := repo.GetOrder(readCtx, createdID)
   ```
4. **Zero-Restart Failover:** If `DB_NODE_1` fails and Patroni/RDS promotes `DB_NODE_2`, `sqlflux` detects the failure immediately, rediscovers roles, updates the atomic topology, and retries the write on the new Master.

---

## Stage 3: Horizontal Sharding — Multi-Cluster Scale

When write throughput or dataset size exceeds a single Master, add more `ShardConfig` entries and pick a `ShardStrategy` (`ShardStrategyModulo` or `ShardStrategyConsistentHash`):

```go
cfg := sqlflux.Config{
    DriverName:    "pgx",
    ShardStrategy: sqlflux.ShardStrategyConsistentHash,
    Shards: []sqlflux.ShardConfig{
        { // Shard 0
            Nodes: []sqlflux.NodeConfig{
                {DSN: os.Getenv("SHARD0_NODE1")},
                {DSN: os.Getenv("SHARD0_NODE2")},
            },
        },
        { // Shard 1
            Nodes: []sqlflux.NodeConfig{
                {DSN: os.Getenv("SHARD1_NODE1")},
                {DSN: os.Getenv("SHARD1_NODE2")},
            },
        },
    },
}
```

### Passing the Shard Key

#### Option A: Via `context.Context` (Works with `*sql.DB`, `sqlx`, `GORM`, `sqlc`)
No repository method signatures change if your methods already accept `ctx context.Context`:

```go
ctx := sqlflux.WithShard(ctx, tenantID)
order, err := repo.GetOrder(ctx, orderID)
```

#### Option B: Via the Direct `Router` API
For latency-critical services that prefer explicit shard targeting without `*sql.DB` indirection:

```go
router, err := sqlflux.New(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
// ...
row := router.Shard(tenantID).QueryRowContext(ctx, `SELECT id, total FROM orders WHERE id = $1`, orderID)
```

### Live Topology Updates (Hot Reload)
To add a new read replica or rotate credentials without restarting the Go process, call `UpdateShards`:

```go
err := router.UpdateShards(ctx, updatedShards)
```

`UpdateShards` initializes new pools, runs initial role discovery, atomically swaps the shard slice, and gracefully closes removed `owned` pools in the background.

---

## Summary Comparison

| Capability | Stage 1 (1 Node) | Stage 2 (Master + Slaves) | Stage 3 (Sharded) |
| :--- | :--- | :--- | :--- |
| Repository code changes | None | None (optional `WithMaster`) | Pass `WithShard(ctx, key)` or `router.Shard(key)` |
| SQL driver / ORM compatibility | `*sql.DB` | `*sql.DB` | `*sql.DB` or `*Router` |
| Role discovery | `StaticRoleDetector` | `PostgresRoleDetector` / `MySQLRoleDetector` | Per-shard `RoleDetector` |
| Hot-path locks | 0 | 0 | 0 |
| Auto-failover & lag guard | N/A | Enabled | Independent per shard |
