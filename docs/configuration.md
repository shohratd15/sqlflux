# Configuration Guide

`sqlflux` is designed so that **simple setups take 3 lines** and **production HA / sharded setups stay readable and self-explanatory**. Every optional field has a safe production default.

---

## 1. Quick Copy-Paste Recipes

### Minimal (1 Database Node — Startup Mode)
Use this when starting out with PostgreSQL, MySQL, ClickHouse, SQLite, or DuckDB:

```go
cfg := sqlflux.Config{
    DriverName: "pgx", // or "mysql", "clickhouse", "sqlite"
    Shards: []sqlflux.ShardConfig{
        {Nodes: []sqlflux.NodeConfig{{DSN: os.Getenv("DATABASE_URL"), Role: sqlflux.RoleMaster}}},
    },
}

db, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.StaticRoleDetector()))
```

### PostgreSQL HA (1 Master + 2 Read Replicas + Auto-Failover)
No need to label which node is Master — `PostgresRoleDetector` discovers roles automatically:

```go
cfg := sqlflux.Config{
    DriverName:          "pgx",
    HealthCheckInterval: 2 * time.Second,        // Probe roles every 2s
    HealthCheckTimeout:  1 * time.Second,        // Max wait per probe
    MaxReplicationLag:   500 * time.Millisecond, // Evict lagging replicas
    // Read fallback, failover retry, and read retry are enabled by default (Disable* = false).
    Pool: sqlflux.PoolConfig{
        MaxOpenConns:    25,
        MaxIdleConns:    10,
        ConnMaxLifetime: 30 * time.Minute,
        ConnMaxIdleTime: 5 * time.Minute,
    },
    Shards: []sqlflux.ShardConfig{
        {
            Nodes: []sqlflux.NodeConfig{
                {DSN: os.Getenv("PG_NODE_1")},
                {DSN: os.Getenv("PG_NODE_2")},
                {DSN: os.Getenv("PG_NODE_3")},
            },
        },
    },
}

db, err := sqlflux.OpenDB(cfg, sqlflux.WithDetector(sqlflux.PostgresRoleDetector()))
```

### ClickHouse Cluster (Analytics / OLAP Read Balancing)
Balance heavy `SELECT` analytical queries across ClickHouse replicas while routing writes safely:

```go
cfg := sqlflux.Config{
    DriverName:          "clickhouse",
    HealthCheckInterval: 5 * time.Second,
    MultiPrimary:        true, // Required: ClickHouseRoleDetector reports RoleMaster on all healthy peers
    Shards: []sqlflux.ShardConfig{
        {
            Nodes: []sqlflux.NodeConfig{
                {DSN: "clickhouse://user:pass@ch-node-1:9000/analytics"},
                {DSN: "clickhouse://user:pass@ch-node-2:9000/analytics"},
                {DSN: "clickhouse://user:pass@ch-node-3:9000/analytics"},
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

### Multi-Shard Cluster (Horizontal Scaling)
Add multiple `ShardConfig` entries and pick `ShardStrategyConsistentHash` (or `ShardStrategyModulo`):

```go
cfg := sqlflux.Config{
    DriverName:    "pgx",
    ShardStrategy: sqlflux.ShardStrategyConsistentHash,
    Shards: []sqlflux.ShardConfig{
        {Nodes: []sqlflux.NodeConfig{{DSN: shard0Node1}, {DSN: shard0Node2}}}, // Shard 0
        {Nodes: []sqlflux.NodeConfig{{DSN: shard1Node1}, {DSN: shard1Node2}}}, // Shard 1
        {Nodes: []sqlflux.NodeConfig{{DSN: shard2Node1}, {DSN: shard2Node2}}}, // Shard 2
    },
}
```

### Pre-Configured External `*sql.DB` Pools (AWS RDS IAM, Cloud SQL, mTLS)
Already building `*sql.DB` with custom TLS or cloud connectors? Pass `DB` directly instead of `DSN`:

```go
cfg := sqlflux.Config{
    CloseExternalPools: false, // false = your code closes these pools; true = sqlflux closes them
    Shards: []sqlflux.ShardConfig{
        {
            Nodes: []sqlflux.NodeConfig{
                {DB: primaryPool, Role: sqlflux.RoleMaster},
                {DB: replicaPool, Role: sqlflux.RoleSlave},
            },
        },
    },
}
```

---

## 2. Full Field Reference

### `sqlflux.Config`

| Field | Type | Default | What It Does & When to Change It |
| :--- | :--- | :--- | :--- |
| `DriverName` | `string` | *(required if using DSNs)* | Registered Go `database/sql` driver name (e.g. `"pgx"`, `"postgres"`, `"mysql"`, `"clickhouse"`, `"sqlite"`, `"sqlserver"`, `"duckdb"`). |
| `Shards` | `[]ShardConfig` | *(required, >= 1)* | List of shards. Use 1 entry for a single DB or single HA cluster; add more entries to shard horizontally. |
| `ShardStrategy` | `ShardStrategy` | `ShardStrategyModulo` | How shard keys map to shards when `len(Shards) > 1`. Use `ShardStrategyConsistentHash` to minimize key movement when adding shards. Ignored when `len(Shards) == 1`. |
| `HealthCheckInterval` | `time.Duration` | `2s` | How often the background `HealthChecker` probes node health, roles, and replication lag. Set to `0` (or use `StaticRoleDetector`) to disable background probes. |
| `HealthCheckTimeout` | `time.Duration` | `1s` | Maximum duration allowed for a single node health probe before marking the probe failed. |
| `HealthCheckFailureThreshold` | `int` | `3` | Consecutive failed health probes before a previously confirmed node is evicted from topology (retaining its last known role across transient glitches unless another node is confirmed `RoleMaster`). |
| `DisableReadFallback` | `bool` | `false` *(fallback enabled)* | Set `true` to fail fast instead of falling back `SELECT` queries to `Master` when all `Slaves` are unavailable. Single-node clusters always serve reads from their sole node regardless of this flag. |
| `IncludeMasterInReads` | `bool` | `false` | If `true`, `Master` is also included in the read-balancing pool alongside healthy `Slaves` (useful for small 1-Master + 1-Slave clusters where Master has spare CPU). |
| `MultiPrimary` | `bool` | `false` | Enables symmetric multi-writer peer routing for distributed SQL engines (ClickHouse, CockroachDB, YugabyteDB, TiDB) where every healthy node accepts both reads and writes and dual-Master Split-Brain Guard is disabled. |
| `DisableFailoverRetry` | `bool` | `false` *(retry enabled)* | Set `true` to disable reactive role rediscovery and retry on guaranteed non-committed leader errors (`SQLSTATE 25006` / read-only, dial error, `driver.ErrBadConn`). Never retries mid-transaction or on ambiguous post-send `EOF`. |
| `DisableReadRetry` | `bool` | `false` *(retry enabled)* | Set `true` to disable retrying an idempotent `SELECT` once on another healthy Slave (or Master on fallback) when a transport error occurs on a Slave. |
| `MaxFailoverRetries` | `int` | `1` | Maximum number of reactive failover retry attempts per statement when `DisableFailoverRetry` is `false`. |
| `MaxReplicationLag` | `time.Duration` | `0` *(disabled)* | Maximum tolerated replication lag on a Slave (e.g. `500ms`). Replicas exceeding this threshold are temporarily removed from read rotation until they catch up. |
| `CircuitBreakerThreshold` | `uint64` | `3` | Number of consecutive infrastructure failures on a node before the passive circuit breaker trips and puts it into cooldown. |
| `CircuitBreakerCooldown` | `time.Duration` | `5s` | How long a tripped node is skipped on the hot path before becoming eligible again. |
| `CloseExternalPools` | `bool` | `false` | Controls whether `Router.Close(ctx)` closes externally supplied `NodeConfig.DB` pools. DSN-created pools are always owned and closed by `sqlflux`. |
| `Pool` | `PoolConfig` | *Go defaults* | Default connection pool limits applied to every DSN-created node pool and synchronized to the outer `*sql.DB` in `OpenDB`. |
| `Hooks` | `Hooks` | `nil` | Optional callbacks (`OnRoleChange`, `OnFailover`, `OnSplitBrain`, `OnHealthError`) for logging and alerting. |

### `sqlflux.ShardConfig`

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `ID` | `int` | Slice index (`0..N-1`) | Optional shard identifier for diagnostics, hooks, and metrics. |
| `Nodes` | `[]NodeConfig` | *(required, >= 1)* | All database nodes belonging to this shard (1 node for standalone, or Master + Replicas). |

### `sqlflux.NodeConfig`

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `DSN` | `string` | `""` | Connection string passed to `sql.Open`. `sqlflux` owns and closes pools opened from `DSN`. |
| `DB` | `*sql.DB` | `nil` | Pre-initialized external `*sql.DB` pool (mutually exclusive with `DSN`). Not closed by `sqlflux` unless `CloseExternalPools: true`. |
| `Role` | `NodeRole` | `RoleUnknown` | Initial or static role (`RoleMaster`, `RoleSlave`, `RoleUnknown`). Used directly by `StaticRoleDetector`; automatically refreshed by dynamic detectors. |
| `Weight` | `int` | `1` *(max `100`)* | Relative read-balancing weight for heterogeneous hardware (e.g. `Weight: 2` receives twice as many reads as `Weight: 1`). Weights are GCD-reduced into an immutable snapshot (`0 allocs/op` on the hot path). |
| `DriverName` | `string` | `Config.DriverName` | Optional per-node driver override (useful for heterogeneous setups or read-only analytical replicas). |
| `Pool` | `*PoolConfig` | `Config.Pool` | Optional per-node pool override (e.g., smaller pool on Master, larger pool on Read Replicas). |

### `sqlflux.PoolConfig`

| Field | Type | Recommended Production Value | Description |
| :--- | :--- | :--- | :--- |
| `MaxOpenConns` | `int` | `20–50` per node | Maximum open connections to this database node. |
| `MaxIdleConns` | `int` | `5–15` per node | Maximum idle connections kept warm in the pool. |
| `ConnMaxLifetime` | `time.Duration` | `15m–30m` | Maximum lifetime of a connection before recycling (helps handle DNS updates and load balancer shifts). |
| `ConnMaxIdleTime` | `time.Duration` | `5m` | Maximum time an idle connection remains open before closing. |

---

## 3. Functional Options (`options.go`)

Options override `Config` fields cleanly and compose well in dependency injection containers:

```go
db, err := sqlflux.OpenDB(
    cfg,
    sqlflux.WithDetector(sqlflux.PostgresRoleDetector()),
    sqlflux.WithBalancer(sqlflux.RoundRobinBalancer()),      // or sqlflux.RandomBalancer()
    sqlflux.WithShardStrategy(sqlflux.ShardStrategyConsistentHash),
    sqlflux.WithHealthCheckInterval(2 * time.Second),
    sqlflux.WithHealthCheckTimeout(1 * time.Second),
    sqlflux.WithMaxReplicationLag(500 * time.Millisecond),
    sqlflux.WithReadFromMasterIfNoSlaves(true),
    sqlflux.WithIncludeMasterInReads(false),
    sqlflux.WithMultiPrimary(false),
    sqlflux.WithRetryOnFailover(true),
    sqlflux.WithRetryOnReadError(true),
    sqlflux.WithCloseExternalPools(false),
    sqlflux.WithHooks(sqlflux.Hooks{
        OnFailover: func(shard int, newMaster string) {
            slog.Warn("failover completed", "shard", shard, "master", newMaster)
        },
        OnHealthError: func(shard int, err error) {
            slog.Error("health check error", "shard", shard, "err", err)
        },
    }),
)
```

---

## 4. Validation Rules

`sqlflux.New` and `sqlflux.OpenDB` validate `Config` eagerly and return `sqlflux.ErrInvalidConfig` (wrapped with a clear reason) if:
- `Shards` is empty, any shard has zero `Nodes`, or explicit `ShardConfig.ID` values are negative or duplicated.
- `ShardStrategy` or `NodeConfig.Role` is an unrecognized enum value.
- A `NodeConfig` specifies neither `DSN` nor `DB`, or specifies both.
- A `NodeConfig` uses `DSN` without a `DriverName` (on either `Config` or `NodeConfig`).
- `NodeConfig.Weight` is negative or exceeds `MaxNodeWeight` (`100`).
- Negative durations, thresholds, or pool limits are provided.
- In static mode (`StaticRoleDetector`, non-`MultiPrimary`), a multi-node shard defines `0` or `> 1` `RoleMaster` nodes.
