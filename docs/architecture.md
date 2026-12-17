# Architecture Overview

`sqlflux` is built around a single guiding principle: **Zero-Migration Application Code with a Lock-Free Hot Path**. Applications write standard Go database code once and scale from a single SQL instance to replicated, auto-failing-over, and horizontally sharded clusters without rewriting queries or repositories (note: when adding new shards to an existing dataset, migrating/rebalancing data between shards remains an operational step outside `sqlflux`).

## High-Level Component Diagram

```mermaid
flowchart TB
    subgraph App["Application Layer"]
        ORM["GORM / sqlx / sqlc / Bun / database/sql"]
        Direct["Direct Typed Client"]
    end

    subgraph DualAPI["sqlflux Dual API"]
        VDriver["Virtual sql/driver\n(sqlflux.OpenDB -> *sql.DB)\ninternal/sqldriver"]
        Router["Router API\n(sqlflux.New -> *sqlflux.Router)"]
    end

    subgraph HotPath["Lock-Free Hot Path (0 Mutexes)"]
        Parser["SQL Classifier\ninternal/sqlparse"]
        ShardSel["Shard Selector\nFast-path / Modulo / ConsistentHash"]
        TopoPtr["atomic.Pointer[Topology]\nImmutable Master + Slaves Snapshot"]
        Balancer["Balancer\nRoundRobin (atomic.Uint64) / Random"]
        Breaker["Passive Circuit Breaker\natomic.Uint64 + Cooldown"]
    end

    subgraph ControlPlane["Async Control Plane"]
        HC["HealthChecker Goroutine\n(time.Ticker + RoleDetector)"]
        Reactive["On-Error Discovery\n& RetryOnFailover"]
        Reload["UpdateShards Hot Reload"]
    end

    subgraph Pools["Physical *sql.DB Pools"]
        M0["Shard 0: Master"]
        S01["Shard 0: Slave 1"]
        S02["Shard 0: Slave 2"]
        MN["Shard N: Master / Slaves"]
    end

    ORM --> VDriver --> Router
    Direct --> Router
    Router --> Parser
    Router --> ShardSel
    ShardSel --> TopoPtr
    TopoPtr --> Balancer --> Breaker
    Breaker --> M0 & S01 & S02 & MN

    HC -. "topology.Store(newSnapshot)" .-> TopoPtr
    Reactive -. "immediate rediscovery" .-> TopoPtr
    Reload -. "atomic shard swap" .-> ShardSel
```

---

## 1. Two-Tier Dynamic Topology (`Router` -> `Cluster`)

`sqlflux` separates horizontal partitioning from high-availability read/write splitting into two composable tiers:

### Tier 1: `Cluster` (`internal/topology`)
A `Cluster` represents one logical database shard consisting of **1 Master + 0..N Slaves**:
- **Single-node mode (1 node):** All reads and writes route directly to the sole node with zero balancing overhead.
- **Replicated mode (Master + Slaves):**
  - All write queries, locking reads, read-write transactions (`BeginTx` with `opts == nil` or `ReadOnly: false`), and `sql.LevelSerializable` transactions (even with `ReadOnly: true`, since PostgreSQL hot standby rejects serializable mode) route strictly to `Master`.
  - Read queries and explicit non-serializable read-only transactions (`BeginTx` with `sql.TxOptions{ReadOnly: true}`, unless `WithMaster(ctx)` is set) distribute across healthy, non-lagging, non-tripped `Slaves` via the `Balancer` interface (`RoundRobin` by default, `Random` recommended under heavy multi-core contention).
  - **Weighted Balancing & `IncludeMasterInReads`:** Optional `NodeConfig.Weight` (`1..100`, default `1`) is GCD-reduced and pre-expanded into the immutable `Topology.Slaves` slice during snapshot publication, preserving a 100% lock-free, `0 allocs/op` hot path. When `IncludeMasterInReads: true`, `Master` also participates in read balancing.
- **Auto-Fallback:** If every slave is down, in circuit-breaker cooldown, or evicted for replication lag, reads automatically fall back to `Master` by default (`DisableReadFallback: false`). Single-node clusters always serve reads from their sole node regardless of `DisableReadFallback`.

### Tier 2: `Router` (Shard Manager)
The `Router` owns an immutable slice of clusters (shards) stored behind an `atomic.Pointer` (enabling zero-downtime `UpdateShards`):
- **Single-shard fast path:** When `len(shards) == 1`, shard lookup returns Shard 0 immediately without hashing or key inspection.
- **Multi-shard routing:** Supports two pluggable shard strategies with zero-alloc typed shard keys (`WithShard(ctx, key string)` and `WithShardIndex(ctx, idx int)`):
  - `Modulo`: `fnv64a(key) % uint64(numShards)`.
  - `ConsistentHash`: Hash ring with virtual nodes over FNV-1a 64-bit hashes keyed by stable `ShardConfig.ID` (so reordering shards in config does not shift keys) to minimize key movement (~1/N) during cluster expansion.
- **Default shard:** Calls without an explicit shard key (`router.QueryContext` or `sql.DB` without `WithShard`) default deterministically to Shard 0.

---

## 2. Lock-Free Hot Path

Database routers sit in front of every SQL statement. Even a lightly contended `sync.RWMutex` causes cache-line bouncing across CPU cores under high goroutine concurrency. `sqlflux` enforces a strict **zero-mutex hot path**:

1. **Immutable Topology Snapshots:**
   Every `Cluster` stores its current routing view inside `atomic.Pointer[Topology]`:
   ```go
   type Topology struct {
       Master     *Node
       Slaves     []*Node
       SplitBrain bool
   }
   ```
   Readers execute a single atomic load (`topo := c.topology.Load()`). The returned `Topology` struct and its `Slaves` slice are **never mutated in place**.
2. **Atomic Swap on State Change:**
   When `HealthChecker`, reactive failover, or `UpdateShards` detects a role transition, lag eviction, or split-brain condition, it allocates a fresh `&Topology{...}` and publishes it atomically via `c.topology.Store(newTopo)`. In-flight goroutines safely finish against the old immutable snapshot while new goroutines immediately observe the updated view.
3. **Lock-Free Balancing & Metrics:**
   - `RoundRobin` increments an `atomic.Uint64` counter (`(counter.Add(1) - 1) % uint64(n)`). Under heavy multi-core contention, `RandomBalancer()` (`math/rand/v2`) avoids shared counter cache-line bouncing and delivers ~6–7x lower latency (~3 ns vs ~21 ns).
   - High-frequency counters (`MasterQueries`, `SlaveQueries`) in `Stats` use `atomic.Uint64` padded to separate 64-byte CPU cache lines to prevent false sharing.
   - Per-node passive Circuit Breakers track `consecutiveFailures` (`atomic.Uint64`), `cooldownUntil` (`atomic.Int64`), and `trippedAt` (`atomic.Int64`).

---

## 3. Dual API over a Shared Core

Both public entrypoints delegate to the exact same `Router` and `Cluster` engine:

| API Surface | Entrypoint | Return Type | Best For |
| :--- | :--- | :--- | :--- |
| **Virtual SQL Driver** | `sqlflux.OpenDB(cfg, opts...)` | `*sql.DB` | Drop-in compatibility with `database/sql`, `sqlx`, `GORM`, `sqlc`, `Bun`, `goose`, `golang-migrate` |
| **Direct Client** | `sqlflux.New(cfg, opts...)` | `*sqlflux.Router` | Maximum throughput without the extra `database/sql/driver` wrapper layer; explicit `router.Shard(key)` chaining |

### How the Virtual Driver (`internal/sqldriver`) Works
- `sqlflux.OpenDB(cfg)` creates an internal `*Router`, wraps it in a `driver.Connector`, and returns `sql.OpenDB(connector)`.
- The virtual `driver.Conn` implements `driver.ExecerContext`, `driver.QueryerContext`, `driver.ConnBeginTx`, `driver.Pinger`, `driver.Validator`, and `driver.SessionResetter`.
- **Outside a transaction:** Each `QueryContext` / `ExecContext` inspects `ctx` (for `WithMaster` / `WithShard`), classifies the SQL statement, and dispatches directly to the appropriate physical `*sql.DB` pool inside the `Router`.
- **Inside a transaction (`BeginTx`):** `sqlflux` acquires a single dedicated physical `*sql.Conn` from the target shard's `Master` pool (or from a healthy `Slave` pool when `opts != nil && opts.ReadOnly && !IsForceMaster(ctx)`) and pins all statements inside that transaction to that physical connection until `Commit()` or `Rollback()`.
- **Virtual `driver.Stmt`:** Prepared statements are never permanently bound to a single physical TCP connection, preventing `prepared statement does not exist` errors across replica rotations or leader failovers. See [ADR 0004](./adr/0004-virtual-prepared-statements.md).

---

## 4. Zero-Allocation SQL Classifier (`internal/sqlparse`)

To route queries automatically when using `*sql.DB` or `Router.QueryContext`, `sqlflux` uses a hand-written byte scanner (`internal/sqlparse`) with **no regular expressions** and **zero heap allocations**:

1. **Prefix Stripping & Routing Hints:** Skips leading ASCII whitespace, single-line comments (`-- ...\n`), and block comments (`/* ... */`, including repeated leading comment blocks). Recognizes explicit zero-alloc SQL routing hints:
   - `/* sqlflux:master */` — forces routing to `Master` (ideal for side-effecting `SELECT`s such as `SELECT nextval(...)` or write stored procedures in `sqlc`/raw SQL).
   - `/* sqlflux:slave */` — hints routing to a healthy `Slave` for read queries only (never overrides a classified write statement, `WithMaster(ctx)`, or active read-write transactions).
2. **Keyword & Structure Classification (case-insensitive ASCII scan):**
   - **Read (Slave eligible):** `SELECT` (without `INTO` / `INTO OUTFILE` / `INTO DUMPFILE` / locking clauses), `SHOW`, `DESCRIBE`, `VALUES`, read-only `EXPLAIN` (without `ANALYZE` on a write), and read-only CTEs (`WITH ... SELECT` where no CTE body modifies data).
   - **Write (Master required):** `INSERT`, `UPDATE`, `DELETE`, `REPLACE`, `MERGE`, `CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `GRANT`, `REVOKE`, `CALL`, `DO`, `SET`, `LOCK`, `VACUUM`, `EXPLAIN ANALYZE INSERT/UPDATE/DELETE`, `SELECT ... INTO` / `INTO OUTFILE`, multi-statement batches (`SELECT 1; DELETE ...`), and **any data-modifying CTE** (e.g. `WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d` — CTE bodies are scanned, not only the outer verb!).
   - **Locking Reads (Master required):** `SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE`, `FOR KEY SHARE`, and MySQL's `LOCK IN SHARE MODE`.
3. **Conservative Default:** Any unrecognized or ambiguous statement defaults to **Master** to preserve write safety.

---

## 5. Package Layout & Internal Encapsulation

Go's `internal/` compiler boundary enforces a clean, small public API surface:

```text
sqlflux/
├── sqlflux.go          # Public entrypoints: OpenDB()
├── router.go           # Router, ShardClient, routing dispatch, Parallel Close(ctx)
├── failover.go         # HealthChecker wiring, reactive rediscovery, UpdateShards hot reload
├── detector.go         # RoleDetector interface & built-in Postgres/MySQL/ClickHouse/Static/Custom detectors
├── balancer.go         # Balancer interface, RoundRobinBalancer, RandomBalancer
├── config.go           # Config, ShardConfig, NodeConfig, PoolConfig, defaults & validation
├── dsn.go              # SafeNodeLabel & RedactDSN credential hygiene
├── options.go          # Functional options (WithBalancer, WithHooks, WithDetector, ...)
├── context.go          # WithMaster, IsForceMaster, WithShard, WithShardIndex
├── metrics.go          # Stats snapshot & Hooks definitions
├── errors.go           # Sentinel errors & infrastructure/write-retry error classification
├── doc.go              # Package-level GoDoc
└── internal/
    ├── sqlparse/       # Zero-alloc SQL lexer & read/write/locking-read classifier
    ├── sharding/       # Immutable shard routing set (1-shard fast path, Modulo, ConsistentHash)
    ├── topology/       # Cluster, Node, atomic.Pointer[Topology], Balancer, Breaker, HealthChecker
    ├── rowerr/         # Stateless *sql.Row error carrier
    └── sqldriver/      # Virtual database/sql/driver (Connector, Conn, Tx, Stmt)
```

External modules (`examples/` and `integration/`) live in separate `go.mod` files so the root `github.com/shohratd15/sqlflux` module stays strictly **zero-dependency**.
