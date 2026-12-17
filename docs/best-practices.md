# Best Practices & Production Tuning

This guide covers production configuration, pool sizing, consistency patterns, observability, and shutdown semantics for `sqlflux`.

---

## 1. Pool Sizing Synchronization (`PoolConfig`)

A common pitfall with virtual `database/sql` wrappers is a mismatch between the outer `*sql.DB` pool and the inner physical node pools:
- If the outer `*sql.DB` has `MaxOpenConns = 10` while you have 1 Master + 3 Slaves each sized for `25` connections, the outer pool becomes an artificial bottleneck.
- If the outer `*sql.DB` has unlimited `MaxIdleConns`, it retains excess virtual connection wrappers.

`sqlflux` configures every inner node pool from `Config.Pool` (or per-node `NodeConfig.Pool` override) and automatically synchronizes the outer `*sql.DB` in `sqlflux.OpenDB(cfg)`:

```go
cfg := sqlflux.Config{
    DriverName: "pgx",
    Pool: sqlflux.PoolConfig{
        MaxOpenConns:    25,               // Per physical node pool
        MaxIdleConns:    10,               // Per physical node pool
        ConnMaxLifetime: 30 * time.Minute, // Recycle connections across DNS/failover changes
        ConnMaxIdleTime: 5 * time.Minute,
    },
    // ...
}
```

### Recommended Guidelines
- **Always set `ConnMaxLifetime`** (e.g., `15m–30m`) when connecting through DNS-based load balancers or managed DB endpoints (AWS RDS, Cloud SQL).
- **Avoid mutating outer `*sql.DB` limits downward** after `OpenDB` returns; configure `Config.Pool` so both outer and inner pools remain synchronized.
- **Total cluster connection budget:** Calculate `MaxOpenConns_per_node * number_of_app_replicas` and verify it stays comfortably below PostgreSQL `max_connections` (or PgBouncer `max_client_conn`).

---

## 2. Connection Pool Ownership Rule

`sqlflux` enforces an explicit **Ownership Rule** to avoid double-close bugs or leaked file descriptors:

| How Node Was Configured | `owned` Flag | Closed on `Router.Close(ctx)` / `sqlDB.Close()`? |
| :--- | :--- | :--- |
| `NodeConfig{DSN: "..."}` | `true` | **Yes** — `sqlflux` created the pool and owns its lifecycle. |
| `NodeConfig{DB: existingDB}` (default) | `false` | **No** — the caller created the pool and remains responsible for closing it. |
| `NodeConfig{DB: existingDB}` + `CloseExternalPools: true` | `true` | **Yes** — caller explicitly delegates shutdown to `sqlflux`. |

---

## 3. Parallel Graceful Shutdown

Call `router.Close(ctx)` (or `sqlDB.Close()` when using `OpenDB`) during SIGTERM shutdown:

```go
shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()

if err := router.Close(shutdownCtx); err != nil {
    log.Printf("sqlflux shutdown completed with errors: %v", err)
}
```

### Shutdown Sequence
1. **Atomic Gate:** `r.closed.CompareAndSwap(false, true)` immediately rejects all new queries and `BeginTx` calls with `sqlflux.ErrClosed`. Subsequent calls to `Close` are idempotent no-ops returning `nil`.
2. **Stop Control Plane:** Cancels the background `HealthChecker` context and waits for its goroutine to exit via `sync.WaitGroup` (guaranteed zero goroutine leaks).
3. **Parallel Pool Teardown:** Launches a goroutine per `owned` `*sql.DB` across all shards to invoke `db.Close()` concurrently, bounded by `ctx`'s deadline so one unreachable node cannot stall shutdown of healthy shards.
4. **Error Aggregation:** Collects every non-nil error (including `ctx.Err()` if the deadline expires before all pools finish closing) via `errors.Join`.

---

## 4. Consistency Patterns (Read-Your-Writes)

Asynchronous streaming replication always has non-zero lag (typically 1–50 ms).

- **Use `sqlflux.WithMaster(ctx)`** immediately after a write whenever the same request or user flow must observe the newly committed data:
  ```go
  if err := repo.UpdateProfile(ctx, profile); err != nil {
      return err
  }
  // Pin subsequent read in this request to Master:
  fresh, err := repo.GetProfile(sqlflux.WithMaster(ctx), profile.ID)
  ```
- **For multi-step write-then-read business logic**, use `BeginTx` — transactions always run on `Master` on a single pinned physical connection.
- **Avoid blanket `WithMaster` middleware** across every HTTP GET endpoint, or you will starve your read replicas of traffic.

---

## 5. Session State Safety

Connection-scoped SQL state is incompatible with statement-level read/write routing and PgBouncer transaction pooling.

| Feature | Safe Outside `BeginTx`? | Recommended Pattern |
| :--- | :--- | :--- |
| `SET search_path` / `SET timezone` | No | Set in DSN parameters or use `SET LOCAL` inside `BeginTx` |
| **PostgreSQL RLS (`SET LOCAL app.tenant_id`)** | No | Use `BeginTx(ctx, &sql.TxOptions{ReadOnly: true})` for reads (routes to **Slave**) or `BeginTx(ctx, nil)` for writes (**Master**) |
| `CREATE TEMP TABLE` | No | Execute inside `BeginTx` with `ON COMMIT DROP` |
| `pg_advisory_lock` | No | Use `pg_advisory_xact_lock` inside `BeginTx` |
| `SELECT ... FOR UPDATE` | Routed to Master, but lock is released immediately under autocommit | Always execute inside `BeginTx` |

### Read-Only Transactions & PostgreSQL RLS on Replicas

By default, `BeginTx(ctx, nil)` (or `ReadOnly: false`) routes strictly to **Master** because the router cannot know ahead of time whether a later statement will write.

However, when you explicitly pass `&sql.TxOptions{ReadOnly: true}` (and `sqlflux.WithMaster(ctx)` is not set), `sqlflux` routes the transaction to a **healthy Slave** and pins a single physical connection until `Commit()` or `Rollback()`. This enables **PostgreSQL Row-Level Security (RLS)** and `REPEATABLE READ` snapshot reads to scale horizontally across read replicas without loading the Master:

```go
tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
if err != nil {
    return err
}
defer tx.Rollback()

// Scoped to this pinned Slave connection and cleared automatically on Commit/Rollback:
if _, err := tx.ExecContext(ctx, "SELECT set_config('app.tenant_id', $1, true)", tenantID); err != nil {
    return err
}

rows, err := tx.QueryContext(ctx, "SELECT id, amount FROM invoices ORDER BY created_at DESC LIMIT 50")
// ...
return tx.Commit()
```

> [!NOTE]
> If all Slaves are unavailable and `DisableReadFallback` is `false` (the default), read-only transactions automatically fall back to `Master`. Passing `sqlflux.WithMaster(ctx)` always pins even read-only transactions to `Master` for Read-Your-Writes consistency. Transactions requesting `sql.LevelSerializable` are also routed to `Master` even when `ReadOnly: true`, because PostgreSQL hot standbys reject serializable isolation mode.

---

## 6. Zero-Dependency Observability

`sqlflux` never forces Prometheus, OpenTelemetry, or a specific logger into your dependency tree. Instead, expose metrics and alerts through two zero-dependency primitives:

### Lock-Free `router.Stats()`
Poll `router.Stats()` periodically (or from a Prometheus collector callback):

```go
s := router.Stats()
// s.MasterQueries       — total statements dispatched to Master nodes
// s.SlaveQueries        — total statements dispatched to Slave nodes
// s.FailoverEvents      — successful reactive or health-check leader transitions
// s.LagEvictions        — times a replica was excluded due to MaxReplicationLag
// s.SplitBrainErrors    — writes rejected due to dual-Master detection
// s.CircuitBreakerTrips — times a node entered passive Circuit Breaker cooldown
```

### Event Hooks (`Config.Hooks`)
Wire structured logging, PagerDuty, or Slack alerts via `WithHooks`:

```go
sqlflux.WithHooks(sqlflux.Hooks{
    OnRoleChange: func(shard int, node string, oldRole, newRole sqlflux.NodeRole) {
        slog.Info("node role changed", "shard", shard, "node", node, "old", oldRole, "new", newRole)
    },
    OnFailover: func(shard int, newMaster string) {
        slog.Warn("cluster failover completed", "shard", shard, "master", newMaster)
    },
    OnSplitBrain: func(shard int, masters []string) {
        slog.Error("CRITICAL: split-brain detected, writes blocked", "shard", shard, "master_count", len(masters))
    },
    OnHealthError: func(shard int, err error) {
        slog.Error("health probe or hook error", "shard", shard, "err", err)
    },
})
```

> [!NOTE]
> `sqlflux` always passes credential-free labels (via `SafeNodeLabel`, e.g. `postgres://pg-1:5432/app`) to hooks — never raw passwords. Hook invocations inside `HealthChecker` are wrapped in `recover()` so a panic in user hook code never terminates background health monitoring. Keep hooks fast and non-blocking.

---

## 7. Contributor & Engineering Standards

When extending `sqlflux`:
- Keep the root `go.mod` strictly at **zero external dependencies**.
- Never introduce `sync.Mutex` or `sync.RWMutex` into the query execution hot path.
- Run `go test -race ./...` and verify `0 allocs/op` on node-selection benchmarks (`go test -bench=. -benchmem ./...`).
- Document every exported symbol with concise GoDoc comments following standard Go conventions.
