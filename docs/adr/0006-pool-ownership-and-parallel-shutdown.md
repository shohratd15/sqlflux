# ADR 0006: Connection Pool Ownership and Parallel Graceful Shutdown

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

Users initialize `sqlflux` in two distinct ways:
1. **DSN-based configuration (common case):** Users supply DSN strings and expect `sqlflux` to open, configure, and eventually close all underlying `*sql.DB` pools.
2. **Pre-configured `*sql.DB` pools (enterprise/cloud case):** Users construct `*sql.DB` pools externally (e.g., using custom mTLS certificates, AWS RDS IAM authentication, or GCP Cloud SQL connectors) and share or manage their lifecycle outside `sqlflux`.

Additionally, closing dozens of database pools sequentially during container shutdown (`SIGTERM`) can easily exceed Kubernetes termination grace periods if a single unresponsive node blocks `db.Close()`.

## Decision

1. **Explicit Ownership Rule:**
   - Every `Node` records a boolean `owned` flag.
   - Nodes created from `NodeConfig.DSN` have `owned = true`.
   - Nodes created from `NodeConfig.DB` have `owned = false` by default, unless the user explicitly sets `Config.CloseExternalPools = true`.
   - Only pools with `owned == true` are closed by `Router.Close(ctx)` or during `UpdateShards` cleanup.
2. **Parallel Context-Bounded Graceful Shutdown (`Close(ctx context.Context) error`):**
   - **Step 1 (Atomic Gate):** `r.closed.CompareAndSwap(false, true)` rejects all subsequent queries and `BeginTx` calls with `sqlflux.ErrClosed` and makes repeated `Close` calls idempotent.
   - **Step 2 (Stop Background Workers):** Cancels the `HealthChecker` context and blocks on `sync.WaitGroup` until all background goroutines exit (guaranteeing zero goroutine leaks).
   - **Step 3 (Concurrent Pool Close):** Spawns a goroutine per `owned` `*sql.DB` across all shards to invoke `db.Close()` in parallel while monitoring `ctx.Done()`.
   - **Step 4 (Aggregate Errors):** Combines all pool close errors (and `ctx.Err()` if the deadline expires first) using `errors.Join`.
   - In `sqlflux.OpenDB(cfg)` mode, `sqlDB.Close()` delegates cleanly to `router.Close(ctx)` via the `driver.Connector` (`io.Closer`).

## Consequences

- **Positive:** Prevents accidental closure of externally managed pools; prevents hung nodes from blocking shutdown of healthy shards; guarantees zero background goroutine leaks verified under `-race`.
- **Negative:** If `ctx` expires before a hung driver's `db.Close()` returns, `Close(ctx)` returns `ctx.Err()` promptly while the blocked `db.Close()` goroutine remains bound to the driver's own timeout — callers are advised to configure driver-level connection/dial timeouts in DSNs.
