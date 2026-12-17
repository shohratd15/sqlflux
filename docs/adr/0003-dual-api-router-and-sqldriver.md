# ADR 0003: Dual API over a Shared Core (`Router` & Virtual `sql/driver`)

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

Go teams use a wide variety of database abstractions:
- Many projects rely on `*sql.DB` directly or via ecosystem libraries (`jmoiron/sqlx`, `gorm.io/gorm`, `sqlc`, `Bun`, `goose`, `golang-migrate`).
- Performance-critical services often prefer a direct typed router client without the extra `database/sql/driver` interface boxing and `driver.NamedValue` conversion overhead.

Shipping only a custom client alienates ORM/`sqlx` users; shipping only a `database/sql/driver` imposes unnecessary overhead on direct callers and makes explicit shard chaining (`router.Shard(key)`) awkward.

## Decision

Expose a **Dual API** backed by a single shared core engine (`Router` + `internal/topology` + `internal/sqlparse`):

1. **Virtual SQL Driver (`sqlflux.OpenDB(cfg, opts...) -> (*sql.DB, error)`):**
   - Implemented in `internal/sqldriver` via `driver.Connector`, `driver.Conn`, `driver.ConnBeginTx`, `driver.ExecerContext`, `driver.QueryerContext`, `driver.Stmt`, `driver.Pinger`, `driver.Validator`, and `driver.SessionResetter`.
   - Reads routing overrides (`WithMaster`, `WithShard`) from `context.Context` so existing ORM and repository signatures remain unchanged.
   - Delegates `sqlDB.Close()` directly to `router.Close(ctx)` and synchronizes outer `*sql.DB` pool sizing with inner node pools.
2. **Direct Client (`sqlflux.New(cfg, opts...) -> (*Router, error)`):**
   - Exposes `ExecContext`, `QueryContext`, `QueryRowContext`, `BeginTx`, `Shard(key)`, `ShardIndex(idx)`, `UpdateShards`, `Stats`, and `Close(ctx)` directly against the inner `*sql.DB` node pools without double-wrapping through `database/sql/driver`.

## Consequences

- **Positive:** One routing, failover, and health-checking implementation serves both drop-in `*sql.DB` adoption and ultra-low-overhead direct usage; Zero-Migration Scaling works identically across both APIs.
- **Negative:** The virtual driver layer must carefully handle `database/sql` lifecycle semantics (such as `driver.NamedValue` forwarding, `BeginTx` physical connection pinning, and `Pool Sizing Sync`).
