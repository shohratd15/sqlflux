# ADR 0004: Virtual Prepared Statements without Connection Pinning

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

In standard `database/sql`, calling `db.PrepareContext(ctx, query)` prepares a statement on a specific physical TCP connection (`driver.Conn`). In a multi-node routing router with read replicas, failover, and PgBouncer transaction pooling, permanently binding a `driver.Stmt` to one physical connection causes critical failures:
1. If a read replica fails or is evicted due to `MaxReplicationLag`, executing the prepared statement fails with `prepared statement "..." does not exist` or broken-pipe errors.
2. If a Master fails over to a newly promoted replica, previously prepared statements are invalid on the new primary.
3. Binding a `SELECT` prepared statement to one replica defeats load balancing across replicas.

## Decision

`internal/sqldriver` implements a **virtual, connection-independent `driver.Stmt`**:

1. **Outside a Transaction:**
   - `Conn.PrepareContext(ctx, query)` validates the router state (rejecting with `ErrClosed` if closed) and returns a lightweight virtual `stmt` holding the SQL string and pre-classified query intent (`isWrite`), **without** pinning a physical TCP connection.
   - On `stmt.ExecContext(ctx, args)` or `stmt.QueryContext(ctx, args)`, the virtual statement dispatches the parameterized query through the `Router` hot path to the currently selected healthy node (respecting `WithMaster`, `WithShard`, replica balancing, circuit breaker, and `RetryOnFailover`).
   - Each physical node pool's underlying driver (e.g., `pgx` statement cache or MySQL binary protocol) can still cache prepared statements per physical connection transparently.
2. **Inside a Transaction (`BeginTx`):**
   - Because an active transaction already pins a single physical `*sql.Conn` on the target shard's `Master`, statements prepared inside the transaction execute directly against that pinned physical transaction (`*sql.Tx`).

## Alternatives Considered

- **Pinning `driver.Stmt` to a single physical `*sql.Conn`:** Breaks replica load balancing, causes `prepared statement does not exist` on failover and PgBouncer, and leaks connections if callers keep long-lived `*sql.Stmt` handles.
- **Eagerly preparing on all nodes in the cluster:** Fails when new nodes join via `UpdateShards`, wastes server memory on unused nodes, and complicates partial-failure rollback.

## Consequences

- **Positive:** Prepared statements seamlessly survive replica rotations, lag evictions, failovers, and PgBouncer transaction pooling; `SELECT` prepared statements remain load-balanced across all healthy replicas.
- **Negative:** SQL syntax errors in `PrepareContext` for non-transactional queries are surfaced at execution time rather than prepare time, which is an intentional and standard trade-off in virtual SQL routers and transaction poolers.
