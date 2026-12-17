# ADR 0005: Split-Brain Guard and Reactive Failover

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

In high-availability SQL deployments (Patroni, repmgr, AWS RDS Multi-AZ, Cloud SQL, MySQL Group Replication / Orchestrator), two distinct failure classes arise:
1. **Expected Leader Transition (Failover):** The primary crashes or steps down and a replica is promoted within seconds. If the router waits for the next periodic `HealthCheckInterval` (e.g., 2 seconds), all write traffic during that window fails.
2. **Split-Brain (Dual Primary):** During a network partition or misconfigured fencing, two nodes simultaneously accept writes (`pg_is_in_recovery() == false` or `@@read_only == 0`). Silently picking one primary risks catastrophic data divergence.

## Decision

Implement a dual-layer defense combining **Reactive Failover** for fast recovery and a strict **Split-Brain Guard** for data safety:

1. **Reactive On-Error Discovery & Write-Safe Retry (`DisableFailoverRetry: false`):**
   - When a write or query fails with a transport error or a database read-only error (PostgreSQL `25006` / read-only transaction, MySQL `1290`/`1836`), the router immediately triggers an out-of-band role discovery pass across all nodes in that shard.
   - Concurrent failures on the same shard coalesce onto a single in-flight discovery probe to prevent thundering-herd probe storms.
   - If a single new `RoleMaster` is discovered, the cluster's `atomic.Pointer[Topology]` is swapped, `Hooks.OnFailover` is invoked, and `Stats.FailoverEvents` is incremented.
   - **Strict Write Retry Safety:** Automatic write retry (`MaxFailoverRetries`, default `1`, never mid-transaction) is ONLY performed when the error proves the write was **not** committed on the old primary (`25006`/read-only, pre-send dial/connection refused, `driver.ErrBadConn`). Ambiguous mid-flight `EOF` after sending a write triggers rediscovery for subsequent traffic but does **not** blindly replay the write (preventing duplicate `INSERT`s).
2. **Strict Split-Brain Guard (`ErrSplitBrain`):**
   - Whenever either periodic `HealthChecker` or reactive discovery observes `>= 2` nodes reporting `RoleMaster` in the same shard, the published `Topology` sets `Master = nil` and `SplitBrain = true`.
   - All writes and `BeginTx` calls on that shard immediately return `sqlflux.ErrSplitBrain`, `Stats.SplitBrainErrors` increments, and `Hooks.OnSplitBrain` fires.
   - Writes remain blocked until a subsequent check confirms at most one `RoleMaster`.

## Consequences

- **Positive:** Sub-second failover recovery without application restarts; hard safety guarantee preventing accidental writes during dual-primary incidents; zero automatic retry of partially executed multi-statement transactions.
- **Negative:** Brief read-only stall during genuine split-brain until cluster consensus/fencing resolves the dual master — which is the strictly safer failure mode (CP over silent data corruption).
