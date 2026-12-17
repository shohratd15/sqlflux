# Auto-Failover, Replication Lag, Split-Brain & Circuit Breaker

Production databases fail in subtle ways: primary promotions during maintenance, lagging replicas serving stale data, asymmetric network partitions causing dual-primary split-brain, and gray failures where a single replica hangs or drops packets. `sqlflux` provides four coordinated reliability mechanisms to survive these scenarios without application restarts.

---

## 1. Dynamic Role Detection (`RoleDetector`)

Rather than hardcoding which DSN is Master and which DSNs are Slaves, `sqlflux` dynamically probes each node using the `RoleDetector` interface:

```go
type RoleDetector interface {
    DetectRole(ctx context.Context, db *sql.DB) (NodeRole, error)
    ReplicationLag(ctx context.Context, db *sql.DB) (time.Duration, error)
}
```

### Built-in Detectors

| Detector | Role Probe | Lag Probe | Use Case |
| :--- | :--- | :--- | :--- |
| `PostgresRoleDetector()` | `SELECT pg_is_in_recovery()` (`false` -> `RoleMaster`, `true` -> `RoleSlave`) | Checks `pg_stat_wal_receiver` activity + `pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn()` + `now() - pg_last_xact_replay_timestamp()` (avoids false `0` lag when WAL receiver disconnects) | PostgreSQL, TimescaleDB, Citus, Patroni, repmgr, CloudNativePG, AWS RDS/Aurora PG, Yandex Managed PostgreSQL |
| `MySQLRoleDetector()` | `SELECT @@read_only OR @@super_read_only OR @@innodb_read_only` (`0` -> `RoleMaster`, `1` -> `RoleSlave`) — compatible with Aurora MySQL v3 (`@@innodb_read_only`) | `Seconds_Behind_Source` / `Seconds_Behind_Master` from replica status | MySQL 8+, MariaDB, Percona, AWS RDS/Aurora MySQL, SingleStore |
| `ClickHouseRoleDetector()` | Probes node liveness (`SELECT 1`) and `system.replicas` (`is_readonly` indicates Keeper loss, not a slave role); recommended with peer/multi-primary routing | `absolute_delay` from `system.replicas` (max across replicated tables) | ClickHouse clusters (multi-writer ReplicatedMergeTree / OLAP balancing) |
| `StaticRoleDetector()` | Uses `NodeConfig.Role` directly (no SQL probe) | Always returns `0` | Single-node setups, SQLite, DuckDB, CockroachDB, YugabyteDB, TiDB, Spanner, Snowflake, Trino, static topologies |
| `CustomRoleDetector(roleFn, lagFn)` | User-supplied callback `func(ctx, *sql.DB) (NodeRole, error)` | Optional user-supplied callback `func(ctx, *sql.DB) (time.Duration, error)` | MSSQL AlwaysOn AG, Oracle Data Guard, ScyllaDB/SQL adapters, or custom internal DB proxies |

### Writing a 5-Line Custom Detector (Any SQL-Compatible DB)

For engines like Microsoft SQL Server (AlwaysOn AG) or Oracle (Data Guard), plug in your exact SQL check without implementing a full struct:

```go
mssqlDetector := sqlflux.CustomRoleDetector(
    func(ctx context.Context, db *sql.DB) (sqlflux.NodeRole, error) {
        var isPrimary bool
        err := db.QueryRowContext(ctx, "SELECT CASE WHEN DATABASEPROPERTYEX(DB_NAME(), 'Updateability') = 'READ_WRITE' THEN 1 ELSE 0 END").Scan(&isPrimary)
        if err != nil {
            return sqlflux.RoleUnknown, err
        }
        if isPrimary {
            return sqlflux.RoleMaster, nil
        }
        return sqlflux.RoleSlave, nil
    },
    nil, // Optional lag probe (nil disables lag checks)
)
```

---

## 2. Background `HealthChecker`

When a `Router` starts with a non-static `RoleDetector` (or `HealthCheckInterval > 0`), it launches a single background health-checker goroutine per `Router` driven by `time.Ticker` (default `HealthCheckInterval: 2s`, `HealthCheckTimeout: 1s`):

1. Probes all nodes across all shards concurrently within `HealthCheckTimeout`.
2. Evaluates reachability, current role (`RoleMaster` vs `RoleSlave`), and replication lag (for slaves when `MaxReplicationLag > 0`). Confirmed nodes retain their last known role across transient probe timeouts until `HealthCheckFailureThreshold` (default `3`) consecutive probes fail, unless another live node is confirmed `RoleMaster`.
3. Emits `Hooks.OnRoleChange(shard, node, oldRole, newRole)` on role transitions, and fires `Stats.LagEvictions` / `Hooks.OnSplitBrain` as edge-triggered events on state transitions.
4. Builds a fresh immutable `&Topology{Master, Slaves, SplitBrain}` snapshot and publishes it via `cluster.topology.Store(newTopo)`.
5. Terminates cleanly on `Router.Close(ctx)` via context cancellation + `sync.WaitGroup` (zero goroutine leaks).

---

## 3. Reactive Failover (`On-Error Discovery` + `RetryOnFailover`)

Waiting up to `HealthCheckInterval` (e.g., 2 seconds) after a leader switch causes a burst of failed writes. `sqlflux` eliminates this window with reactive failover:

```mermaid
sequenceDiagram
    participant App as Application
    participant R as sqlflux Router
    participant OldM as Old Master (demoted/down)
    participant NewM as New Master (promoted)

    App->>R: ExecContext(ctx, "INSERT ...")
    R->>OldM: Execute write
    OldM-->>R: Error (read-only 25006 / ErrBadConn / EOF)
    Note over R: Detect failover-eligible error<br/>Trigger singleflight rediscovery
    R->>OldM: DetectRole() -> RoleSlave / unreachable
    R->>NewM: DetectRole() -> RoleMaster
    Note over R: Atomic topology.Store(newTopo)<br/>Emit OnFailover + increment FailoverEvents
    R->>NewM: Retry write (RetryOnFailover)
    NewM-->>R: Success
    R-->>App: sql.Result (transparent to caller)
```

### Trigger Conditions (Write-Safety First)
Reactive discovery triggers on transport or read-only errors, while **automatic write retry** (`DisableFailoverRetry: false`) is strictly limited to errors that guarantee the statement was **not** committed on the old primary (preventing duplicate `INSERT`s):
- Database read-only errors indicating a demoted primary (PostgreSQL `SQLSTATE 25006` / `"cannot execute ... in a read-only transaction"`, MySQL error `1290` / `1836` / `"--read-only"`).
- Pre-execution connection failures (`driver.ErrBadConn`, dial / `connection refused` before the statement was sent).
- **Ambiguous mid-flight `EOF` / broken pipe after sending a write** triggers background role rediscovery so *subsequent* writes move to the new Master immediately, but does **not** blindly replay the ambiguous write.

### Safeguards
- **Coalesced Rediscovery:** Concurrent goroutines hitting the same failed Master coalesce onto a single in-flight discovery probe per shard (preventing probe storms against the database).
- **Bounded Retries:** Enabled by default (`DisableFailoverRetry: false`, `MaxFailoverRetries: 1`).
- **Read-Replica Retry (`DisableReadRetry: false`):** When an idempotent `SELECT` fails on a Slave with a transport error (`EOF`, `driver.ErrBadConn`, connection refused) — e.g., during a rolling replica restart — `sqlflux` records a failure on that Slave's passive circuit breaker and transparently retries once on the next healthy Slave (or `Master` when `DisableReadFallback: false`).
- **Partial Availability on Startup:** `sqlflux.New` / `OpenDB` succeeds in degraded mode as long as at least one healthy node is reachable per shard; temporarily unavailable replicas are automatically brought into rotation by `HealthChecker` once they recover.
- **Transaction Safety:** Retries are **never** performed automatically mid-transaction after `BeginTx` has started executing user statements, avoiding duplicate or partial transaction side effects. Only fresh single-statement calls (and initial `BeginTx` connection acquisition before user work starts) are retried transparently.
- **No Retry on Split-Brain:** If rediscovery finds a split-brain state, `sqlflux` aborts immediately with `ErrSplitBrain`.

---

## 4. Replication Lag Protection (`MaxReplicationLag`)

Eventual consistency becomes dangerous when a replica falls seconds or minutes behind the primary (e.g., during heavy batch backfills or disk I/O contention).

- Configure `MaxReplicationLag: 500 * time.Millisecond` (disabled when `0`).
- During each health check cycle, every `RoleSlave` node is queried for replication lag.
- If `lag > MaxReplicationLag`:
  - The node is omitted from the newly built `Topology.Slaves` slice.
  - `Stats.LagEvictions` is incremented atomically.
- The node remains monitored in the background; once `lag <= MaxReplicationLag`, it is automatically re-included in the next `Topology` snapshot.
- If **all** slaves are evicted for lag and `DisableReadFallback` is `false` (the default), reads automatically fall back to `Master`.

> [!NOTE]
> On idle PostgreSQL clusters where no writes have occurred recently, `now() - pg_last_xact_replay_timestamp()` grows even though the replica is fully caught up. Conversely, if the WAL receiver disconnects, `pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn()` both freeze while the replica falls behind. `PostgresRoleDetector` checks `pg_stat_wal_receiver` activity alongside `receive_lsn = replay_lsn` so idle caught-up replicas report `0` lag while disconnected replicas are still detected.

---

## 5. Split-Brain Guard (`ErrSplitBrain`)

During a network partition or misconfigured HA failover, two nodes in the same shard may simultaneously report `RoleMaster`. Continuing to accept writes would cause irreversible data divergence.

- Whenever `HealthChecker` or reactive discovery detects **more than one** `RoleMaster` in a shard:
  1. `Topology.Master` is set to `nil` and `Topology.SplitBrain` is set to `true`.
  2. `Stats.SplitBrainErrors` is incremented.
  3. `Hooks.OnSplitBrain(shard, masterDSNs)` is invoked so your alerting pipeline fires immediately.
  4. All write requests and `BeginTx` calls on that shard fail fast with `sqlflux.ErrSplitBrain`.
- Once the cluster resolves the conflict and exactly one `RoleMaster` remains, the next health check restores normal write traffic automatically.

---

## 6. Passive Circuit Breaker

Even before the next `HealthChecker` tick fires, a single degraded replica can cause repeated timeouts on the read path. Each `Node` embeds a lock-free passive Circuit Breaker (`internal/topology/breaker.go`):

- **Success:** Resets `consecutiveFailures` to `0` (`RecordSuccessSince(startedNano)` ignores stale pre-trip completions so slow requests cannot prematurely close a newly tripped circuit).
- **Infrastructure Failure:** Increments `consecutiveFailures` (`atomic.Add(1)`).
  - Application-level SQL errors (constraint violations, syntax errors, `sql.ErrNoRows`) and **caller-initiated context cancellations (`context.Canceled`) or caller deadlines** do **not** trip the breaker — client disconnects must never evict healthy database nodes.
- **Trip:** When `consecutiveFailures >= CircuitBreakerThreshold` (default `3`), the breaker atomically transitions available -> cooldown via CAS (`now + CircuitBreakerCooldown`, default `5s`) and increments `Stats.CircuitBreakerTrips` **exactly once per trip**.
- **Bypass on Hot Path:** When picking a slave, the balancer checks `node.IsAvailable(nowNano)` (a single atomic load). Tripped nodes are skipped immediately in nanoseconds without waiting for `HealthChecker`.
- **Half-Open Recovery:** After `CircuitBreakerCooldown` expires (or when `HealthChecker` succeeds), the node becomes eligible again; a single success closes the circuit, while a failure re-opens cooldown.

---

## 7. Hot Reload (`UpdateShards`)

To replace nodes, rotate credentials, or scale read replicas without process restarts:

```go
if err := router.UpdateShards(ctx, newShardConfigs); err != nil {
    log.Printf("hot reload rejected: %v", err)
}
```

1. Validates `newShardConfigs` before touching live state (invalid configs leave the existing topology completely untouched).
2. Reuses or opens pools according to the ownership rules and runs initial role discovery.
3. Atomically replaces the active shard table inside `Router`.
4. Gracefully closes superseded `owned` pools asynchronously without dropping in-flight queries.
