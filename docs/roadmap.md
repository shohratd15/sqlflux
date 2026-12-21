# Engineering Roadmap & Implementation Plan

This document tracks the end-to-end engineering plan for **`sqlflux`** (`github.com/shohratd15/sqlflux`).

> **Core Invariants (Non-Negotiable):**
> 1. Root `go.mod` must have **0 external dependencies** (Go 1.22+ standard library only).
> 2. Hot path (`Query`, `Exec`, shard selection, node selection) must be **100% Lock-Free** (`atomic.Pointer`, `atomic.Uint64`, `atomic.Bool`, `atomic.Int64` — zero `sync.Mutex`/`sync.RWMutex`).
> 3. Every change must pass `go test -race ./...`, linter checks, and allocation benchmarks (`b.ReportAllocs()`).
> 4. Third-party drivers (`pgx`, `go-sql-driver/mysql`) and ORMs (`gorm`, `sqlx`) are strictly isolated inside `examples/` and `integration/` sub-modules.

---

## Architecture Delivery Flow

```mermaid
flowchart LR
    M0["Phase 0\nDocs, ADRs, AGENTS.md"] --> M1["Step 1\nBootstrap, Config,\nLock-Free Topology & Breaker"]
    M1 --> M2["Step 2\nSQL Parser, Context,\nSharding & Router + Close(ctx)"]
    M2 --> M3["Step 3\nRoleDetector, HealthChecker,\nLag Guard, Split-Brain & Failover"]
    M3 --> M4["Step 4\nVirtual sql/driver,\nSafe Stmt & Public API"]
    M4 --> M5["Step 5\nExamples & Docker\nIntegration Suite"]
```

---

## Phase 0 — Documentation, ADRs & Repository Governance (Mode A)
- [x] Configuration guide & recipes (`docs/configuration.md`)
- [x] Architecture overview (`docs/architecture.md`)
- [x] Zero-Migration Scaling guide (`docs/scaling-guide.md`)
- [x] Failover, replication lag, split-brain & circuit breaker guide (`docs/failover-and-lag.md`)
- [x] Framework, ORM & PgBouncer integrations guide (`docs/integrations.md`)
- [x] Production best practices & pool sizing guide (`docs/best-practices.md`)
- [x] Engineering roadmap (`docs/roadmap.md`)
- [x] Architecture Decision Records (`docs/adr/0001..0006`)
- [x] AI agent engineering guidelines (`AGENTS.md`)
- [x] Repository showcase (`README.md`)

---

## Phase 1 — Bootstrap, Configuration & Lock-Free Topology (Mode B — Step 1)

### 1.1 Module & Quality Infrastructure
- [x] `go.mod`: clean zero-dependency module (`module github.com/shohratd15/sqlflux`, `go 1.22`).
- [x] `errors.go`: sentinel errors (`ErrClosed`, `ErrSplitBrain`, `ErrNoMaster`, `ErrNoAvailableNodes`, `ErrInvalidConfig`, `ErrShardOutOfRange`).
- [x] `doc.go`: package-level GoDoc for `pkg.go.dev`.
- [x] `.golangci.yml`, `Makefile` (`test`, `race`, `bench`, `lint`, `check-deps`), `.github/workflows/ci.yml` (`golangci-lint-action@v7`, `permissions: contents: read`).

### 1.2 Config, DSN Hygiene, Options & Zero-Dependency Observability
- [x] `config.go` & `dsn.go`: `Config` (safe zero-value `DisableReadFallback`, `DisableFailoverRetry`, `DisableReadRetry`), `ShardConfig` (unique `ID`), `NodeConfig` (`Weight` in `1..100`), `PoolConfig`, `NodeRole`, `Validate()`, `RedactDSN()`, `SafeNodeLabel()`.
- [x] `balancer.go`, `detector.go`, `options.go`: `Balancer`, `RoleDetector` (compile-time aligned with `topology.Role`), functional options.
- [x] `metrics.go`: cache-line-padded lock-free atomic counters, `Stats`, `Hooks` (credential-free node labels).

### 1.3 Lock-Free Cluster Topology & Passive Circuit Breaker
- [x] `internal/topology/breaker.go`: lock-free passive Circuit Breaker (CAS trip counting, `RecordSuccessSince` anti-flapping, ignores caller `context.Canceled`).
- [x] `internal/topology/cluster.go`: `Node`, immutable GCD-weighted `Topology` snapshot inside `atomic.Pointer[Topology]`, `RoundRobin` / `Random`, single-node always-read fast path, `IncludeMasterInReads`, `PickSlaveExcluding`.
- [x] Table-driven unit tests with `-race` covering concurrent reads during atomic topology swaps + benchmarks verifying `0 allocs/op`.

---

## Phase 2 — SQL Classifier, Context, Sharding & Router (Mode B — Step 2)

### 2.1 Zero-Alloc SQL Classifier
- [x] `internal/sqlparse/scanner.go` & `classifier.go`: hand-written scanner (no regex) stripping leading whitespace, `--` comments, and `/* ... */` block comments, plus zero-alloc routing hints (`/* sqlflux:master */`, `/* sqlflux:slave */` — never overriding writes).
- [x] Classification rules:
  - Read: `SELECT` (without `INTO` / `INTO OUTFILE` / locking clauses), `WITH ... SELECT` (scanning CTE bodies to ensure no data-modifying CTE!), `SHOW`, `DESCRIBE`, read-only `EXPLAIN` (not `EXPLAIN ANALYZE INSERT/UPDATE/DELETE`).
  - Write: `INSERT`, `UPDATE`, `DELETE`, `REPLACE`, `MERGE`, `CREATE`, `ALTER`, `DROP`, `TRUNCATE`, `SET`, `LOCK`, `EXPLAIN ANALYZE` writes, `SELECT ... INTO`, multi-statement queries (`;`), modifying CTEs (`WITH d AS (DELETE ... RETURNING *) SELECT ...`).
  - Locking reads -> Master: `SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE`, `FOR KEY SHARE`, `LOCK IN SHARE MODE`.
- [x] `internal/sqlparse/classifier_test.go`: exhaustive table-driven tests + `BenchmarkClassify` (`0 allocs/op`).

### 2.2 Context Helpers & Router Core
- [x] `context.go`: zero-alloc typed helpers `WithMaster`, `IsForceMaster`, `WithShard(ctx, key string)`, `WithShardIndex(ctx, idx int)`, `ShardFromContext`.
- [x] `internal/sharding/ring.go` & `router.go` (& `errors.go`):
  - Two-tier shard routing: 1-shard fast path, `Modulo` (`fnv64a`), `ConsistentHash` (virtual-node hash ring keyed by stable `ShardConfig.ID`).
  - Direct API: `router.Shard(key string)`, `router.ShardIndex(idx int)`, `router.ShardCount()`, `ExecContext`, `QueryContext`, `QueryRowContext`, `BeginTx` (`Master` by default or when `LevelSerializable`; `Slave` when `opts.ReadOnly` without `WithMaster`), `PingContext`, `Stats()`.
  - `DisableReadRetry: false`: transparent single retry on next healthy Slave (with breaker feedback; ignoring caller `context.Canceled`) when an idempotent `SELECT` hits a transport error.
  - Parallel Graceful Shutdown `Close(ctx)`: CAS `closed` -> cancel `HealthChecker` + `WaitGroup.Wait()` -> parallel `db.Close()` for `owned` pools respecting `ctx` deadline -> `errors.Join`.
- [x] `router_test.go` & `internal/sharding/ring_test.go`: black-box table-driven unit tests (`package sqlflux_test`) with an in-memory fake SQL driver + hot-path benchmarks (`b.ReportAllocs()`) under `-race`.

---

## Phase 3 — Role Discovery, HealthChecker, Lag Guard & Auto-Failover (Mode B — Step 3)

- [x] `detector.go` & `internal/topology/health.go`:
  - `RoleDetector` interface + built-in `PostgresRoleDetector` (`pg_stat_wal_receiver` + LSN lag check), `MySQLRoleDetector` (`@@read_only OR @@super_read_only OR @@innodb_read_only`), `ClickHouseRoleDetector`, `StaticRoleDetector`, and `CustomRoleDetector`.
  - Background `HealthChecker` (`time.Ticker` at `HealthCheckInterval`, `recover()` around user hooks, clean cancellation via `WaitGroup`) and partial-availability startup (succeed if >= 1 healthy node is reachable per shard).
  - Multi-Primary / Peer mode option (`Config.MultiPrimary` / `WithMultiPrimary`) for multi-writer engines (ClickHouse, CockroachDB, YugabyteDB, TiDB) where writes balance across healthy peers and Split-Brain Guard is disabled.
  - `MaxReplicationLag` eviction and automatic recovery (`Stats.LagEvictions`).
  - Split-Brain Guard (`>= 2` masters -> `ErrSplitBrain`, `Stats.SplitBrainErrors`, `Hooks.OnSplitBrain`).
- [x] Reactive failover & hot reload in `failover.go` & `router.go`:
  - `On-Error Discovery` + singleflight probe coalescing + write-safe retry (`DisableFailoverRetry: false`: retry writes ONLY on guaranteed non-committed errors such as `25006`/read-only, pre-send dial error, `driver.ErrBadConn`; never mid-transaction or on ambiguous post-send `EOF`).
  - `UpdateShards(ctx, shards)` zero-downtime live topology reload with pool reuse, monotonic `Stats()`, and parallel cleanup of superseded `owned` pools.
- [x] `failover_test.go`: deterministic table-driven tests simulating leader demotion/promotion, ambiguous `EOF` write safety, singleflight coalescing, dual-master split-brain, replica lag eviction/recovery, hook panic recovery, multi-primary mode, and hot reload under `-race`.

---

## Phase 4 — Virtual `database/sql/driver` & Public Entrypoints (Mode B — Step 4)

- [x] `internal/sqldriver/connector.go`: `driver.Connector` wrapping `*Router`, closing router on `sqlDB.Close()`.
- [x] `internal/sqldriver/conn.go` & `rows.go`: `driver.Conn`, `driver.ConnBeginTx` (pinning physical `*sql.Conn` on Master, or on Slave when `opts.ReadOnly` without `WithMaster`), `driver.ExecerContext`, `driver.QueryerContext`, `driver.Pinger`, `driver.Validator`, `driver.SessionResetter`, `driver.NamedValueChecker`, and metadata/multi-result-set `driver.Rows`.
- [x] `internal/sqldriver/stmt.go`: failover-safe virtual `driver.Stmt` (no permanent physical connection pinning; delegates cleanly across replica rotations and failovers without `prepared statement does not exist`).
- [x] `sqlflux.go`: public `New(cfg, opts...)` and `OpenDB(cfg, opts...)` with `Pool Sizing Sync`.
- [x] `example_test.go`: runnable GoDoc examples (`ExampleNew`, `ExampleOpenDB`, `ExampleWithMaster`, `ExampleWithShard`).

---

## Phase 5 — Examples & Docker Integration Tests (Mode B — Step 5)

- [x] `examples/go.mod`: isolated module for `pgx`, `go-sql-driver/mysql`, `sqlx`, `gorm`.
- [x] `examples/startup_to_scale/main.go`: single-node -> Master+Replicas -> multi-shard walkthrough.
- [x] `examples/gorm_sqlx/main.go`: `GORM` and `sqlx` integration with `WithMaster` and `WithShard`.
- [x] `integration/go.mod`: isolated module for integration testing.
- [x] `integration/docker-compose.yml`: 1 PostgreSQL Master + 2 Streaming Replicas.
- [x] `integration/failover_integration_test.go` (`//go:build integration`): live primary failover, replica promotion, and lag eviction verification.

---

## Release Readiness Checklist
- [x] `go list -m all` in repo root shows **only** `github.com/shohratd15/sqlflux`.
- [x] `go test -race -count=1 ./...` passes cleanly across all packages.
- [x] `go test -bench=. -benchmem ./...` confirms zero-allocation hot path for SQL classification and node selection.
- [x] `golangci-lint run` passes with zero warnings.
- [x] `go vet ./...` passes cleanly.
