# `sqlflux` Documentation

Welcome to the technical documentation for **`sqlflux`** (`github.com/shohratd15/sqlflux`) — a zero-dependency, lock-free adaptive SQL router, automatic failover engine, and virtual `database/sql/driver` for Go 1.22+.

## Guide Index

| Document | Audience | What You Will Learn |
| :--- | :--- | :--- |
| [Configuration Guide](./configuration.md) | All users | Copy-paste config recipes (1-node, PostgreSQL HA, ClickHouse, Multi-Shard, External Pools) and full field-by-field reference with defaults |
| [Architecture Overview](./architecture.md) | Systems engineers, contributors | Two-tier `Router -> Cluster` design, lock-free `atomic.Pointer[Topology]` hot path, SQL classification, and Dual API internals |
| [Zero-Migration Scaling Guide](./scaling-guide.md) | Application & backend developers | Step-by-step evolution from 1 database node to Master + Read Replicas and horizontal sharding via config changes alone |
| [Auto-Failover, Lag & Split-Brain](./failover-and-lag.md) | SREs, platform engineers | `RoleDetector` (PostgreSQL, MySQL, ClickHouse, Static, Custom), `HealthChecker`, reactive `RetryOnFailover`, `MaxReplicationLag`, Split-Brain Guard, Circuit Breaker, and Hot Reload |
| [Databases, Frameworks & Proxies](./integrations.md) | Backend developers | Supported SQL engines (PostgreSQL, MySQL, ClickHouse, CockroachDB, TiDB, SQLite, DuckDB, MSSQL, Oracle, Spanner) and tools (`database/sql`, `sqlx`, `GORM`, `sqlc`, `Bun`, `Ent`, `goose`, `PgBouncer`) |
| [Best Practices & Pool Sizing](./best-practices.md) | Production engineers | Pool sizing synchronization, ownership rules, Read-Your-Writes (`WithMaster`), session state safety, observability, and parallel graceful shutdown |
| [Engineering Roadmap](./roadmap.md) | Maintainers, contributors | Iterative implementation plan, milestones, verification gates, and package layout |

## Architecture Decision Records (ADRs)

All major architectural trade-offs are documented in [`docs/adr/`](./adr/):

- [ADR 0001 — Zero-Dependency Core Module](./adr/0001-zero-dependency-core.md)
- [ADR 0002 — Lock-Free Atomic Topology Snapshots](./adr/0002-lock-free-atomic-topology.md)
- [ADR 0003 — Dual API over a Shared Core (`Router` & Virtual `sql/driver`)](./adr/0003-dual-api-router-and-sqldriver.md)
- [ADR 0004 — Virtual Prepared Statements without Connection Pinning](./adr/0004-virtual-prepared-statements.md)
- [ADR 0005 — Split-Brain Guard and Reactive Failover](./adr/0005-split-brain-and-reactive-failover.md)
- [ADR 0006 — Connection Pool Ownership and Parallel Graceful Shutdown](./adr/0006-pool-ownership-and-parallel-shutdown.md)

## Quick Navigation by Topic

- **Starting a new project?** Read the [Zero-Migration Scaling Guide](./scaling-guide.md) first.
- **Plugging into GORM or sqlx?** Jump to [Framework & Proxy Integrations](./integrations.md).
- **Deploying to production with Patroni / AWS RDS / Cloud SQL / PgBouncer?** Review [Auto-Failover, Lag & Split-Brain](./failover-and-lag.md) and [Best Practices & Pool Sizing](./best-practices.md).
- **Contributing code or reviewing PRs?** Read the [Engineering Roadmap](./roadmap.md) and [Best Practices](./best-practices.md).
