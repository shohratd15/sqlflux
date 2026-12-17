# ADR 0001: Zero-Dependency Core Module

- **Status:** Accepted
- **Date:** 2026-12-07

## Context

Infrastructure libraries in the Go database ecosystem frequently pull in heavy transitive dependency trees: specific database drivers (`pgx`, `lib/pq`, `go-sql-driver/mysql`), logging frameworks (`zap`, `zerolog`), metric registries (`prometheus/client_golang`), or ORM adapters. This causes:
- Dependency version conflicts across consumer microservices.
- Unnecessary binary bloat and supply-chain audit overhead.
- Lock-in to a single SQL driver or observability vendor.

## Decision

The root Go module (`github.com/shohratd15/sqlflux`) MUST maintain **zero external dependencies** and import exclusively from the Go 1.22+ standard library (`database/sql`, `database/sql/driver`, `sync/atomic`, `sync`, `context`, `errors`, `strings`, `time`, `math/rand/v2`, `hash/fnv`).

1. **Driver Agnosticism:** Physical connections are opened via `sql.Open(driverName, dsn)` or accepted as pre-built `*sql.DB` pools. Consumers register whichever driver they prefer (`pgx/v5/stdlib`, `lib/pq`, `go-sql-driver/mysql`, `modernc.org/sqlite`, etc.).
2. **Observability Without Vendor Lock-In:** Exposed via atomic `Stats()` snapshots and plain Go function hooks (`OnRoleChange`, `OnFailover`, `OnSplitBrain`).
3. **Strict Isolation of Examples & Integration Tests:** Any code requiring third-party drivers or ORMs (`gorm`, `sqlx`, `pgx`) MUST live in separate Go sub-modules (`examples/go.mod`, `integration/go.mod`) so `go get github.com/shohratd15/sqlflux` never imports external packages.

## Consequences

- **Positive:** Trivial adoption in regulated or security-sensitive codebases; zero dependency diamond conflicts; fast compilation; small audit surface.
- **Negative:** Utilities such as SQL lexing, consistent hashing, and singleflight probe coalescing must be implemented cleanly in-house using standard primitives.
- **Enforcement:** CI runs a check verifying that the root `go.mod` contains no `require` directives.
