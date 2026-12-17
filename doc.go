// Package sqlflux provides a zero-dependency, lock-free adaptive SQL router,
// automatic failover engine, and virtual database/sql/driver for Go 1.22+.
//
// # Zero-Migration Scaling
//
// Start an application with a single SQL database node and scale to
// Master + Read Replicas, Auto-Failover, and Horizontal Sharding purely
// through configuration changes without rewriting repositories or SQL queries.
//
// # Dual API
//
// sqlflux exposes two APIs backed by the same lock-free core:
//   - [OpenDB] returns a standard [*database/sql.DB] compatible with database/sql,
//     sqlx, GORM, sqlc, Bun, Ent, and migration tools.
//   - [New] returns a direct [*Router] for maximum throughput and explicit shard
//     targeting via [Router.Shard].
//
// # Hot-Path Guarantees
//
// Query routing, shard selection, replica balancing, passive circuit breaking,
// and statistics recording perform zero mutex locks, reading from immutable
// cluster snapshots published via atomic.Pointer.
package sqlflux
