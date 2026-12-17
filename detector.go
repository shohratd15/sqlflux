package sqlflux

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/shohratd15/sqlflux/internal/topology"
)

// Compile-time guarantee that NodeRole and internal topology.Role stay aligned.
const (
	_ uint8 = uint8(RoleUnknown) - uint8(topology.RoleUnknown)
	_ uint8 = uint8(topology.RoleUnknown) - uint8(RoleUnknown)
	_ uint8 = uint8(RoleMaster) - uint8(topology.RoleMaster)
	_ uint8 = uint8(topology.RoleMaster) - uint8(RoleMaster)
	_ uint8 = uint8(RoleSlave) - uint8(topology.RoleSlave)
	_ uint8 = uint8(topology.RoleSlave) - uint8(RoleSlave)
)

const maxDurationSeconds = float64(math.MaxInt64) / float64(time.Second)

// secondsToDuration converts a non-negative floating-point seconds value to
// time.Duration without NaN, Inf, or int64 overflow.
func secondsToDuration(secs float64) time.Duration {
	if secs <= 0 || math.IsNaN(secs) {
		return 0
	}
	if math.IsInf(secs, 1) || secs >= maxDurationSeconds {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(secs * float64(time.Second))
}

// RoleDetector discovers a database node's runtime role (Master or Slave)
// and optionally measures its replication lag.
type RoleDetector interface {
	// DetectRole probes db and returns its current role.
	DetectRole(ctx context.Context, db *sql.DB) (NodeRole, error)

	// ReplicationLag probes a Slave node and returns its current replication lag.
	// Returning (0, nil) indicates zero lag or that lag measurement is disabled.
	ReplicationLag(ctx context.Context, db *sql.DB) (time.Duration, error)
}

// staticMarker allows Router to distinguish StaticRoleDetector from dynamic detectors
// so StaticRoleDetector does not start unnecessary background SQL probes by default.
type staticMarker interface {
	isStaticDetector() bool
}

// StaticRoleDetector returns a RoleDetector that performs no SQL role queries
// and relies strictly on each node's configured NodeConfig.Role.
// Recommended for single-node setups, SQLite, DuckDB, and static topologies.
func StaticRoleDetector() RoleDetector {
	return staticRoleDetector{}
}

type staticRoleDetector struct{}

func (staticRoleDetector) isStaticDetector() bool { return true }

// DetectRole returns RoleUnknown without executing any SQL query.
func (staticRoleDetector) DetectRole(context.Context, *sql.DB) (NodeRole, error) {
	return RoleUnknown, nil
}

// ReplicationLag always returns zero lag for static topologies.
func (staticRoleDetector) ReplicationLag(context.Context, *sql.DB) (time.Duration, error) {
	return 0, nil
}

// CustomRoleDetector builds a RoleDetector from user-supplied callback functions.
// If lagFn is nil, ReplicationLag always returns (0, nil).
func CustomRoleDetector(
	roleFn func(ctx context.Context, db *sql.DB) (NodeRole, error),
	lagFn func(ctx context.Context, db *sql.DB) (time.Duration, error),
) RoleDetector {
	return customRoleDetector{roleFn: roleFn, lagFn: lagFn}
}

type customRoleDetector struct {
	roleFn func(ctx context.Context, db *sql.DB) (NodeRole, error)
	lagFn  func(ctx context.Context, db *sql.DB) (time.Duration, error)
}

// DetectRole invokes the user-supplied role callback.
func (d customRoleDetector) DetectRole(ctx context.Context, db *sql.DB) (NodeRole, error) {
	if d.roleFn == nil {
		return RoleUnknown, nil
	}
	return d.roleFn(ctx, db)
}

// ReplicationLag invokes the optional user-supplied lag callback.
func (d customRoleDetector) ReplicationLag(ctx context.Context, db *sql.DB) (time.Duration, error) {
	if d.lagFn == nil {
		return 0, nil
	}
	return d.lagFn(ctx, db)
}

// PostgresRoleDetector returns a RoleDetector for PostgreSQL, TimescaleDB, Citus,
// Patroni, repmgr, CloudNativePG, AWS RDS/Aurora PostgreSQL, and Yandex Managed PostgreSQL.
//
// Role probe: SELECT pg_is_in_recovery() (false -> RoleMaster, true -> RoleSlave).
// Lag probe: checks pg_stat_wal_receiver activity alongside
// pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() and pg_last_xact_replay_timestamp()
// so idle caught-up replicas report 0 lag while disconnected WAL receivers are still caught.
func PostgresRoleDetector() RoleDetector {
	return postgresRoleDetector{}
}

type postgresRoleDetector struct{}

const (
	pgRoleQuery = `SELECT pg_is_in_recovery()`
	pgLagQuery  = `SELECT CASE
		WHEN pg_last_wal_receive_lsn() IS NOT NULL
		 AND pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn()
		 AND EXISTS (SELECT 1 FROM pg_stat_wal_receiver WHERE status = 'streaming')
		THEN 0::double precision
		ELSE COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())), 0)::double precision
	END`
	pgLagFallbackQuery = `SELECT CASE
		WHEN pg_last_wal_receive_lsn() IS NOT NULL
		 AND pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn()
		THEN 0::double precision
		ELSE COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())), 0)::double precision
	END`
)

// DetectRole probes PostgreSQL recovery status via pg_is_in_recovery().
func (postgresRoleDetector) DetectRole(ctx context.Context, db *sql.DB) (NodeRole, error) {
	var inRecovery bool
	if err := db.QueryRowContext(ctx, pgRoleQuery).Scan(&inRecovery); err != nil {
		return RoleUnknown, err
	}
	if inRecovery {
		return RoleSlave, nil
	}
	return RoleMaster, nil
}

// ReplicationLag measures PostgreSQL streaming replication replay lag.
func (postgresRoleDetector) ReplicationLag(ctx context.Context, db *sql.DB) (time.Duration, error) {
	var seconds float64
	if err := db.QueryRowContext(ctx, pgLagQuery).Scan(&seconds); err != nil {
		if ctx.Err() != nil || isTransportError(ctx, err) {
			return 0, err
		}
		// Fallback for restricted DB users without pg_read_all_stats / pg_stat_wal_receiver access.
		if fallbackErr := db.QueryRowContext(ctx, pgLagFallbackQuery).Scan(&seconds); fallbackErr != nil {
			return 0, errors.Join(err, fallbackErr)
		}
	}
	return secondsToDuration(seconds), nil
}

// MySQLRoleDetector returns a RoleDetector for MySQL 8+, MariaDB, Percona,
// AWS RDS / Aurora MySQL (including Aurora v3 via @@innodb_read_only), and SingleStore.
//
// Role probe: SELECT (@@read_only OR @@super_read_only OR @@innodb_read_only)
// (0 -> RoleMaster, 1 -> RoleSlave).
// Lag probe: SHOW REPLICA STATUS (with fallback to SHOW SLAVE STATUS), validating
// IO/SQL thread status and rejecting NULL Seconds_Behind_Source as broken replication.
func MySQLRoleDetector() RoleDetector {
	return mysqlRoleDetector{}
}

type mysqlRoleDetector struct{}

const (
	mysqlRoleQuery        = `SELECT (@@read_only OR @@super_read_only OR @@innodb_read_only)`
	mysqlRoleFallback     = `SELECT @@read_only`
	mysqlReplicaLagQuery  = `SHOW REPLICA STATUS`
	mysqlSlaveLagFallback = `SHOW SLAVE STATUS`
)

// DetectRole probes MySQL/MariaDB/Aurora read-only flags.
func (mysqlRoleDetector) DetectRole(ctx context.Context, db *sql.DB) (NodeRole, error) {
	var readOnly int64
	if err := db.QueryRowContext(ctx, mysqlRoleQuery).Scan(&readOnly); err != nil {
		if ctx.Err() != nil || isTransportError(ctx, err) {
			return RoleUnknown, err
		}
		if fbErr := db.QueryRowContext(ctx, mysqlRoleFallback).Scan(&readOnly); fbErr != nil {
			return RoleUnknown, errors.Join(err, fbErr)
		}
	}
	if readOnly != 0 {
		return RoleSlave, nil
	}
	return RoleMaster, nil
}

// ReplicationLag reads Seconds_Behind_Source (or Seconds_Behind_Master) from replica status.
// Returns an error if replication IO/SQL threads are stopped or lag is NULL.
func (mysqlRoleDetector) ReplicationLag(ctx context.Context, db *sql.DB) (lag time.Duration, err error) {
	rows, qErr := db.QueryContext(ctx, mysqlReplicaLagQuery)
	if qErr != nil {
		if ctx.Err() != nil || isTransportError(ctx, qErr) {
			return 0, qErr
		}
		var fbErr error
		rows, fbErr = db.QueryContext(ctx, mysqlSlaveLagFallback)
		if fbErr != nil {
			return 0, errors.Join(qErr, fbErr)
		}
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()

	cols, colErr := rows.Columns()
	if colErr != nil {
		return 0, colErr
	}
	lagIdx, ioIdx, sqlIdx := -1, -1, -1
	for i, c := range cols {
		switch strings.ToLower(c) {
		case "seconds_behind_source", "seconds_behind_master":
			lagIdx = i
		case "replica_io_running", "slave_io_running":
			ioIdx = i
		case "replica_sql_running", "slave_sql_running":
			sqlIdx = i
		}
	}
	if lagIdx < 0 || !rows.Next() {
		return 0, rows.Err()
	}

	rawVals := make([]sql.RawBytes, len(cols))
	scanArgs := make([]any, len(cols))
	for i := range rawVals {
		scanArgs[i] = &rawVals[i]
	}
	if scanErr := rows.Scan(scanArgs...); scanErr != nil {
		return 0, scanErr
	}
	if ioIdx >= 0 && !strings.EqualFold(string(rawVals[ioIdx]), "yes") {
		return 0, fmt.Errorf("sqlflux: mysql replication IO thread not running (%s)", string(rawVals[ioIdx]))
	}
	if sqlIdx >= 0 && !strings.EqualFold(string(rawVals[sqlIdx]), "yes") {
		return 0, fmt.Errorf("sqlflux: mysql replication SQL thread not running (%s)", string(rawVals[sqlIdx]))
	}
	if len(rawVals[lagIdx]) == 0 {
		return 0, errors.New("sqlflux: mysql replication lag is NULL (replication stopped)")
	}
	secs, parseErr := strconv.ParseFloat(string(rawVals[lagIdx]), 64)
	if parseErr != nil {
		return 0, fmt.Errorf("sqlflux: parse mysql replication lag: %w", parseErr)
	}
	return secondsToDuration(secs), nil
}

// ClickHouseRoleDetector returns a RoleDetector for ClickHouse clusters.
//
// In ClickHouse, system.replicas.is_readonly indicates a lost Keeper/ZooKeeper
// session (unhealthy node), not a read-only replica role. Pair this detector with
// Config.MultiPrimary: true (or WithMultiPrimary(true)) so reads and writes balance
// across all healthy peers.
func ClickHouseRoleDetector() RoleDetector {
	return clickhouseRoleDetector{}
}

type clickhouseRoleDetector struct{}

const (
	chLivenessQuery = `SELECT 1`
	chReadonlyQuery = `SELECT countIf(is_readonly != 0) FROM system.replicas`
	chLagQuery      = `SELECT COALESCE(max(absolute_delay), 0) FROM system.replicas`
)

// DetectRole verifies ClickHouse node liveness and ensures no replicated tables are readonly.
func (clickhouseRoleDetector) DetectRole(ctx context.Context, db *sql.DB) (NodeRole, error) {
	var ok int64
	if err := db.QueryRowContext(ctx, chLivenessQuery).Scan(&ok); err != nil {
		return RoleUnknown, err
	}
	var readonlyCount int64
	if err := db.QueryRowContext(ctx, chReadonlyQuery).Scan(&readonlyCount); err != nil {
		return RoleUnknown, fmt.Errorf("sqlflux: clickhouse system.replicas probe: %w", err)
	}
	if readonlyCount > 0 {
		return RoleUnknown, fmt.Errorf("sqlflux: clickhouse %d replicated tables are in readonly mode", readonlyCount)
	}
	return RoleMaster, nil
}

// ReplicationLag reads max(absolute_delay) from ClickHouse system.replicas.
func (clickhouseRoleDetector) ReplicationLag(ctx context.Context, db *sql.DB) (time.Duration, error) {
	var secs float64
	if err := db.QueryRowContext(ctx, chLagQuery).Scan(&secs); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, err
	}
	return secondsToDuration(secs), nil
}
