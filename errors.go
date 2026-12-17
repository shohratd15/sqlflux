package sqlflux

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
)

var (
	// ErrClosed is returned when an operation is attempted on a closed Router or DB.
	ErrClosed = errors.New("sqlflux: router is closed")

	// ErrSplitBrain is returned when a shard detects two or more nodes reporting
	// RoleMaster simultaneously and blocks unsafe write operations.
	ErrSplitBrain = errors.New("sqlflux: split-brain detected, writes blocked")

	// ErrNoMaster is returned when a write or master-pinned operation cannot find
	// a healthy Master node in the target shard.
	ErrNoMaster = errors.New("sqlflux: no healthy master node available")

	// ErrNoAvailableNodes is returned when no healthy Slave (nor fallback Master)
	// is available to serve a read operation.
	ErrNoAvailableNodes = errors.New("sqlflux: no available nodes to serve query")

	// ErrInvalidConfig is returned when Config fails validation.
	ErrInvalidConfig = errors.New("sqlflux: invalid configuration")

	// ErrShardOutOfRange is returned when a requested shard index is outside [0, ShardCount()).
	ErrShardOutOfRange = errors.New("sqlflux: shard index out of range")
)

// isTransportError distinguishes database/network transport failures from logical
// SQL errors, read-only rejections, and caller-initiated context cancellations/deadlines.
func isTransportError(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || (ctx != nil && ctx.Err() != nil) {
		return false
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "bad connection")
}

// isReadOnlyError reports whether err is a read-only database rejection (e.g.
// PostgreSQL SQLSTATE 25006 or MySQL 1290/1836).
func isReadOnlyError(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || (ctx != nil && ctx.Err() != nil) {
		return false
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false
	}
	return isReadOnlyErrMsg(strings.ToLower(err.Error()))
}

// isInfraError reports whether err indicates an infrastructure failure on a Master
// node (transport failure or primary demotion to read-only).
func isInfraError(ctx context.Context, err error) bool {
	return isTransportError(ctx, err) || isReadOnlyError(ctx, err)
}

// isReadOnlyErrMsg detects PostgreSQL/MySQL/Aurora demoted-primary read-only errors
// using explicit SQLSTATE/error-code delimiters so user data containing "25006"
// (e.g. duplicate key "order-25006") never triggers false breaker trips or failovers.
func isReadOnlyErrMsg(lowerMsg string) bool {
	return strings.Contains(lowerMsg, "read-only transaction") ||
		strings.Contains(lowerMsg, "read only transaction") ||
		strings.Contains(lowerMsg, "sqlstate 25006") ||
		strings.Contains(lowerMsg, "(25006)") ||
		strings.Contains(lowerMsg, "code 25006") ||
		strings.Contains(lowerMsg, "--read-only") ||
		strings.Contains(lowerMsg, "super-read-only") ||
		strings.Contains(lowerMsg, "error 1290") ||
		strings.Contains(lowerMsg, "error 1836")
}

// isFailoverTrigger reports whether err indicates a primary failure or demotion
// that should immediately trigger out-of-band role rediscovery on the shard.
func isFailoverTrigger(ctx context.Context, err error) bool {
	return isInfraError(ctx, err)
}

// isWriteRetrySafe reports whether err guarantees that the write statement was NOT
// committed on the previous primary and is therefore safe to retry on a newly
// discovered Master. Ambiguous post-send EOF / connection reset errors return false
// to prevent duplicate INSERTs.
func isWriteRetrySafe(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || (ctx != nil && ctx.Err() != nil) {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	msg := strings.ToLower(err.Error())
	return isReadOnlyErrMsg(msg) ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "bad connection")
}
