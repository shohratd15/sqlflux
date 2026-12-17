package sqldriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"sync/atomic"
)

var (
	_ driver.Stmt              = (*virtualStmt)(nil)
	_ driver.StmtExecContext   = (*virtualStmt)(nil)
	_ driver.StmtQueryContext  = (*virtualStmt)(nil)
	_ driver.NamedValueChecker = (*virtualStmt)(nil)
)

// virtualStmt is a failover-safe virtual prepared statement (ADR 0004).
// Outside a transaction it holds no physical TCP socket and dispatches through
// Engine using pre-classified SQL intent so statements survive replica rotations,
// lag evictions, failovers, UpdateShards reloads, and PgBouncer transaction pooling.
// When its parent virtual conn has an active transaction (via tx.PrepareContext or
// tx.StmtContext on a pre-prepared *sql.Stmt), it executes directly on that pinned *sql.Tx.
type virtualStmt struct {
	conn      *conn
	query     string
	useMaster bool
	closed    atomic.Bool
}

// CheckNamedValue defers argument conversion to the inner physical SQL driver.
func (*virtualStmt) CheckNamedValue(*driver.NamedValue) error {
	return nil
}

// Close marks the virtual statement closed without touching any physical pool.
func (s *virtualStmt) Close() error {
	s.closed.Store(true)
	return nil
}

// NumInput returns -1 so dialect-specific placeholders ($1, ?, @p1, named args)
// are validated by the underlying physical driver.
func (*virtualStmt) NumInput() int {
	return -1
}

// Exec rejects legacy non-context calls; database/sql routes through ExecContext.
func (*virtualStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errLegacyUnsupported
}

// Query rejects legacy non-context calls; database/sql routes through QueryContext.
func (*virtualStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errLegacyUnsupported
}

// ExecContext executes the statement on the pinned transaction (if active on s.conn)
// or routes it to the target shard's Master via Engine.
func (s *virtualStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if s.closed.Load() {
		return nil, errStmtClosed
	}
	c := s.conn
	if c.closed || (c.tx == nil && c.engine.IsClosed()) {
		return nil, c.engine.ClosedErr()
	}
	vals, inline := c.acquireArgs(args)
	var (
		res sql.Result
		err error
	)
	if c.tx != nil {
		res, err = c.tx.ExecContext(ctx, s.query, vals...)
	} else {
		res, err = c.engine.ExecContext(ctx, s.query, vals...)
	}
	c.releaseArgs(inline, len(args))
	return res, sanitizeDriverErr(err)
}

// QueryContext executes the query on the pinned transaction (if active on s.conn)
// or routes it using pre-classified read/write intent combined with per-call context
// overrides (WithMaster, WithShard, WithShardIndex).
func (s *virtualStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if s.closed.Load() {
		return nil, errStmtClosed
	}
	c := s.conn
	if c.closed || (c.tx == nil && c.engine.IsClosed()) {
		return nil, c.engine.ClosedErr()
	}
	vals, inline := c.acquireArgs(args)
	var (
		rows *sql.Rows
		err  error
	)
	if c.tx != nil {
		rows, err = c.tx.QueryContext(ctx, s.query, vals...)
	} else {
		rows, err = c.engine.QueryPreparedContext(ctx, s.query, s.useMaster, vals...)
	}
	c.releaseArgs(inline, len(args))
	if err != nil {
		return nil, sanitizeDriverErr(err)
	}
	return newSQLRows(rows)
}
