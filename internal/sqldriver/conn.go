package sqldriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"

	"github.com/shohratd15/sqlflux/internal/sqlparse"
)

const inlineArgSlots = 8

var (
	_ driver.Conn               = (*conn)(nil)
	_ driver.ConnBeginTx        = (*conn)(nil)
	_ driver.ConnPrepareContext = (*conn)(nil)
	_ driver.ExecerContext      = (*conn)(nil)
	_ driver.QueryerContext     = (*conn)(nil)
	_ driver.Pinger             = (*conn)(nil)
	_ driver.Validator          = (*conn)(nil)
	_ driver.SessionResetter    = (*conn)(nil)
	_ driver.NamedValueChecker  = (*conn)(nil)
)

// conn is a lightweight virtual database/sql connection.
// Outside a transaction it holds no physical TCP socket and routes every statement
// through Engine. Inside BeginTx it pins a physical *sql.Tx until Commit/Rollback.
// All driver.Conn and associated driver.Stmt calls are serialized by database/sql's
// driverConn mutex, allowing inline argBuf reuse without heap allocation.
type conn struct {
	engine Engine
	tx     *sql.Tx
	argBuf [inlineArgSlots]any
	closed bool
}

func (c *conn) acquireArgs(args []driver.NamedValue) ([]any, bool) {
	n := len(args)
	if n == 0 {
		return nil, false
	}
	var (
		out        []any
		usedInline bool
	)
	if n <= inlineArgSlots {
		out = c.argBuf[:n]
		usedInline = true
	} else {
		out = make([]any, n)
	}
	for i, nv := range args {
		if nv.Name != "" {
			out[i] = sql.Named(nv.Name, nv.Value)
		} else {
			out[i] = nv.Value
		}
	}
	return out, usedInline
}

func (c *conn) releaseArgs(usedInline bool, n int) {
	if usedInline {
		clear(c.argBuf[:n])
	}
}

// CheckNamedValue allows dialect-specific parameter types (e.g. pgx slices, UUIDs,
// custom Valuers) to pass straight through to the inner physical driver's converter.
func (*conn) CheckNamedValue(*driver.NamedValue) error {
	return nil
}

// Prepare delegates to PrepareContext using context.Background.
func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

// PrepareContext returns a virtual driver.Stmt associated with c.
// When c has an active transaction (including via tx.StmtContext on a pre-prepared
// *sql.Stmt), execution routes directly to c.tx; otherwise it routes through Engine
// without poisoning parent statement caches across tx.Commit/Rollback.
func (c *conn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	if c.closed || c.engine.IsClosed() {
		return nil, c.engine.ClosedErr()
	}
	return &virtualStmt{
		conn:      c,
		query:     query,
		useMaster: sqlparse.ShouldUseMaster(query),
	}, nil
}

// Close marks the virtual connection closed and rolls back any unfinished transaction.
// It never closes the underlying Engine (that is handled by Connector.Close).
func (c *conn) Close() error {
	c.closed = true
	if c.tx != nil {
		tx := c.tx
		c.tx = nil
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			return sanitizeDriverErr(err)
		}
	}
	return nil
}

// Begin starts a default read-write transaction on Master.
func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx opens a pinned physical *sql.Tx on the target shard's Master (or healthy
// Slave when opts.ReadOnly is true without LevelSerializable/WithMaster).
func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.closed || c.engine.IsClosed() {
		return nil, c.engine.ClosedErr()
	}
	if c.tx != nil {
		return nil, errActiveTx
	}

	var txOpts *sql.TxOptions
	if opts.ReadOnly || opts.Isolation != 0 {
		txOpts = &sql.TxOptions{
			Isolation: sql.IsolationLevel(opts.Isolation),
			ReadOnly:  opts.ReadOnly,
		}
	}
	tx, err := c.engine.BeginTx(ctx, txOpts)
	if err != nil {
		return nil, sanitizeDriverErr(err)
	}
	c.tx = tx
	return &virtualTx{conn: c, tx: tx}, nil
}

// ExecContext executes a write or DDL statement on the pinned transaction (if active)
// or routes it to the target shard's Master via Engine.
func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.closed || (c.tx == nil && c.engine.IsClosed()) {
		return nil, c.engine.ClosedErr()
	}
	vals, inline := c.acquireArgs(args)
	var (
		res sql.Result
		err error
	)
	if c.tx != nil {
		res, err = c.tx.ExecContext(ctx, query, vals...)
	} else {
		res, err = c.engine.ExecContext(ctx, query, vals...)
	}
	c.releaseArgs(inline, len(args))
	return res, sanitizeDriverErr(err)
}

// QueryContext executes a query on the pinned transaction (if active) or routes it
// through Engine's automatic read/write routing and failover logic.
func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.closed || (c.tx == nil && c.engine.IsClosed()) {
		return nil, c.engine.ClosedErr()
	}
	vals, inline := c.acquireArgs(args)
	var (
		rows *sql.Rows
		err  error
	)
	if c.tx != nil {
		rows, err = c.tx.QueryContext(ctx, query, vals...)
	} else {
		rows, err = c.engine.QueryContext(ctx, query, vals...)
	}
	c.releaseArgs(inline, len(args))
	if err != nil {
		return nil, sanitizeDriverErr(err)
	}
	return newSQLRows(rows)
}

// Ping verifies connectivity to the target shard via Engine.PingContext.
func (c *conn) Ping(ctx context.Context) error {
	if c.closed || c.engine.IsClosed() {
		return c.engine.ClosedErr()
	}
	return sanitizeDriverErr(c.engine.PingContext(ctx))
}

// IsValid reports whether this virtual connection can be returned to the idle pool.
func (c *conn) IsValid() bool {
	return !c.closed && c.tx == nil && !c.engine.IsClosed()
}

// ResetSession checks whether the virtual connection is still healthy before reuse.
// Returning driver.ErrBadConn signals database/sql to discard stale handles cleanly.
func (c *conn) ResetSession(context.Context) error {
	if c.closed || c.engine.IsClosed() {
		return driver.ErrBadConn
	}
	if c.tx != nil {
		tx := c.tx
		c.tx = nil
		if err := tx.Rollback(); err != nil {
			return driver.ErrBadConn
		}
		return driver.ErrBadConn
	}
	return nil
}

type virtualTx struct {
	conn *conn
	tx   *sql.Tx
}

// Commit commits the pinned physical transaction and releases it from the virtual conn.
func (t *virtualTx) Commit() error {
	if t.conn.tx == t.tx {
		t.conn.tx = nil
	}
	return sanitizeDriverErr(t.tx.Commit())
}

// Rollback aborts the pinned physical transaction and releases it from the virtual conn.
func (t *virtualTx) Rollback() error {
	if t.conn.tx == t.tx {
		t.conn.tx = nil
	}
	return sanitizeDriverErr(t.tx.Rollback())
}
