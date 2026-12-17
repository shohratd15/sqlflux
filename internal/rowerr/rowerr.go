package rowerr

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync"
)

type ctxErrKey struct{}

var (
	once        sync.Once
	sharedDB    *sql.DB
	errFallback = errors.New("rowerr: query failed")
)

// New returns a *sql.Row whose Scan method returns err.
// Backed by a lazily initialized stateless driver holding zero idle connections.
func New(ctx context.Context, err error) *sql.Row {
	once.Do(func() {
		sharedDB = sql.OpenDB(connector{})
		sharedDB.SetMaxIdleConns(0)
	})
	if ctx == nil {
		ctx = context.Background()
	}
	return sharedDB.QueryRowContext(context.WithValue(ctx, ctxErrKey{}, err), "")
}

type connector struct{}

// Connect returns a stateless connection that delivers context-attached errors.
func (connector) Connect(context.Context) (driver.Conn, error) { return conn{}, nil }

// Driver returns the stateless error driver.
func (connector) Driver() driver.Driver { return drv{} }

type drv struct{}

// Open returns a stateless error connection.
func (drv) Open(string) (driver.Conn, error) { return conn{}, nil }

type conn struct{}

// Prepare is unsupported on the synthetic error connection.
func (conn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }

// Close is a no-op.
func (conn) Close() error { return nil }

// Begin is unsupported on the synthetic error connection.
func (conn) Begin() (driver.Tx, error) { return nil, driver.ErrSkip }

// QueryContext returns the error attached to ctx.
func (conn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	if err, ok := ctx.Value(ctxErrKey{}).(error); ok && err != nil {
		return nil, err
	}
	return nil, errFallback
}
