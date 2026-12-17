package sqldriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
)

// Engine is the routing backend required by the virtual database/sql driver.
// Implemented by an adapter around *sqlflux.Router to avoid import cycles.
type Engine interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryPreparedContext(ctx context.Context, query string, useMaster bool, args ...any) (*sql.Rows, error)
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
	PingContext(ctx context.Context) error
	Close(ctx context.Context) error
	IsClosed() bool
	ClosedErr() error
}

var (
	_ driver.Connector = (*Connector)(nil)
	_ io.Closer        = (*Connector)(nil)
	_ driver.Driver    = virtualDriver{}
)

// Connector implements driver.Connector and io.Closer over an Engine so
// sql.OpenDB(connector) routes every operation through sqlflux and sqlDB.Close()
// triggers graceful parallel Router shutdown.
type Connector struct {
	engine Engine
}

// NewConnector wraps engine in a virtual driver.Connector.
func NewConnector(engine Engine) *Connector {
	return &Connector{engine: engine}
}

// Connect returns a lightweight virtual driver.Conn backed by the Engine.
// No physical TCP connection is dialed here; real pools are managed per node.
func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	if c.engine == nil || c.engine.IsClosed() {
		return nil, c.closedErr()
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return &conn{engine: c.engine}, nil
}

// Driver returns the stateless virtual driver associated with this Connector.
func (c *Connector) Driver() driver.Driver {
	return virtualDriver{}
}

// Close shuts down the underlying Engine when the outer *sql.DB is closed.
func (c *Connector) Close() error {
	if c.engine == nil {
		return nil
	}
	return c.engine.Close(context.Background())
}

func (c *Connector) closedErr() error {
	if c.engine != nil {
		return c.engine.ClosedErr()
	}
	return errClosedFallback
}

var (
	errUseOpenDB         = errors.New("sqldriver: use sqlflux.OpenDB instead of sql.Open")
	errClosedFallback    = errors.New("sqldriver: router is closed")
	errActiveTx          = errors.New("sqldriver: transaction already active on connection")
	errStmtClosed        = errors.New("sqldriver: statement is closed")
	errLegacyUnsupported = errors.New("sqldriver: non-context Stmt method unsupported; use context methods")
	errBadConnMasked     = errors.New("driver: bad connection")
)

type virtualDriver struct{}

// Open rejects direct sql.Open calls because sqlflux requires sqlflux.OpenDB.
func (virtualDriver) Open(string) (driver.Conn, error) {
	return nil, errUseOpenDB
}

type sanitizedSingleErr struct {
	msg   string
	inner error
}

func (e sanitizedSingleErr) Error() string { return e.msg }
func (e sanitizedSingleErr) Unwrap() error { return e.inner }

type sanitizedMultiErr struct {
	msg    string
	inners []error
}

func (e sanitizedMultiErr) Error() string   { return e.msg }
func (e sanitizedMultiErr) Unwrap() []error { return e.inners }

// sanitizeDriverErr masks driver.ErrBadConn leaves so the outer database/sql pool
// never double-retries behind Router's own failover/read-retry policy, while
// preserving errors.Is and errors.As across single- and multi-wrapped error trees.
func sanitizeDriverErr(err error) error {
	if err == nil || !errors.Is(err, driver.ErrBadConn) {
		return err
	}
	if err == driver.ErrBadConn {
		return errBadConnMasked
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		parts := multi.Unwrap()
		sanitized := make([]error, len(parts))
		for i, p := range parts {
			sanitized[i] = sanitizeDriverErr(p)
		}
		return sanitizedMultiErr{msg: err.Error(), inners: sanitized}
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		return sanitizedSingleErr{
			msg:   err.Error(),
			inner: sanitizeDriverErr(single.Unwrap()),
		}
	}
	return sanitizedSingleErr{msg: err.Error(), inner: errBadConnMasked}
}
