package sqldriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

var errTestClosed = errors.New("test: closed")

type customDriverErr struct {
	code string
}

func (e customDriverErr) Error() string { return "custom error " + e.code }

type stubEngine struct {
	db             *sql.DB
	closed         atomic.Bool
	closeCalls     atomic.Int64
	pingErr        error
	execErr        error
	queryErr       error
	lastPrepared   atomic.Bool
	lastUseMaster  atomic.Bool
	lastArgsCount  atomic.Int64
	lastNamedParam atomic.Value
}

func (e *stubEngine) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	e.recordArgs(args)
	if e.execErr != nil {
		return nil, e.execErr
	}
	return e.db.ExecContext(ctx, query, args...)
}

func (e *stubEngine) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	e.lastPrepared.Store(false)
	e.recordArgs(args)
	if e.queryErr != nil {
		return nil, e.queryErr
	}
	return e.db.QueryContext(ctx, query, args...)
}

func (e *stubEngine) QueryPreparedContext(ctx context.Context, query string, useMaster bool, args ...any) (*sql.Rows, error) {
	e.lastPrepared.Store(true)
	e.lastUseMaster.Store(useMaster)
	e.recordArgs(args)
	if e.queryErr != nil {
		return nil, e.queryErr
	}
	return e.db.QueryContext(ctx, query, args...)
}

func (e *stubEngine) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	return e.db.BeginTx(ctx, opts)
}

func (e *stubEngine) PingContext(ctx context.Context) error {
	if e.pingErr != nil {
		return e.pingErr
	}
	return e.db.PingContext(ctx)
}

func (e *stubEngine) Close(context.Context) error {
	e.closed.Store(true)
	e.closeCalls.Add(1)
	if e.db != nil {
		return e.db.Close()
	}
	return nil
}

func (e *stubEngine) IsClosed() bool   { return e.closed.Load() }
func (e *stubEngine) ClosedErr() error { return errTestClosed }

func (e *stubEngine) recordArgs(args []any) {
	e.lastArgsCount.Store(int64(len(args)))
	for _, a := range args {
		if named, ok := a.(sql.NamedArg); ok {
			e.lastNamedParam.Store(named.Name)
		}
	}
}

// richConnector provides an in-memory physical driver with multi-result-set, wide rows, and column metadata.
type richConnector struct {
	multiSet bool
	wideCols int
}

func (rc richConnector) Connect(context.Context) (driver.Conn, error) {
	return &richConn{multiSet: rc.multiSet, wideCols: rc.wideCols}, nil
}
func (rc richConnector) Driver() driver.Driver { return nil }

type richConn struct {
	multiSet bool
	wideCols int
}

func (*richConn) CheckNamedValue(*driver.NamedValue) error                     { return nil }
func (*richConn) Prepare(string) (driver.Stmt, error)                          { return nil, driver.ErrSkip }
func (*richConn) Close() error                                                 { return nil }
func (*richConn) Begin() (driver.Tx, error)                                    { return richTx{}, nil }
func (*richConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) { return richTx{}, nil }
func (*richConn) Ping(context.Context) error                                   { return nil }
func (*richConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(2), nil
}
func (c *richConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if c.wideCols > 0 {
		cols := make([]string, c.wideCols)
		row := make([]driver.Value, c.wideCols)
		for i := range c.wideCols {
			cols[i] = fmt.Sprintf("c%d", i)
			row[i] = int64(i)
		}
		return &richRows{cols: cols, sets: [][][]driver.Value{{row}}}, nil
	}
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	sets := [][][]driver.Value{
		{
			{int64(1), "alice", []byte("raw"), now, nil},
		},
	}
	if c.multiSet {
		sets = append(sets, [][]driver.Value{
			{int64(2), "bob", []byte("bin"), now, "note"},
		})
	}
	return &richRows{cols: []string{"id", "name", "payload", "ts", "note"}, sets: sets}, nil
}

type richTx struct{}

func (richTx) Commit() error   { return nil }
func (richTx) Rollback() error { return nil }

type richRows struct {
	cols   []string
	sets   [][][]driver.Value
	setIdx int
	rowIdx int
}

func (r *richRows) Columns() []string { return r.cols }
func (*richRows) Close() error        { return nil }
func (r *richRows) Next(dest []driver.Value) error {
	if r.setIdx >= len(r.sets) || r.rowIdx >= len(r.sets[r.setIdx]) {
		return io.EOF
	}
	copy(dest, r.sets[r.setIdx][r.rowIdx])
	r.rowIdx++
	return nil
}
func (r *richRows) HasNextResultSet() bool { return r.setIdx+1 < len(r.sets) }
func (r *richRows) NextResultSet() error {
	if !r.HasNextResultSet() {
		return io.EOF
	}
	r.setIdx++
	r.rowIdx = 0
	return nil
}
func (*richRows) ColumnTypeDatabaseTypeName(i int) string {
	names := []string{"BIGINT", "VARCHAR", "BYTEA", "TIMESTAMPTZ", "NUMERIC"}
	if i < len(names) {
		return names[i]
	}
	return "BIGINT"
}
func (*richRows) ColumnTypeLength(i int) (int64, bool) {
	if i == 1 {
		return 255, true
	}
	return 0, false
}
func (*richRows) ColumnTypeNullable(i int) (bool, bool) {
	return i == 4, true
}
func (*richRows) ColumnTypePrecisionScale(i int) (int64, int64, bool) {
	if i == 4 {
		return 10, 2, true
	}
	return 0, 0, false
}
func (*richRows) ColumnTypeScanType(i int) reflect.Type {
	if i == 0 {
		return reflect.TypeOf(int64(0))
	}
	return reflect.TypeOf("")
}

func TestSanitizeDriverErr(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("sentinel")
	typed := customDriverErr{code: "23505"}

	tests := []struct {
		name       string
		err        error
		wantBad    bool
		wantSent   bool
		wantTyped  bool
		wantNonNil bool
	}{
		{name: "nil error", err: nil, wantBad: false, wantSent: false, wantTyped: false, wantNonNil: false},
		{name: "normal error preserved", err: sentinel, wantBad: false, wantSent: true, wantTyped: false, wantNonNil: true},
		{name: "raw ErrBadConn masked with zero allocs", err: driver.ErrBadConn, wantBad: false, wantSent: false, wantTyped: false, wantNonNil: true},
		{name: "single-wrapped ErrBadConn masked", err: fmt.Errorf("exec failed: %w", driver.ErrBadConn), wantBad: false, wantSent: false, wantTyped: false, wantNonNil: true},
		{name: "joined sentinel and ErrBadConn keeps sentinel", err: errors.Join(sentinel, driver.ErrBadConn), wantBad: false, wantSent: true, wantTyped: false, wantNonNil: true},
		{
			name:       "single fmt.Errorf wrapping errors.Join preserves both errors.Is and errors.As",
			err:        fmt.Errorf("sqlflux: route: %w", errors.Join(typed, sentinel, driver.ErrBadConn)),
			wantBad:    false,
			wantSent:   true,
			wantTyped:  true,
			wantNonNil: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := sanitizeDriverErr(tc.err)
			if (got != nil) != tc.wantNonNil {
				t.Fatalf("sanitizeDriverErr(%v) = %v, wantNonNil=%v", tc.err, got, tc.wantNonNil)
			}
			if tc.wantNonNil && got.Error() != tc.err.Error() {
				t.Fatalf("error string changed: got %q, want %q", got.Error(), tc.err.Error())
			}
			if errors.Is(got, driver.ErrBadConn) != tc.wantBad {
				t.Fatalf("errors.Is(got, driver.ErrBadConn) = %v, want %v", !tc.wantBad, tc.wantBad)
			}
			if errors.Is(got, sentinel) != tc.wantSent {
				t.Fatalf("errors.Is(got, sentinel) = %v, want %v", !tc.wantSent, tc.wantSent)
			}
			var ce customDriverErr
			if errors.As(got, &ce) != tc.wantTyped {
				t.Fatalf("errors.As(got, &customDriverErr) = %v, want %v", !tc.wantTyped, tc.wantTyped)
			}
		})
	}
}

func TestConnectorConnRowsAndStmt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{
			name: "rows propagate column types, nil values, direct NextResultSet skip, and multi-result-sets",
			run: func(t *testing.T) {
				eng := &stubEngine{db: sql.OpenDB(richConnector{multiSet: true})}
				outer := sql.OpenDB(NewConnector(eng))
				defer func() {
					if err := outer.Close(); err != nil {
						t.Errorf("outer.Close() failed: %v", err)
					}
				}()

				// Pass >8 arguments (10 args) to exercise heap fallback alongside named parameter.
				rows, err := outer.QueryContext(
					context.Background(),
					"SELECT 1; SELECT 2",
					sql.Named("k", "v"), []string{"a", "b"}, 3, 4, 5, 6, 7, 8, 9, 10,
				)
				if err != nil {
					t.Fatalf("QueryContext failed: %v", err)
				}
				defer func() {
					if closeErr := rows.Close(); closeErr != nil {
						t.Errorf("rows.Close() failed: %v", closeErr)
					}
				}()

				if got, _ := eng.lastNamedParam.Load().(string); got != "k" {
					t.Fatalf("named parameter = %q, want k", got)
				}
				if eng.lastArgsCount.Load() != 10 {
					t.Fatalf("args count = %d, want 10", eng.lastArgsCount.Load())
				}

				colTypes, err := rows.ColumnTypes()
				if err != nil {
					t.Fatalf("ColumnTypes failed: %v", err)
				}
				if len(colTypes) != 5 || colTypes[0].DatabaseTypeName() != "BIGINT" {
					t.Fatalf("unexpected ColumnTypes: len=%d col0=%s", len(colTypes), colTypes[0].DatabaseTypeName())
				}
				if l, ok := colTypes[1].Length(); !ok || l != 255 {
					t.Fatalf("col1 Length = (%d, %v), want (255, true)", l, ok)
				}
				if nullable, ok := colTypes[4].Nullable(); !ok || !nullable {
					t.Fatalf("col4 Nullable = (%v, %v), want (true, true)", nullable, ok)
				}
				if p, s, ok := colTypes[4].DecimalSize(); !ok || p != 10 || s != 2 {
					t.Fatalf("col4 DecimalSize = (%d, %d, %v), want (10, 2, true)", p, s, ok)
				}
				if st := colTypes[0].ScanType(); st != reflect.TypeOf(int64(0)) {
					t.Fatalf("col0 ScanType = %v, want int64", st)
				}

				if !rows.Next() {
					t.Fatalf("expected row in first result set")
				}
				var id int64
				var name string
				var payload []byte
				var ts time.Time
				var note sql.NullString
				if scanErr := rows.Scan(&id, &name, &payload, &ts, &note); scanErr != nil {
					t.Fatalf("Scan set 1 failed: %v", scanErr)
				}
				if id != 1 || name != "alice" || string(payload) != "raw" || note.Valid {
					t.Fatalf("unexpected set 1 row: id=%d name=%q payload=%q note=%+v", id, name, payload, note)
				}
				if rows.Next() {
					t.Fatalf("expected end of first result set")
				}

				if !rows.NextResultSet() {
					t.Fatalf("expected second result set")
				}
				if !rows.Next() {
					t.Fatalf("expected row in second result set")
				}
				if scanErr := rows.Scan(&id, &name, &payload, &ts, &note); scanErr != nil {
					t.Fatalf("Scan set 2 failed: %v", scanErr)
				}
				if id != 2 || name != "bob" || !note.Valid || note.String != "note" {
					t.Fatalf("unexpected set 2 row: id=%d name=%q note=%+v", id, name, note)
				}
				if rows.NextResultSet() {
					t.Fatalf("expected no third result set")
				}

				// Also exercise skipping directly to NextResultSet without exhausting set 1.
				rows2, err := outer.QueryContext(context.Background(), "SELECT 1; SELECT 2")
				if err != nil {
					t.Fatalf("second QueryContext failed: %v", err)
				}
				if !rows2.NextResultSet() || !rows2.Next() {
					t.Fatalf("expected direct skip to second result set")
				}
				if closeErr := rows2.Close(); closeErr != nil {
					t.Fatalf("rows2.Close() failed: %v", closeErr)
				}
			},
		},
		{
			name: "wide >16 column result sets fall back cleanly beyond inlineRowCols",
			run: func(t *testing.T) {
				const colsCount = 20
				eng := &stubEngine{db: sql.OpenDB(richConnector{wideCols: colsCount})}
				outer := sql.OpenDB(NewConnector(eng))
				defer func() {
					if err := outer.Close(); err != nil {
						t.Errorf("outer.Close() failed: %v", err)
					}
				}()

				rows, err := outer.QueryContext(context.Background(), "SELECT * FROM wide_table")
				if err != nil {
					t.Fatalf("wide QueryContext failed: %v", err)
				}
				if !rows.Next() {
					t.Fatalf("expected wide row")
				}
				vals := make([]int64, colsCount)
				ptrs := make([]any, colsCount)
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if scanErr := rows.Scan(ptrs...); scanErr != nil {
					t.Fatalf("wide Scan failed: %v", scanErr)
				}
				if vals[19] != 19 {
					t.Fatalf("vals[19] = %d, want 19", vals[19])
				}
				if closeErr := rows.Close(); closeErr != nil {
					t.Fatalf("rows.Close() failed: %v", closeErr)
				}
			},
		},
		{
			name: "virtualStmt pre-classifies query intent and honors active transaction on conn",
			run: func(t *testing.T) {
				eng := &stubEngine{db: sql.OpenDB(richConnector{})}
				outer := sql.OpenDB(NewConnector(eng))
				defer func() {
					if err := outer.Close(); err != nil {
						t.Errorf("outer.Close() failed: %v", err)
					}
				}()

				stRead, err := outer.PrepareContext(context.Background(), "SELECT id FROM users")
				if err != nil {
					t.Fatalf("PrepareContext(read) failed: %v", err)
				}
				rows, err := stRead.QueryContext(context.Background(), 1)
				if err != nil {
					t.Fatalf("stRead.QueryContext failed: %v", err)
				}
				if closeErr := rows.Close(); closeErr != nil {
					t.Fatalf("rows.Close() failed: %v", closeErr)
				}
				if !eng.lastPrepared.Load() || eng.lastUseMaster.Load() {
					t.Fatalf("expected prepared read with useMaster=false, got prepared=%v useMaster=%v",
						eng.lastPrepared.Load(), eng.lastUseMaster.Load())
				}
				if closeErr := stRead.Close(); closeErr != nil {
					t.Fatalf("stRead.Close() failed: %v", closeErr)
				}

				stLock, err := outer.Prepare("SELECT id FROM users FOR UPDATE")
				if err != nil {
					t.Fatalf("Prepare(lock) failed: %v", err)
				}
				rows, err = stLock.Query()
				if err != nil {
					t.Fatalf("stLock.Query failed: %v", err)
				}
				if closeErr := rows.Close(); closeErr != nil {
					t.Fatalf("rows.Close() failed: %v", closeErr)
				}
				if !eng.lastUseMaster.Load() {
					t.Fatalf("expected pre-classified FOR UPDATE statement to set useMaster=true")
				}
				if _, execErr := stLock.Exec(1, 2); execErr != nil {
					t.Fatalf("stLock.Exec failed: %v", execErr)
				}
				if closeErr := stLock.Close(); closeErr != nil {
					t.Fatalf("stLock.Close() failed: %v", closeErr)
				}
			},
		},
		{
			name: "low-level Connector, conn, Ping, Commit, ResetSession, and closed-stmt guards",
			run: func(t *testing.T) {
				// Nil engine defensive handling.
				nilConn := NewConnector(nil)
				if _, err := nilConn.Connect(context.Background()); !errors.Is(err, errClosedFallback) {
					t.Fatalf("nilConnector.Connect = %v, want errClosedFallback", err)
				}
				if err := nilConn.Close(); err != nil {
					t.Fatalf("nilConnector.Close = %v, want nil", err)
				}

				eng := &stubEngine{db: sql.OpenDB(richConnector{})}
				c := NewConnector(eng)

				if _, err := c.Driver().Open("ignored"); !errors.Is(err, errUseOpenDB) {
					t.Fatalf("Driver.Open = %v, want errUseOpenDB", err)
				}

				canceledCtx, cancel := context.WithCancel(context.Background())
				cancel()
				if _, err := c.Connect(canceledCtx); !errors.Is(err, context.Canceled) {
					t.Fatalf("Connect(canceled) = %v, want context.Canceled", err)
				}

				rawConn, err := c.Connect(context.Background())
				if err != nil {
					t.Fatalf("Connect failed: %v", err)
				}
				vc := rawConn.(*conn)
				if !vc.IsValid() {
					t.Fatalf("expected fresh virtual conn to be valid")
				}
				if pingErr := vc.Ping(context.Background()); pingErr != nil {
					t.Fatalf("vc.Ping failed: %v", pingErr)
				}
				if _, execErr := vc.ExecContext(context.Background(), "UPDATE t SET v = 1", []driver.NamedValue{{Ordinal: 1, Value: 1}}); execErr != nil {
					t.Fatalf("vc.ExecContext failed: %v", execErr)
				}
				if resetErr := vc.ResetSession(context.Background()); resetErr != nil {
					t.Fatalf("ResetSession on clean conn = %v, want nil", resetErr)
				}

				// Legacy Prepare & Begin + Commit path.
				rawSt, err := vc.Prepare("INSERT INTO t VALUES (1)")
				if err != nil {
					t.Fatalf("vc.Prepare failed: %v", err)
				}
				vs := rawSt.(*virtualStmt)
				if chkErr := vs.CheckNamedValue(&driver.NamedValue{Ordinal: 1, Value: "x"}); chkErr != nil {
					t.Fatalf("vs.CheckNamedValue = %v, want nil", chkErr)
				}
				if vs.NumInput() != -1 {
					t.Fatalf("vs.NumInput = %d, want -1", vs.NumInput())
				}
				if _, legacyErr := vs.Exec(nil); !errors.Is(legacyErr, errLegacyUnsupported) {
					t.Fatalf("vs.Exec = %v, want errLegacyUnsupported", legacyErr)
				}
				if _, legacyErr := vs.Query(nil); !errors.Is(legacyErr, errLegacyUnsupported) {
					t.Fatalf("vs.Query = %v, want errLegacyUnsupported", legacyErr)
				}

				tx, err := vc.Begin()
				if err != nil {
					t.Fatalf("vc.Begin failed: %v", err)
				}
				if _, nestedErr := vc.BeginTx(context.Background(), driver.TxOptions{}); !errors.Is(nestedErr, errActiveTx) {
					t.Fatalf("nested BeginTx = %v, want errActiveTx", nestedErr)
				}
				// Execute pre-prepared virtualStmt while tx is active on vc -> runs inside tx!
				if _, execErr := vs.ExecContext(context.Background(), nil); execErr != nil {
					t.Fatalf("vs.ExecContext inside tx failed: %v", execErr)
				}
				txRows, err := vs.QueryContext(context.Background(), nil)
				if err != nil {
					t.Fatalf("vs.QueryContext inside tx failed: %v", err)
				}
				// Out-of-range column metadata indices return zero values safely.
				sr := txRows.(*sqlRows)
				if sr.ColumnTypeDatabaseTypeName(-1) != "" || sr.ColumnTypeScanType(99) != nil {
					t.Fatalf("expected out-of-range ColumnType calls to return zero values")
				}
				if _, ok := sr.ColumnTypeLength(-1); ok {
					t.Fatalf("expected out-of-range ColumnTypeLength ok=false")
				}
				if _, ok := sr.ColumnTypeNullable(-1); ok {
					t.Fatalf("expected out-of-range ColumnTypeNullable ok=false")
				}
				if _, _, ok := sr.ColumnTypePrecisionScale(-1); ok {
					t.Fatalf("expected out-of-range ColumnTypePrecisionScale ok=false")
				}
				if closeErr := txRows.Close(); closeErr != nil {
					t.Fatalf("txRows.Close failed: %v", closeErr)
				}
				if commitErr := tx.Commit(); commitErr != nil {
					t.Fatalf("tx.Commit failed: %v", commitErr)
				}

				// Closed virtualStmt rejects ExecContext & QueryContext.
				if closeErr := vs.Close(); closeErr != nil {
					t.Fatalf("vs.Close failed: %v", closeErr)
				}
				if _, execErr := vs.ExecContext(context.Background(), nil); !errors.Is(execErr, errStmtClosed) {
					t.Fatalf("closed vs.ExecContext = %v, want errStmtClosed", execErr)
				}
				if _, qErr := vs.QueryContext(context.Background(), nil); !errors.Is(qErr, errStmtClosed) {
					t.Fatalf("closed vs.QueryContext = %v, want errStmtClosed", qErr)
				}

				// ResetSession and Close clean up an unfinished lingering transaction.
				if _, beginErr := vc.BeginTx(context.Background(), driver.TxOptions{ReadOnly: true}); beginErr != nil {
					t.Fatalf("BeginTx(ReadOnly) failed: %v", beginErr)
				}
				if resetErr := vc.ResetSession(context.Background()); !errors.Is(resetErr, driver.ErrBadConn) {
					t.Fatalf("ResetSession with lingering tx = %v, want ErrBadConn", resetErr)
				}
				if _, beginErr := vc.Begin(); beginErr != nil {
					t.Fatalf("Begin before Close failed: %v", beginErr)
				}
				if closeErr := vc.Close(); closeErr != nil {
					t.Fatalf("vc.Close with active tx failed: %v", closeErr)
				}
				if _, execErr := vc.ExecContext(context.Background(), "SELECT 1", nil); !errors.Is(execErr, errTestClosed) {
					t.Fatalf("closed vc.ExecContext = %v, want errTestClosed", execErr)
				}
				if _, qErr := vc.QueryContext(context.Background(), "SELECT 1", nil); !errors.Is(qErr, errTestClosed) {
					t.Fatalf("closed vc.QueryContext = %v, want errTestClosed", qErr)
				}
				if pingErr := vc.Ping(context.Background()); !errors.Is(pingErr, errTestClosed) {
					t.Fatalf("closed vc.Ping = %v, want errTestClosed", pingErr)
				}

				if closeErr := c.Close(); closeErr != nil {
					t.Fatalf("Connector.Close failed: %v", closeErr)
				}
				if eng.closeCalls.Load() != 1 {
					t.Fatalf("expected Engine.Close called once, got %d", eng.closeCalls.Load())
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}
