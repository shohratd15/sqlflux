package sqldriver

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"sync"
)

const inlineRowCols = 16

var sqlRowsPool = sync.Pool{
	New: func() any {
		return &sqlRows{}
	},
}

var (
	_ driver.Rows                           = (*sqlRows)(nil)
	_ driver.RowsNextResultSet              = (*sqlRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*sqlRows)(nil)
	_ driver.RowsColumnTypeLength           = (*sqlRows)(nil)
	_ driver.RowsColumnTypeNullable         = (*sqlRows)(nil)
	_ driver.RowsColumnTypePrecisionScale   = (*sqlRows)(nil)
	_ driver.RowsColumnTypeScanType         = (*sqlRows)(nil)
)

// sqlRows adapts a physical *sql.Rows into a driver.Rows, pooling wrapper instances
// and using inline fixed buffers for <= 16 columns so steady-state queries perform
// zero sqlflux heap allocations while preserving column metadata and multi-result-sets.
type sqlRows struct {
	rows       *sql.Rows
	cols       []string
	colTypes   []*sql.ColumnType
	scanBuf    []any
	scanPtrs   []any
	inlineBuf  [inlineRowCols]any
	inlinePtrs [inlineRowCols]any
	colTypesOK bool
	scanReady  bool
	peekedNext bool
	hasNext    bool
}

func newSQLRows(rows *sql.Rows) (*sqlRows, error) {
	cols, err := rows.Columns()
	if err != nil {
		return nil, sanitizeDriverErr(errors.Join(err, rows.Close()))
	}
	r := sqlRowsPool.Get().(*sqlRows)
	r.rows = rows
	r.cols = cols
	r.colTypes = nil
	r.colTypesOK = false
	r.scanReady = false
	r.peekedNext = false
	r.hasNext = false
	return r, nil
}

func (r *sqlRows) ensureScanBuffers() {
	if r.scanReady {
		return
	}
	r.scanReady = true
	n := len(r.cols)
	if n == 0 {
		r.scanBuf = nil
		r.scanPtrs = nil
		return
	}
	if n <= inlineRowCols {
		r.scanBuf = r.inlineBuf[:n]
		r.scanPtrs = r.inlinePtrs[:n]
	} else {
		r.scanBuf = make([]any, n)
		r.scanPtrs = make([]any, n)
	}
	for i := range n {
		r.scanPtrs[i] = &r.scanBuf[i]
	}
}

func (r *sqlRows) ensureColumnTypes() []*sql.ColumnType {
	if !r.colTypesOK {
		r.colTypesOK = true
		if types, err := r.rows.ColumnTypes(); err == nil {
			r.colTypes = types
		}
	}
	return r.colTypes
}

// Columns returns the column names of the current result set.
func (r *sqlRows) Columns() []string {
	return r.cols
}

// Close closes the underlying *sql.Rows, clears scanned references for GC hygiene,
// and returns the wrapper to sqlRowsPool.
func (r *sqlRows) Close() error {
	if r.rows == nil {
		return nil
	}
	inner := r.rows
	r.rows = nil
	r.cols = nil
	r.colTypes = nil
	r.colTypesOK = false
	if r.scanBuf != nil {
		clear(r.scanBuf)
		r.scanBuf = nil
	}
	if r.scanPtrs != nil {
		clear(r.scanPtrs)
		r.scanPtrs = nil
	}
	r.scanReady = false
	r.peekedNext = false
	r.hasNext = false

	err := sanitizeDriverErr(inner.Close())
	sqlRowsPool.Put(r)
	return err
}

// Next advances to the next row and populates dest with the scanned column values.
func (r *sqlRows) Next(dest []driver.Value) error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return sanitizeDriverErr(err)
		}
		return io.EOF
	}
	r.ensureScanBuffers()
	if err := r.rows.Scan(r.scanPtrs...); err != nil {
		return sanitizeDriverErr(err)
	}
	for i := range dest {
		dest[i] = r.scanBuf[i]
	}
	return nil
}

// HasNextResultSet reports whether another result set is available after the current one.
// Because (*sql.Rows).NextResultSet advances eagerly, this buffers the advance for the
// subsequent NextResultSet() call invoked by database/sql.
func (r *sqlRows) HasNextResultSet() bool {
	if !r.peekedNext {
		r.hasNext = r.rows.NextResultSet()
		r.peekedNext = true
	}
	return r.hasNext
}

// NextResultSet advances to the next result set or returns io.EOF if none remains.
func (r *sqlRows) NextResultSet() error {
	var ok bool
	if r.peekedNext {
		ok = r.hasNext
		r.peekedNext = false
		r.hasNext = false
	} else {
		ok = r.rows.NextResultSet()
	}
	if !ok {
		if err := r.rows.Err(); err != nil {
			return sanitizeDriverErr(err)
		}
		return io.EOF
	}
	cols, err := r.rows.Columns()
	if err != nil {
		return sanitizeDriverErr(err)
	}
	if r.scanBuf != nil {
		clear(r.scanBuf)
		r.scanBuf = nil
	}
	if r.scanPtrs != nil {
		clear(r.scanPtrs)
		r.scanPtrs = nil
	}
	r.cols = cols
	r.colTypes = nil
	r.colTypesOK = false
	r.scanReady = false
	return nil
}

// ColumnTypeDatabaseTypeName returns the database system type name for column index.
func (r *sqlRows) ColumnTypeDatabaseTypeName(index int) string {
	types := r.ensureColumnTypes()
	if index < 0 || index >= len(types) {
		return ""
	}
	return types[index].DatabaseTypeName()
}

// ColumnTypeLength returns the column length for variable-length types.
func (r *sqlRows) ColumnTypeLength(index int) (int64, bool) {
	types := r.ensureColumnTypes()
	if index < 0 || index >= len(types) {
		return 0, false
	}
	return types[index].Length()
}

// ColumnTypeNullable reports whether column index may be null.
func (r *sqlRows) ColumnTypeNullable(index int) (bool, bool) {
	types := r.ensureColumnTypes()
	if index < 0 || index >= len(types) {
		return false, false
	}
	return types[index].Nullable()
}

// ColumnTypePrecisionScale returns precision and scale for decimal types.
func (r *sqlRows) ColumnTypePrecisionScale(index int) (int64, int64, bool) {
	types := r.ensureColumnTypes()
	if index < 0 || index >= len(types) {
		return 0, 0, false
	}
	return types[index].DecimalSize()
}

// ColumnTypeScanType returns the Go scan type for column index.
func (r *sqlRows) ColumnTypeScanType(index int) reflect.Type {
	types := r.ensureColumnTypes()
	if index < 0 || index >= len(types) {
		return nil
	}
	return types[index].ScanType()
}
