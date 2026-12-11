package wasmkeep

import "strconv"

// SQLError is a statement that failed.
type SQLError struct {
	// Kind is the host's sql-error-kind: "syntax", "constraint", "bind",
	// "multiple-statements", "quota-exceeded", "not-allowed" or
	// "internal".
	Kind string
	// Message is the detail, usually SQLite's own message.
	Message string
}

func (e *SQLError) Error() string { return e.Message }

// Rows is a query's result: column names, then one slice of values per
// row, in column order. A value is nil (NULL), int64, float64, string or
// []byte, as SQLite stored it.
type Rows struct {
	Columns []string
	Values  [][]any
}

// Len is the number of rows.
func (r *Rows) Len() int { return len(r.Values) }

// Column is the index of the column name, or -1.
func (r *Rows) Column(name string) int {
	for i, c := range r.Columns {
		if c == name {
			return i
		}
	}
	return -1
}

// Get is the value at row, col; nil past the end.
func (r *Rows) Get(row, col int) any {
	if row < 0 || row >= len(r.Values) || col < 0 || col >= len(r.Values[row]) {
		return nil
	}
	return r.Values[row][col]
}

// Int is the value at row, col as an integer: a REAL is truncated,
// anything else 0 (cast in SQL to read TEXT as a number).
func (r *Rows) Int(row, col int) int64 {
	switch v := r.Get(row, col).(type) {
	case int64:
		return v
	case float64:
		return int64(v)
	}
	return 0
}

// Float is the value at row, col as a float: an INTEGER converted,
// anything else 0.
func (r *Rows) Float(row, col int) float64 {
	switch v := r.Get(row, col).(type) {
	case float64:
		return v
	case int64:
		return float64(v)
	}
	return 0
}

// String is the value at row, col as text: a BLOB's bytes, a number
// formatted, NULL "".
func (r *Rows) String(row, col int) string {
	switch v := r.Get(row, col).(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
	return ""
}

// Bytes is the value at row, col as bytes: TEXT's bytes, anything else
// nil.
func (r *Rows) Bytes(row, col int) []byte {
	switch v := r.Get(row, col).(type) {
	case []byte:
		return v
	case string:
		return []byte(v)
	}
	return nil
}

// IsNull reports whether the value at row, col is NULL (or past the end).
func (r *Rows) IsNull(row, col int) bool { return r.Get(row, col) == nil }

// QueryInt runs a query and returns the first column of its first row as
// an integer; a query with no rows is an error.
func QueryInt(sql string, params ...any) (int64, error) {
	rows, err := Query(sql, params...)
	if err != nil {
		return 0, err
	}
	if rows.Len() == 0 {
		return 0, &SQLError{Kind: "internal", Message: "query returned no rows"}
	}
	return rows.Int(0, 0), nil
}

// param is a statement parameter as SQLite takes it: nil, int64, float64,
// string or []byte; false for a type it cannot take (an unsigned integer
// past int64 among them).
func param(p any) (any, bool) {
	switch v := p.(type) {
	case nil, int64, float64, string, []byte:
		return v, true
	case bool:
		if v {
			return int64(1), true
		}
		return int64(0), true
	case int:
		return int64(v), true
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case uint:
		return uintParam(uint64(v))
	case uint8:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint64:
		return uintParam(v)
	case float32:
		return float64(v), true
	}
	return nil, false
}

// uintParam refuses what an SQLite integer (signed 64-bit) cannot hold.
func uintParam(v uint64) (any, bool) {
	if v > 1<<63-1 {
		return nil, false
	}
	return int64(v), true
}

// paramError is the error for parameter i (from 0) of a type SQLite cannot
// take.
func paramError(i int) error {
	return &SQLError{Kind: "bind", Message: "parameter " + strconv.Itoa(i+1) + ": unsupported type"}
}
