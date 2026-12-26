package wasmkeep

import (
	"strconv"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/sqlvalue"
)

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
type Rows = sqlvalue.Rows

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

// paramError is the error for parameter i (from 0) of a type SQLite cannot
// take.
func paramError(i int) error {
	return &SQLError{Kind: "bind", Message: "parameter " + strconv.Itoa(i+1) + ": unsupported type"}
}
