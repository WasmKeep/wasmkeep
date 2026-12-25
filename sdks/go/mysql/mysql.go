// Package mysql is MySQL and MariaDB through a binding the app declares (ADR
// 0032): one statement ([Query], [Exec]) or several in one transaction
// ([Batch]) on a connection the node keeps in a pool. The app names the
// binding (`[connections.main]` with `kind = "mysql"` in `wasmkeep.toml`); the
// node holds the URL and its password, and never hands them over.
//
//	rows, err := mysql.Query("main", "SELECT id, total FROM orders WHERE customer = ?", customer)
//	total, _ := rows.Get(0, "total") // DECIMAL, as exact text
//
//	// A write keyed by the caller's request: run again after an unknown
//	// outcome, it lands once.
//	done, err := mysql.Exec("main", "INSERT IGNORE INTO orders (`key`, customer, total) VALUES (?, ?, ?)",
//		key, customer, mysql.Decimal("12.50"))
//	id, generated := done.LastInsertID, done.HasInsertID
//
// What an error means ([*Error]): SafeToRetry when nothing of the call reached
// the server (Unavailable); UnknownOutcome when what it changes may have been
// kept (Timeout, UnknownOutcome, and TooLarge on a single statement). The host
// never sends a statement twice: a retry is the caller's, and a write retried
// after an unknown outcome must be keyed (a unique key and `INSERT IGNORE` or
// `ON DUPLICATE KEY UPDATE`), with a key that comes from the caller's request,
// never from a counter in the actor's database.
//
// A component that does not use this package imports no
// `wasmkeep:connect/mysql`. One that does is deployed only once every node of
// the app carries the MySQL connector.
package mysql

import (
	"fmt"
	"math"
	"strconv"
	"time"
)

// Kind is why a call failed.
type Kind string

const (
	// SQL: the server answered an error ([Error.Code]); in a [Batch], nothing
	// of it was kept.
	SQL Kind = "sql"
	// NotAllowed: the binding does not exist, this class is not listed, it
	// has no URL, or the statement was refused before anything was sent.
	NotAllowed Kind = "not-allowed"
	// Unavailable: no byte of the call can have reached the server (`pool
	// busy`, `node busy`, `not held`, the connect failed): safe to retry.
	Unavailable Kind = "unavailable"
	// Timeout: the deadline passed after the call was sent: an unknown
	// outcome.
	Timeout Kind = "timeout"
	// UnknownOutcome: the connection broke once a byte may have left.
	UnknownOutcome Kind = "unknown-outcome"
	// TooLarge: the request or the answer passed a limit. In a [Batch]
	// nothing is kept; after [Query] or [Exec], what the statement changed may
	// have been kept.
	TooLarge Kind = "too-large"
)

// Error is a failed call. Match a kind with errors.Is and the sentinels
// ([ErrTimeout], ...), or read the fields with errors.As.
type Error struct {
	Kind Kind
	// Detail is the host's text. For SQL, the node's name for the codes, never
	// the server's message, which goes to the node's log: match on Code.
	Detail string
	// Code is the MySQL error number, for SQL: 1062 for a duplicate key.
	Code uint16
	// SQLState is the SQLSTATE, for SQL: `23000` for a duplicate key.
	SQLState string
	// Statement is the failed statement's index in a batch, for SQL; else -1.
	Statement int
	// UnknownOutcome: what the call changes may have been kept. Run it again
	// only if it is keyed.
	UnknownOutcome bool
}

// The sentinels, one per kind: errors.Is(err, mysql.ErrTimeout) holds for any
// *Error of that kind.
var (
	ErrSQL            = &Error{Kind: SQL}
	ErrNotAllowed     = &Error{Kind: NotAllowed}
	ErrUnavailable    = &Error{Kind: Unavailable}
	ErrTimeout        = &Error{Kind: Timeout}
	ErrUnknownOutcome = &Error{Kind: UnknownOutcome}
	ErrTooLarge       = &Error{Kind: TooLarge}
)

// SafeToRetry: nothing of the call reached the server (Unavailable), so
// running it again cannot run it twice.
func (e *Error) SafeToRetry() bool { return e.Kind == Unavailable }

// Is matches any *Error of the same kind.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Kind == e.Kind
}

func (e *Error) Error() string {
	switch e.Kind {
	case SQL:
		at := ""
		if e.Statement >= 0 {
			at = " at statement " + strconv.Itoa(e.Statement)
		}
		return "sql " + strconv.Itoa(int(e.Code)) + " (" + e.SQLState + ")" + at + ": " + e.Detail
	case NotAllowed:
		return "not allowed: " + e.Detail
	case Timeout:
		return "timeout: the call may have run"
	case UnknownOutcome:
		return "unknown outcome: " + e.Detail
	case TooLarge:
		if e.UnknownOutcome {
			return "too large: the statement may have run"
		}
		return "too large: nothing of the batch was kept"
	}
	return string(e.Kind) + ": " + e.Detail
}

// connectError: `single` after one statement, whose rows alone may be lost.
func connectError(kind Kind, detail string, single bool) *Error {
	unknown := kind == Timeout || kind == UnknownOutcome || kind == TooLarge && single
	return &Error{Kind: kind, Detail: detail, Statement: -1, UnknownOutcome: unknown}
}

// A value's type: the WIT's `value` cases, in their order.
type tag uint8

const (
	tagNull tag = iota
	tagInt64
	tagUint64
	tagFloat32
	tagFloat64
	tagDecimal
	tagText
	tagBytes
	tagJSON
	tagDate
	tagTime
	tagDatetime
)

// Value is a parameter with its type spelled out: what [Decimal], [JSON], ...
// make.
type Value struct {
	tag tag
	i   int64
	u   uint64
	f   float64
	s   string
	raw []byte
}

// Float32 is a `FLOAT`.
func Float32(v float32) Value { return Value{tag: tagFloat32, f: float64(v)} }

// Decimal is a `DECIMAL`, as exact decimal text (`-12.50`).
func Decimal(v string) Value { return Value{tag: tagDecimal, s: v} }

// JSON is a `JSON`, as text.
func JSON(v string) Value { return Value{tag: tagJSON, s: v} }

// Date is a `DATE` (`2026-11-14`).
func Date(v string) Value { return Value{tag: tagDate, s: v} }

// Time is a `TIME`, a duration (`13:05:00.25`, `-838:59:59`).
func Time(v string) Value { return Value{tag: tagTime, s: v} }

// Datetime is a `DATETIME` or a `TIMESTAMP`: ISO 8601 without a zone, read as
// UTC. A time.Time parameter is one too.
func Datetime(v string) Value { return Value{tag: tagDatetime, s: v} }

func signed(v int64) Value    { return Value{tag: tagInt64, i: v} }
func unsigned(v uint64) Value { return Value{tag: tagUint64, u: v} }

// toValue is a parameter as the host's value: a signed integer binds as a
// signed BIGINT, an unsigned one as an unsigned one.
func toValue(p any) (Value, error) {
	switch v := p.(type) {
	case nil:
		return Value{}, nil
	case Value:
		return v, nil
	case bool:
		if v {
			return signed(1), nil
		}
		return signed(0), nil
	case int:
		return signed(int64(v)), nil
	case int8:
		return signed(int64(v)), nil
	case int16:
		return signed(int64(v)), nil
	case int32:
		return signed(int64(v)), nil
	case int64:
		return signed(v), nil
	case uint:
		return unsigned(uint64(v)), nil
	case uint8:
		return unsigned(uint64(v)), nil
	case uint16:
		return unsigned(uint64(v)), nil
	case uint32:
		return unsigned(uint64(v)), nil
	case uint64:
		return unsigned(v), nil
	case float32:
		return Float32(v), nil
	case float64:
		return Value{tag: tagFloat64, f: v}, nil
	case string:
		return Value{tag: tagText, s: v}, nil
	case []byte:
		if v == nil {
			return Value{}, nil
		}
		return Value{tag: tagBytes, raw: v}, nil
	case time.Time:
		return Datetime(v.UTC().Format("2006-01-02T15:04:05.999999")), nil
	}
	return Value{}, fmt.Errorf("mysql: not a parameter: %T", p)
}

func toValues(params []any) ([]Value, error) {
	out := make([]Value, 0, len(params))
	for _, p := range params {
		v, err := toValue(p)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// read is a value of a row as Go code reads it.
func (v Value) read() any {
	switch v.tag {
	case tagNull:
		return nil
	case tagInt64:
		return v.i
	case tagUint64:
		return v.u
	case tagFloat32, tagFloat64:
		return v.f
	case tagBytes:
		return v.raw
	}
	return v.s
}

// Column is a column: its name, and the type and flags MySQL sent (type 3 is
// INT, 253 VARCHAR; flag 32 is UNSIGNED).
type Column struct {
	Name     string
	TypeCode uint8
	Flags    uint16
}

// Rows is a query's result: the columns, then one slice of values per row, in
// column order. A value is nil (NULL); an int64 for the signed integer types
// (BOOLEAN is 0 or 1); a uint64 for the unsigned ones and YEAR; a float64 for
// FLOAT and DOUBLE; a []byte for binary strings, BIT and spatial values; and a
// string for every other type (DECIMAL as exact text, JSON, DATE, TIME, and
// DATETIME and TIMESTAMP in UTC, ISO 8601 without a zone).
type Rows struct {
	Columns []Column
	Values  [][]any
}

// Len is the number of rows.
func (r *Rows) Len() int { return len(r.Values) }

// Column is the index of the first column called name, or -1.
func (r *Rows) Column(name string) int {
	for i, c := range r.Columns {
		if c.Name == name {
			return i
		}
	}
	return -1
}

// Get is the value at row in the first column called name; false when there
// is no such row or column.
func (r *Rows) Get(row int, name string) (any, bool) {
	i := r.Column(name)
	if i < 0 || row < 0 || row >= len(r.Values) {
		return nil, false
	}
	return r.Values[row][i], true
}

// Changed is what a statement that returns no rows did.
type Changed struct {
	// Rows is the number of rows it matched.
	Rows uint64
	// LastInsertID is the AUTO_INCREMENT value it generated, if HasInsertID.
	LastInsertID uint64
	HasInsertID  bool
}

// Options bounds a call.
type Options struct {
	// Timeout is 5 s by default (0), never past the event's deadline.
	Timeout time.Duration
}

func (o Options) ms() uint32 {
	ms := (o.Timeout + time.Millisecond - 1) / time.Millisecond
	return uint32(min(max(ms, 0), math.MaxUint32))
}

// Query runs one statement that returns rows (a SELECT). Parameters (`?`) are
// nil (NULL), a bool (1 or 0), an integer, a float, a string, a []byte, a
// time.Time (DATETIME, in UTC), or a [Value]. The error is an [*Error].
func Query(binding, sql string, params ...any) (*Rows, error) {
	return QueryWith(Options{}, binding, sql, params...)
}

// QueryWith is [Query] with options.
func QueryWith(o Options, binding, sql string, params ...any) (*Rows, error) {
	values, err := toValues(params)
	if err != nil {
		return nil, err
	}
	return hostQuery(o.ms(), binding, sql, values)
}

// Exec runs one statement that returns no rows. The error is an [*Error].
func Exec(binding, sql string, params ...any) (Changed, error) {
	return ExecWith(Options{}, binding, sql, params...)
}

// ExecWith is [Exec] with options.
func ExecWith(o Options, binding, sql string, params ...any) (Changed, error) {
	values, err := toValues(params)
	if err != nil {
		return Changed{}, err
	}
	return hostExec(o.ms(), binding, sql, values)
}

// Statement is one statement of a [Batch]: what [QueryStmt] and [ExecStmt]
// make.
type Statement struct {
	SQL    string
	Params []any
	// Rows: answer the rows, else what it changed.
	Rows bool
}

// QueryStmt is a statement of a [Batch] answering its rows.
func QueryStmt(sql string, params ...any) Statement { return Statement{sql, params, true} }

// ExecStmt is a statement of a [Batch] answering what it changed.
func ExecStmt(sql string, params ...any) Statement { return Statement{sql, params, false} }

// Outcome is what one statement of a [Batch] answered: Rows, or (Rows nil)
// what it Changed.
type Outcome struct {
	Rows    *Rows
	Changed Changed
}

// Batch runs several statements in one transaction, in order, with no code
// between them: all kept, or none (on InnoDB; a statement MySQL commits on its
// own is refused). One outcome per statement. At most 100 statements. The
// error is an [*Error].
func Batch(binding string, statements ...Statement) ([]Outcome, error) {
	return BatchWith(Options{}, binding, statements...)
}

// statement is a [Statement] with its parameters as the host's values.
type statement struct {
	sql    string
	params []Value
	rows   bool
}

// BatchWith is [Batch] with options.
func BatchWith(o Options, binding string, statements ...Statement) ([]Outcome, error) {
	wire := make([]statement, 0, len(statements))
	for _, s := range statements {
		values, err := toValues(s.Params)
		if err != nil {
			return nil, err
		}
		wire = append(wire, statement{s.SQL, values, s.Rows})
	}
	return hostBatch(o.ms(), binding, wire)
}
