// Package pg is PostgreSQL through a binding the app declares (ADR 0032): one
// statement ([Query], [Exec]) or several in one transaction ([Batch]) on a
// connection the node keeps in a pool. The app names the binding
// (`[connections.main]` in `wasmkeep.toml`); the node holds the URL and its
// password, and never hands them over.
//
//	rows, err := pg.Query("main", "SELECT id, total FROM orders WHERE customer = $1", customer)
//	total, _ := rows.Get(0, "total") // numeric, as exact text
//
//	// A write keyed by the caller's request: run again after an unknown
//	// outcome, it lands once.
//	_, err = pg.Exec("main",
//		"INSERT INTO orders (key, customer, total) VALUES ($1, $2, $3) ON CONFLICT (key) DO NOTHING",
//		key, customer, pg.Numeric("12.50"))
//
// What an error means ([*Error]): SafeToRetry when nothing of the call reached
// the server (Unavailable); UnknownOutcome when what it changes may have been
// kept (Timeout, UnknownOutcome, and TooLarge on a single statement). The host
// never sends a statement twice: a retry is the caller's, and a write retried
// after an unknown outcome must be keyed (a unique column and `ON CONFLICT DO
// NOTHING`), with a key that comes from the caller's request, never from a
// counter in the actor's database. Every statement of a retried [Batch] must
// be keyed.
//
// Transactions across calls: [Begin].
//
// A component that does not use this package imports no `wasmkeep:connect`.
// One that does is deployed only once every node of the app carries
// connectors, and one that calls [Begin] once every node carries transactions
// across calls.
package pg

import (
	"fmt"
	"math"
	"strconv"
	"time"
)

// Kind is why a call failed.
type Kind string

const (
	// SQL: the server answered an error ([Error.SQLState]); nothing of the
	// statement or the batch was kept.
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
	// TooLarge: the request or the answer passed a limit. In a [Batch] or a
	// [Transaction] nothing is kept; after [Query] or [Exec], what the
	// statement changed may have been kept.
	TooLarge Kind = "too-large"
)

// Error is a failed call. Match a kind with errors.Is and the sentinels
// ([ErrTimeout], ...), or read the fields with errors.As.
type Error struct {
	Kind Kind
	// Detail is the host's text. For SQL, the node's name for the SQLSTATE,
	// never the server's message, which goes to the node's log: match on
	// SQLState.
	Detail string
	// SQLState is the code, for SQL: `23505` for a unique violation.
	SQLState string
	// Statement is the failed statement's index in a batch, for SQL; else -1.
	Statement int
	// SQLDetail is the detail the host passed, for SQL; a host after 0.16.1
	// passes none.
	SQLDetail string
	// UnknownOutcome: what the call changes may have been kept. Run it again
	// only if it is keyed.
	UnknownOutcome bool
}

// The sentinels, one per kind: errors.Is(err, pg.ErrTimeout) holds for any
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
		if e.Statement >= 0 {
			return "sql " + e.SQLState + " at statement " + strconv.Itoa(e.Statement) + ": " + e.Detail
		}
		return "sql " + e.SQLState + ": " + e.Detail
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

// call is which function failed: TooLarge means "nothing kept" but after a
// single statement.
type call uint8

const (
	callQuery call = iota
	callExec
	callBatch
	callTransaction
)

func connectError(kind Kind, detail string, c call) *Error {
	unknown := kind == Timeout || kind == UnknownOutcome || (kind == TooLarge && (c == callQuery || c == callExec))
	return &Error{Kind: kind, Detail: detail, Statement: -1, UnknownOutcome: unknown}
}

// A value's type: the WIT's `value` cases, in their order.
type tag uint8

const (
	tagNull tag = iota
	tagBoolean
	tagInt16
	tagInt32
	tagInt64
	tagFloat32
	tagFloat64
	tagText
	tagBytea
	tagNumeric
	tagUUID
	tagJSON
	tagDate
	tagTime
	tagTimestamp
	tagTimestamptz
	tagOther
)

// Value is a parameter with its type spelled out: what [Numeric], [UUID], ...
// make.
type Value struct {
	tag tag
	b   bool
	i   int64
	f   float64
	s   string
	raw []byte
	oid uint32 // of a type with no case of its own
}

// Int16 is an `int2`.
func Int16(v int16) Value { return Value{tag: tagInt16, i: int64(v)} }

// Int32 is an `int4`.
func Int32(v int32) Value { return Value{tag: tagInt32, i: int64(v)} }

// Int64 is an `int8`.
func Int64(v int64) Value { return Value{tag: tagInt64, i: v} }

// Float32 is a `float4`.
func Float32(v float32) Value { return Value{tag: tagFloat32, f: float64(v)} }

// Float64 is a `float8`.
func Float64(v float64) Value { return Value{tag: tagFloat64, f: v} }

// Numeric is a `numeric`, as exact decimal text (`-12.50`, `NaN`).
func Numeric(v string) Value { return Value{tag: tagNumeric, s: v} }

// UUID is a `uuid`, as text.
func UUID(v string) Value { return Value{tag: tagUUID, s: v} }

// JSON is a `json` or `jsonb`, as text.
func JSON(v string) Value { return Value{tag: tagJSON, s: v} }

// Date is a `date`, ISO 8601 (`2026-11-14`).
func Date(v string) Value { return Value{tag: tagDate, s: v} }

// Time is a `time`, ISO 8601 (`13:05:00.25`).
func Time(v string) Value { return Value{tag: tagTime, s: v} }

// Timestamp is a `timestamp` (without time zone), ISO 8601.
func Timestamp(v string) Value { return Value{tag: tagTimestamp, s: v} }

// Timestamptz is a `timestamptz`, in microseconds since the Unix epoch; a
// time.Time parameter is one too.
func Timestamptz(micros int64) Value { return Value{tag: tagTimestamptz, i: micros} }

// toValue is a parameter as the host's value.
func toValue(p any) (Value, error) {
	switch v := p.(type) {
	case nil:
		return Value{}, nil
	case Value:
		return v, nil
	case bool:
		return Value{tag: tagBoolean, b: v}, nil
	case int:
		return Int64(int64(v)), nil
	case int8:
		return Int16(int16(v)), nil
	case int16:
		return Int16(v), nil
	case int32:
		return Int32(v), nil
	case int64:
		return Int64(v), nil
	case uint8:
		return Int16(int16(v)), nil
	case uint16:
		return Int32(int32(v)), nil
	case uint32:
		return Int64(int64(v)), nil
	case uint:
		return fromUint(uint64(v))
	case uint64:
		return fromUint(v)
	case float32:
		return Float32(v), nil
	case float64:
		return Float64(v), nil
	case string:
		return Value{tag: tagText, s: v}, nil
	case []byte:
		if v == nil {
			return Value{}, nil
		}
		return Value{tag: tagBytea, raw: v}, nil
	case time.Time:
		return Timestamptz(v.UnixMicro()), nil
	}
	return Value{}, fmt.Errorf("pg: not a parameter: %T", p)
}

func fromUint(v uint64) (Value, error) {
	if v > math.MaxInt64 {
		return Value{}, fmt.Errorf("pg: not an int8: %d", v)
	}
	return Int64(int64(v)), nil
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
	case tagBoolean:
		return v.b
	case tagInt16, tagInt32, tagInt64, tagTimestamptz:
		return v.i
	case tagFloat32, tagFloat64:
		return v.f
	case tagBytea:
		return v.raw
	}
	return v.s
}

// Column is a column: its name and the type OID Postgres sent.
type Column struct {
	Name    string
	TypeOID uint32
}

// Rows is a query's result: the columns, then one slice of values per row, in
// column order. A value is nil (NULL); a bool; an int64 for int2, int4, int8
// and timestamptz (microseconds since the Unix epoch, UTC); a float64 for
// float4 and float8; a []byte for bytea; and a string for every other type
// (numeric as exact text, uuid, json, date, time, timestamp, and a type with
// no case of its own, as Postgres writes it).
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

// Options bounds a call.
type Options struct {
	// Timeout is 5 s by default (0), never past the event's deadline.
	Timeout time.Duration
}

func (o Options) ms() uint32 {
	ms := (o.Timeout + time.Millisecond - 1) / time.Millisecond
	return uint32(min(max(ms, 0), math.MaxUint32))
}

// Query runs one statement that returns rows (a SELECT, or a write with
// RETURNING). Parameters (`$1`, ...) are nil (NULL), a bool, an integer (an
// int32 is an int4, an int or int64 an int8), a float, a string (text:
// Postgres casts it where the statement says, `$1::inet`), a []byte (bytea), a
// time.Time (timestamptz), or a [Value]. The error is an [*Error].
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

// Exec runs one statement that returns no rows, and returns the number of rows
// it changed. The error is an [*Error].
func Exec(binding, sql string, params ...any) (uint64, error) {
	return ExecWith(Options{}, binding, sql, params...)
}

// ExecWith is [Exec] with options.
func ExecWith(o Options, binding, sql string, params ...any) (uint64, error) {
	values, err := toValues(params)
	if err != nil {
		return 0, err
	}
	return hostExec(o.ms(), binding, sql, values)
}

// Statement is one statement of a [Batch]: what [QueryStmt] and [ExecStmt]
// make.
type Statement struct {
	SQL    string
	Params []any
	// Rows: answer the rows, else the number of rows changed.
	Rows bool
}

// QueryStmt is a statement of a [Batch] answering its rows.
func QueryStmt(sql string, params ...any) Statement { return Statement{sql, params, true} }

// ExecStmt is a statement of a [Batch] answering the number of rows it
// changed.
func ExecStmt(sql string, params ...any) Statement { return Statement{sql, params, false} }

// Outcome is what one statement of a [Batch] answered: Rows, or (Rows nil) the
// number of rows Changed.
type Outcome struct {
	Rows    *Rows
	Changed uint64
}

// Batch runs several statements in one transaction, in order, with no code
// between them: all kept, or none. One outcome per statement. At most 100
// statements. The error is an [*Error].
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

// Transaction is an open transaction across calls ([Begin]), on a connection
// lent to this event alone. After [Transaction.Commit],
// [Transaction.Rollback], its timeout or the end of its event, every call on
// it fails (Timeout after its timeout, NotAllowed otherwise). A SQL error from
// a statement aborts the transaction on the server: its later statements are
// refused there, and a commit keeps nothing.
type Transaction struct {
	tx *hostTransaction
}

// Begin begins a transaction on a connection of binding, lent to this event:
//
//	tx, err := pg.Begin("main")
//	if err != nil { return err }
//	defer tx.Close() // rolls back if not committed
//	rows, err := tx.Query("SELECT balance FROM accounts WHERE id = $1 FOR UPDATE", id)
//	// ... decide with the actor's own state ...
//	_, err = tx.Exec("UPDATE accounts SET balance = balance - $1 WHERE id = $2", amount, id)
//	err = tx.Commit()
//
// One open transaction per event, across bindings, and while it is open
// [Query], [Exec] and [Batch] on its binding are refused (NotAllowed): run the
// statement in the transaction. It lives at most the binding's
// `transaction-timeout-ms` (5 s by default, at most 10 s) and never past the
// event: the node then rolls it back. Refused on a `read-only` binding.
func Begin(binding string) (*Transaction, error) { return BeginWith(Options{}, binding) }

// BeginWith is [Begin] with options, which bound the wait for a connection and
// the BEGIN.
func BeginWith(o Options, binding string) (*Transaction, error) {
	tx, err := hostBegin(o.ms(), binding)
	if err != nil {
		return nil, err
	}
	return &Transaction{tx}, nil
}

func (t *Transaction) open() (*hostTransaction, error) {
	if t.tx == nil {
		return nil, connectError(NotAllowed, "the transaction is closed", callTransaction)
	}
	return t.tx, nil
}

// Query runs one statement that returns rows, inside the transaction.
func (t *Transaction) Query(sql string, params ...any) (*Rows, error) {
	return t.QueryWith(Options{}, sql, params...)
}

// QueryWith is [Transaction.Query] with options.
func (t *Transaction) QueryWith(o Options, sql string, params ...any) (*Rows, error) {
	values, err := toValues(params)
	if err != nil {
		return nil, err
	}
	tx, err := t.open()
	if err != nil {
		return nil, err
	}
	return hostTxQuery(tx, o.ms(), sql, values)
}

// Exec runs one statement that returns no rows, inside the transaction, and
// returns the number of rows it changed.
func (t *Transaction) Exec(sql string, params ...any) (uint64, error) {
	return t.ExecWith(Options{}, sql, params...)
}

// ExecWith is [Transaction.Exec] with options.
func (t *Transaction) ExecWith(o Options, sql string, params ...any) (uint64, error) {
	values, err := toValues(params)
	if err != nil {
		return 0, err
	}
	tx, err := t.open()
	if err != nil {
		return 0, err
	}
	return hostTxExec(tx, o.ms(), sql, values)
}

// Commit commits, and gives the connection back. A SQL error (a deferred
// constraint, or a transaction an earlier error aborted) means nothing was
// kept; UnknownOutcome, that it may have been.
func (t *Transaction) Commit() error {
	tx, err := t.open()
	if err != nil {
		return err
	}
	defer t.Close()
	return hostCommit(tx)
}

// Rollback rolls back, and gives the connection back.
func (t *Transaction) Rollback() error {
	tx, err := t.open()
	if err != nil {
		return err
	}
	defer t.Close()
	return hostRollback(tx)
}

// Close lets go of the transaction: rolled back if still open. Safe to call
// more than once, and after a commit or a rollback.
func (t *Transaction) Close() {
	if t.tx != nil {
		t.tx.Drop()
		t.tx = nil
	}
}
