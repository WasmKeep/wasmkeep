// Package db is the client of a database kept by one actor (ADR 0029): an
// actor whose SQLite database holds an app's tables, one writer, which runs
// the SQL that the app's other actors send it.
//
// The class that owns the tables is db.wasm of a release, or one in Rust or
// TypeScript (examples/db, examples/ts-db). This package speaks its protocol (`/wasmkeep-db/v1`)
// through the app's [call.Caller], byte for byte as their own clients do:
//
//	main := db.New("db/main", wasmkeep.Caller).Migrations(
//		"CREATE TABLE todos (id INTEGER PRIMARY KEY, text TEXT NOT NULL)",
//	)
//	_, err := main.Exec("INSERT INTO todos (text) VALUES (?1)", "buy milk")
//	rows, err := main.Query("SELECT id, text FROM todos WHERE done = ?1", 0)
//	for i := range rows.Len() {
//		id, text := rows.Int(i, 0), rows.String(i, 1)
//	}
//
// SQL comes from your code, never from a client: the database runs whatever
// SQL its callers send. Never pass SQL text from a request to a [Client], and
// bind every value as a parameter (`?1`), never by formatting it into the SQL.
package db

import (
	"errors"
	"strconv"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/sqlvalue"
)

const (
	readPath    = "/wasmkeep-db/v1/read"
	writePath   = "/wasmkeep-db/v1/write"
	migratePath = "/wasmkeep-db/v1/migrate"
)

// Kind is why a request to a database failed.
type Kind string

const (
	// SQL: a statement failed in the database ([Error.Statement]), or the
	// transaction failed to begin or commit (-1). Nothing of the request was
	// kept.
	SQL Kind = "sql"
	// NotAllowed: a statement controls the transaction (`BEGIN`, `COMMIT`,
	// ...), refused before anything ran.
	NotAllowed Kind = "not-allowed"
	// TooLarge: the request or its answer is over a limit of the database.
	TooLarge Kind = "too-large"
	// Call: the call failed, the commit was kept locally but could not be made
	// durable, or the database answered 200 with something that cannot be read.
	// A write may then have been committed.
	Call Kind = "call"
	// Refused: any other answer ([Error.Status]: 403 for a refused caller).
	Refused Kind = "refused"
)

// Error is a failed request. Match a kind with errors.Is and the sentinels
// ([ErrSQL], ...), or read the fields with errors.As.
type Error struct {
	Kind Kind
	// Detail is SQLite's message, the call's error or the database's answer.
	Detail string
	// SQLKind is the host's kind, for SQL: "syntax", "constraint", "bind",
	// "multiple-statements", "quota-exceeded", "not-allowed" or "internal".
	SQLKind string
	// Statement is the failed statement's index, for SQL and NotAllowed; else
	// -1.
	Statement int
	// Status is the database's status, for Refused.
	Status uint16
}

// The sentinels, one per kind: errors.Is(err, db.ErrCall) holds for any
// *Error of that kind.
var (
	ErrSQL        = &Error{Kind: SQL, Statement: -1}
	ErrNotAllowed = &Error{Kind: NotAllowed, Statement: -1}
	ErrTooLarge   = &Error{Kind: TooLarge, Statement: -1}
	ErrCall       = &Error{Kind: Call, Statement: -1}
	ErrRefused    = &Error{Kind: Refused, Statement: -1}
)

// Error is the Rust SDK's message for the same error.
func (e *Error) Error() string {
	switch e.Kind {
	case SQL:
		where := "transaction"
		if e.Statement >= 0 {
			where = "statement " + strconv.Itoa(e.Statement)
		}
		return where + ": " + e.SQLKind + " error: " + e.Detail
	case NotAllowed:
		return "statement " + strconv.Itoa(e.Statement) + ": " + e.Detail
	case TooLarge:
		return "too large: " + e.Detail
	case Call:
		return e.Detail
	}
	return "database answered " + strconv.FormatUint(uint64(e.Status), 10) + ": " + e.Detail
}

// Is matches any *Error of the same kind.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Kind == e.Kind
}

// badReply is a 200 that cannot be read. It says that the statements ran, so it
// is no refusal.
func badReply() *Error {
	return &Error{Kind: Call, Detail: "database answered 200: malformed reply from database", Statement: -1}
}

// Rows is a query's result, as an actor's own database gives it
// (wasmkeep.Rows is the same type).
type Rows = sqlvalue.Rows

// Statement is one statement of a [Client.Batch] or a [Client.Read]: what
// [QueryStmt] and [ExecStmt] make.
type Statement struct {
	// SQL is one statement, with `?`, `?N` or `:name` placeholders.
	SQL string
	// Params are bound to the placeholders, in order.
	Params []any
	// Rows: answer the rows, else the number of rows changed.
	Rows bool
}

// QueryStmt is a statement answering its rows: a SELECT, or a write with
// RETURNING.
func QueryStmt(sql string, params ...any) Statement { return Statement{sql, params, true} }

// ExecStmt is a statement answering the number of rows it changed.
func ExecStmt(sql string, params ...any) Statement { return Statement{sql, params, false} }

// Outcome is what one statement answered: Rows, or (Rows nil) the number of
// rows Changed.
type Outcome struct {
	Rows    *Rows
	Changed uint64
}

// Client reaches one database actor. Cheap to create.
type Client struct {
	address    string
	call       call.Caller
	migrations []string
	named      string // of the migrations, as a request has it; "" without any
}

// New is the database at address (`class/name`, such as `db/main`), reached
// through c (wasmkeep.Caller). If the name comes from a request (one database
// per tenant), check it against the names you serve first.
func New(address string, c call.Caller) *Client {
	return &Client{address: address, call: c}
}

// Migrations is this client with the schema, for a database whose class is
// db.wasm of a release: statements, in order. A request to a database that has
// not applied them all brings them first, and is then sent again. Only ever
// append to the list, and give the same one to every client of the database.
//
// A list that is a beginning of what is applied goes on, so old code works while
// a deploy rolls: a migration must leave the version before working.
func (c *Client) Migrations(migrations ...string) *Client {
	with := *c
	with.migrations = append([]string(nil), migrations...)
	with.named = named(with.migrations)
	return &with
}

// Migrate applies the migrations that the database lacks, each once and in its
// own durable transaction, and returns how many. For a deploy step: a slow one is
// then in no user's request.
func (c *Client) Migrate() (int, error) {
	if len(c.migrations) == 0 {
		return 0, nil
	}
	status, reply, err := c.post(migratePath, encodeList(c.migrations))
	if err != nil {
		return 0, migrateFailed(err.Error())
	}
	return decodeMigrated(status, reply)
}

func (c *Client) post(path string, body []byte) (uint16, []byte, error) {
	headers := [][2]string{{"content-type", "application/json"}}
	return c.call(c.address, "POST", path, headers, body)
}

// Address is the database's address.
func (c *Client) Address() string { return c.address }

// Query runs one read and returns its rows. A read never changes the
// database: it runs in a transaction that is rolled back. Parameters are nil
// (NULL), a bool (0 or 1), an integer, a float, a string (text) or a []byte
// (blob); an error that is not an [*Error] is one of another type, and nothing
// was sent.
func (c *Client) Query(sql string, params ...any) (*Rows, error) {
	out, err := c.Read(QueryStmt(sql, params...))
	if err != nil {
		return nil, err
	}
	return out[0].Rows, nil
}

// Exec runs one write, durably, and returns the number of rows it changed.
// Parameters are those of [Client.Query].
func (c *Client) Exec(sql string, params ...any) (uint64, error) {
	out, err := c.Batch(ExecStmt(sql, params...))
	if err != nil {
		return 0, err
	}
	return out[0].Changed, nil
}

// Batch runs statements in order in one transaction, committed durably once
// all succeed: all are kept, or none. One outcome per statement.
func (c *Client) Batch(statements ...Statement) ([]Outcome, error) {
	return c.send(writePath, statements)
}

// Read runs reads in order in one transaction, so they see the same data; it
// is rolled back, so nothing they do is kept.
func (c *Client) Read(statements ...Statement) ([]Outcome, error) {
	return c.send(readPath, statements)
}

func (c *Client) send(path string, statements []Statement) ([]Outcome, error) {
	body, err := encodeRequest(statements)
	if err != nil {
		return nil, err
	}
	if c.named != "" {
		body = append(append(body[:len(body)-1], c.named...), '}')
	}
	status, reply, err := c.post(path, body)
	// Nothing ran: the migrations, then the same request.
	if err == nil && c.named != "" && status == 409 && errorCode(reply) == "migrate-first" {
		if _, err := c.Migrate(); err != nil {
			return nil, err
		}
		status, reply, err = c.post(path, body)
	}
	if err != nil {
		return nil, &Error{Kind: Call, Detail: err.Error(), Statement: -1}
	}
	out, err := decodeReply(status, reply, statements)
	if c.named != "" {
		err = explained(reply, err)
	}
	return out, err
}

func badParam(statement, param int) error {
	return errors.New("db: statement " + strconv.Itoa(statement) + ": parameter " + strconv.Itoa(param+1) + ": unsupported type")
}
