//go:build !wasip1 || tinygo

package wasmkeep

// Storage on the TinyGo bindings
// (internal/gen; `go test` on the host builds them too).

import (
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_storage"
	types "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_types"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/sqlvalue"
)

// Exec runs one statement that returns no rows and returns the number of
// rows it changed. It returns once the write is committed to the local
// database. Parameters (`?`) are nil, a bool (0 or 1), an integer, a
// float, a string or a []byte.
func Exec(sql string, params ...any) (uint64, error) {
	p, err := toValues(params)
	if err != nil {
		return 0, err
	}
	r := wasmkeep_actor_storage.Exec(sql, p)
	if r.IsErr() {
		return 0, sqlError(r.Err())
	}
	return r.Ok(), nil
}

// ExecDurable is [Exec], returning only once the write is durable:
// replicated to the bucket when the node has one, fsynced locally when it
// does not. Inside a transaction it takes only COMMIT (or END), and makes
// the whole transaction durable.
// In a class with gated writes it returns once the write is committed on
// this node: the host holds back what leaves the actor until the bucket has
// the write, and flush is the call that waits for the bucket.
func ExecDurable(sql string, params ...any) (uint64, error) {
	p, err := toValues(params)
	if err != nil {
		return 0, err
	}
	r := wasmkeep_actor_storage.ExecDurable(sql, p)
	if r.IsErr() {
		return 0, sqlError(r.Err())
	}
	return r.Ok(), nil
}

// Query runs one statement and returns its rows.
func Query(sql string, params ...any) (*Rows, error) {
	p, err := toValues(params)
	if err != nil {
		return nil, err
	}
	r := wasmkeep_actor_storage.Query(sql, p)
	if r.IsErr() {
		return nil, sqlError(r.Err())
	}
	return fromRows(r.Ok()), nil
}

// DeleteSelf deletes this actor once the current event ends: its database
// is removed and its pending alarm cleared. The next event to its address
// starts a fresh actor.
func DeleteSelf() { wasmkeep_actor_storage.DeleteSelf() }

// DeleteSelfDurable deletes this actor now, and returns only once the delete
// is durable: recorded in the bucket when the node has one, the files removed
// and fsynced when it does not. The next event to its address starts a fresh
// actor. Later storage calls in the same event are refused with
// "not-allowed". The error is an [*SQLError]: "not-allowed" inside a
// transaction (nothing changed), "internal" when the delete is not known to
// be durable (it may still land; calling it again is safe).
func DeleteSelfDurable() error {
	if r := wasmkeep_actor_storage.DeleteSelfDurable(); r.IsErr() {
		return sqlError(r.Err())
	}
	return nil
}

// Flush returns once every write this actor committed before the call is
// durable (in the bucket when the node has one, else fsynced locally),
// without running a statement. The error is an [*SQLError]: "not-allowed"
// inside a transaction (use ExecDurable("COMMIT")), "internal" when those
// writes are not known to be durable: fail the request. A message starting
// `not durable: still uploading` means that they stay committed here and
// usually become durable soon after.
func Flush() error {
	if r := wasmkeep_actor_storage.Flush(); r.IsErr() {
		return sqlError(r.Err())
	}
	return nil
}

// sqlErrorKinds is the host's sql-error-kind cases, in the WIT's order.
var sqlErrorKinds = [...]string{"syntax", "constraint", "bind", "multiple-statements", "quota-exceeded", "not-allowed", "internal"}

func sqlError(e types.SqlError) error {
	kind := "internal"
	if int(e.Kind) < len(sqlErrorKinds) {
		kind = sqlErrorKinds[e.Kind]
	}
	return &SQLError{Kind: kind, Message: e.Message}
}

func toValues(params []any) ([]types.Value, error) {
	out := make([]types.Value, len(params))
	for i, p := range params {
		v, ok := sqlvalue.Param(p)
		if !ok {
			return nil, paramError(i)
		}
		switch v := v.(type) {
		case int64:
			out[i] = types.MakeValueInteger(v)
		case float64:
			out[i] = types.MakeValueReal(v)
		case string:
			out[i] = types.MakeValueText(v)
		case []byte:
			out[i] = types.MakeValueBlob(v)
		default:
			out[i] = types.MakeValueNull()
		}
	}
	return out, nil
}

func fromRows(r types.Rows) *Rows {
	out := &Rows{Columns: append([]string(nil), r.Columns...)} // nil when empty, as before
	for _, row := range r.Values {
		values := make([]any, len(row))
		for i, v := range row {
			values[i] = fromValue(v)
		}
		out.Values = append(out.Values, values)
	}
	return out
}

func fromValue(v types.Value) any {
	switch v.Tag() {
	case types.Value_Integer:
		return v.Integer()
	case types.Value_Real:
		return v.Real()
	case types.Value_Text:
		return v.Text()
	case types.Value_Blob:
		return append([]byte(nil), v.Blob()...)
	}
	return nil
}
