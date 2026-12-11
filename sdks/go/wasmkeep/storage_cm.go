//go:build !wasip1 || tinygo

package wasmkeep

// Storage on the bindings wit-bindgen-go generates (internal/gen).

import (
	"go.bytecodealliance.org/cm"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasmkeep/actor/storage"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/wasmkeep/actor/types"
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
	r := storage.Exec(sql, p)
	if e := r.Err(); e != nil {
		return 0, sqlError(e)
	}
	return *r.OK(), nil
}

// ExecDurable is [Exec], returning only once the write is durable:
// replicated to the bucket when the node has one, fsynced locally when it
// does not. Inside a transaction it takes only COMMIT (or END), and makes
// the whole transaction durable.
func ExecDurable(sql string, params ...any) (uint64, error) {
	p, err := toValues(params)
	if err != nil {
		return 0, err
	}
	r := storage.ExecDurable(sql, p)
	if e := r.Err(); e != nil {
		return 0, sqlError(e)
	}
	return *r.OK(), nil
}

// Query runs one statement and returns its rows.
func Query(sql string, params ...any) (*Rows, error) {
	p, err := toValues(params)
	if err != nil {
		return nil, err
	}
	r := storage.Query(sql, p)
	if e := r.Err(); e != nil {
		return nil, sqlError(e)
	}
	return fromRows(r.OK()), nil
}

// DeleteSelf deletes this actor once the current event ends: its database
// is removed and its pending alarm cleared. The next event to its address
// starts a fresh actor.
func DeleteSelf() { storage.DeleteSelf() }

func sqlError(e *types.SQLError) error {
	return &SQLError{Kind: e.Kind.String(), Message: e.Message}
}

func toValues(params []any) (cm.List[types.Value], error) {
	if len(params) == 0 {
		return cm.List[types.Value]{}, nil
	}
	out := make([]types.Value, len(params))
	for i, p := range params {
		v, ok := toValue(p)
		if !ok {
			return cm.List[types.Value]{}, paramError(i)
		}
		out[i] = v
	}
	return cm.ToList(out), nil
}

func toValue(p any) (types.Value, bool) {
	v, ok := param(p)
	if !ok {
		return types.Value{}, false
	}
	switch v := v.(type) {
	case int64:
		return types.ValueInteger(v), true
	case float64:
		return types.ValueReal(v), true
	case string:
		return types.ValueText(v), true
	case []byte:
		return types.ValueBlob(cm.ToList(v)), true
	}
	return types.ValueNull(), true
}

func fromRows(r *types.Rows) *Rows {
	out := &Rows{Columns: append([]string(nil), r.Columns.Slice()...)}
	for _, row := range r.Values.Slice() {
		values := make([]any, row.Len())
		for i, v := range row.Slice() {
			values[i] = fromValue(v)
		}
		out.Values = append(out.Values, values)
	}
	return out
}

func fromValue(v types.Value) any {
	if n := v.Integer(); n != nil {
		return *n
	}
	if f := v.Real(); f != nil {
		return *f
	}
	if s := v.Text(); s != nil {
		return *s
	}
	if b := v.Blob(); b != nil {
		return append([]byte(nil), b.Slice()...)
	}
	return nil
}
