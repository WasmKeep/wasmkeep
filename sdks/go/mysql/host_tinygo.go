//go:build !wasip1 || tinygo

package mysql

// MySQL on the TinyGo bindings (internal/gen; `go test` on the host builds
// them too). host_std.go is this file with other imports.

import (
	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_mysql"
	connect "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_types"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

func hostError(e host.Error, single bool) error {
	if e.Tag() == host.Error_Sql {
		s := e.Sql()
		out := &Error{Kind: SQL, Detail: s.Message, Code: s.Code, SQLState: s.Sqlstate, Statement: -1}
		if s.Statement.IsSome() {
			out.Statement = int(s.Statement.Some())
		}
		return out
	}
	switch ce := e.Connect(); ce.Tag() {
	case connect.ConnectError_NotAllowed:
		return connectError(NotAllowed, ce.NotAllowed(), single)
	case connect.ConnectError_Unavailable:
		return connectError(Unavailable, ce.Unavailable(), single)
	case connect.ConnectError_Timeout:
		return connectError(Timeout, "", single)
	case connect.ConnectError_TooLarge:
		return connectError(TooLarge, "", single)
	default:
		return connectError(UnknownOutcome, ce.UnknownOutcome(), single)
	}
}

func hostOptions(ms uint32) host.Options {
	if ms == 0 {
		return host.Options{TimeoutMs: wit.None[uint32]()}
	}
	return host.Options{TimeoutMs: wit.Some[uint32](ms)}
}

func hostValue(v Value) host.Value {
	switch v.tag {
	case tagInt64:
		return host.MakeValueInt64(v.i)
	case tagUint64:
		return host.MakeValueUint64(v.u)
	case tagFloat32:
		return host.MakeValueFloat32(float32(v.f))
	case tagFloat64:
		return host.MakeValueFloat64(v.f)
	case tagDecimal:
		return host.MakeValueDecimal(v.s)
	case tagText:
		return host.MakeValueText(v.s)
	case tagBytes:
		return host.MakeValueBytes(v.raw)
	case tagJSON:
		return host.MakeValueJson(v.s)
	case tagDate:
		return host.MakeValueDate(v.s)
	case tagTime:
		return host.MakeValueTime(v.s)
	case tagDatetime:
		return host.MakeValueDatetime(v.s)
	}
	return host.MakeValueNull()
}

func fromHost(v host.Value) Value {
	t := tag(v.Tag())
	switch t {
	case tagInt64:
		return Value{tag: t, i: v.Int64()}
	case tagUint64:
		return Value{tag: t, u: v.Uint64()}
	case tagFloat32:
		return Value{tag: t, f: float64(v.Float32())}
	case tagFloat64:
		return Value{tag: t, f: v.Float64()}
	case tagDecimal:
		return Value{tag: t, s: v.Decimal()}
	case tagText:
		return Value{tag: t, s: v.Text()}
	case tagBytes:
		return Value{tag: t, raw: append([]byte{}, v.Bytes()...)}
	case tagJSON:
		return Value{tag: t, s: v.Json()}
	case tagDate:
		return Value{tag: t, s: v.Date()}
	case tagTime:
		return Value{tag: t, s: v.Time()}
	case tagDatetime:
		return Value{tag: t, s: v.Datetime()}
	}
	return Value{}
}

func hostValues(values []Value) []host.Value {
	out := make([]host.Value, 0, len(values))
	for _, v := range values {
		out = append(out, hostValue(v))
	}
	return out
}

func fromRows(r host.Rows) *Rows {
	out := &Rows{Columns: make([]Column, 0, len(r.Columns)), Values: make([][]any, 0, len(r.Values))}
	for _, c := range r.Columns {
		out.Columns = append(out.Columns, Column{Name: c.Name, TypeCode: c.TypeCode, Flags: c.Flags})
	}
	for _, row := range r.Values {
		values := make([]any, 0, len(row))
		for _, v := range row {
			values = append(values, fromHost(v).read())
		}
		out.Values = append(out.Values, values)
	}
	return out
}

func fromChanged(c host.Changed) Changed {
	return Changed{Rows: c.Rows, LastInsertID: c.LastInsertId.SomeOr(0), HasInsertID: c.LastInsertId.IsSome()}
}

func hostQuery(ms uint32, binding, sql string, values []Value) (*Rows, error) {
	r := host.Query(binding, sql, hostValues(values), hostOptions(ms))
	if r.IsErr() {
		return nil, hostError(r.Err(), true)
	}
	return fromRows(r.Ok()), nil
}

func hostExec(ms uint32, binding, sql string, values []Value) (Changed, error) {
	r := host.Exec(binding, sql, hostValues(values), hostOptions(ms))
	if r.IsErr() {
		return Changed{}, hostError(r.Err(), true)
	}
	return fromChanged(r.Ok()), nil
}

func hostBatch(ms uint32, binding string, statements []statement) ([]Outcome, error) {
	wire := make([]host.Statement, 0, len(statements))
	for _, s := range statements {
		wire = append(wire, host.Statement{Sql: s.sql, Params: hostValues(s.params), Rows: s.rows})
	}
	r := host.Batch(binding, wire, hostOptions(ms))
	if r.IsErr() {
		return nil, hostError(r.Err(), false)
	}
	out := make([]Outcome, 0, len(statements))
	for _, o := range r.Ok() {
		if o.Tag() == host.Outcome_Rows {
			out = append(out, Outcome{Rows: fromRows(o.Rows())})
		} else {
			out = append(out, Outcome{Changed: fromChanged(o.Changed())})
		}
	}
	return out, nil
}
