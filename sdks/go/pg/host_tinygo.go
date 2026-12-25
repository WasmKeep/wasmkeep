//go:build !wasip1 || tinygo

package pg

// PostgreSQL on the TinyGo bindings (internal/gen; `go test` on the host builds
// them too). host_std.go is this file with other imports.

import (
	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_postgres"
	hosttx "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_postgres_transactions"
	connect "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_types"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

type hostTransaction = hosttx.Transaction

func hostError(e host.Error, c call) error {
	if e.Tag() == host.Error_Sql {
		s := e.Sql()
		out := &Error{Kind: SQL, Detail: s.Message, SQLState: s.Sqlstate, Statement: -1, SQLDetail: s.Detail.SomeOr("")}
		if s.Statement.IsSome() {
			out.Statement = int(s.Statement.Some())
		}
		return out
	}
	switch ce := e.Connect(); ce.Tag() {
	case connect.ConnectError_NotAllowed:
		return connectError(NotAllowed, ce.NotAllowed(), c)
	case connect.ConnectError_Unavailable:
		return connectError(Unavailable, ce.Unavailable(), c)
	case connect.ConnectError_Timeout:
		return connectError(Timeout, "", c)
	case connect.ConnectError_TooLarge:
		return connectError(TooLarge, "", c)
	default:
		return connectError(UnknownOutcome, ce.UnknownOutcome(), c)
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
	case tagBoolean:
		return host.MakeValueBoolean(v.b)
	case tagInt16:
		return host.MakeValueInt16(int16(v.i))
	case tagInt32:
		return host.MakeValueInt32(int32(v.i))
	case tagInt64:
		return host.MakeValueInt64(v.i)
	case tagFloat32:
		return host.MakeValueFloat32(float32(v.f))
	case tagFloat64:
		return host.MakeValueFloat64(v.f)
	case tagText:
		return host.MakeValueText(v.s)
	case tagBytea:
		return host.MakeValueBytea(v.raw)
	case tagNumeric:
		return host.MakeValueNumeric(v.s)
	case tagUUID:
		return host.MakeValueUuid(v.s)
	case tagJSON:
		return host.MakeValueJson(v.s)
	case tagDate:
		return host.MakeValueDate(v.s)
	case tagTime:
		return host.MakeValueTime(v.s)
	case tagTimestamp:
		return host.MakeValueTimestamp(v.s)
	case tagTimestamptz:
		return host.MakeValueTimestamptz(v.i)
	case tagOther:
		return host.MakeValueOther(wit.Tuple2[uint32, string]{F0: v.oid, F1: v.s})
	}
	return host.MakeValueNull()
}

func fromHost(v host.Value) Value {
	t := tag(v.Tag())
	switch t {
	case tagBoolean:
		return Value{tag: t, b: v.Boolean()}
	case tagInt16:
		return Value{tag: t, i: int64(v.Int16())}
	case tagInt32:
		return Value{tag: t, i: int64(v.Int32())}
	case tagInt64:
		return Value{tag: t, i: v.Int64()}
	case tagFloat32:
		return Value{tag: t, f: float64(v.Float32())}
	case tagFloat64:
		return Value{tag: t, f: v.Float64()}
	case tagText:
		return Value{tag: t, s: v.Text()}
	case tagBytea:
		return Value{tag: t, raw: append([]byte{}, v.Bytea()...)}
	case tagNumeric:
		return Value{tag: t, s: v.Numeric()}
	case tagUUID:
		return Value{tag: t, s: v.Uuid()}
	case tagJSON:
		return Value{tag: t, s: v.Json()}
	case tagDate:
		return Value{tag: t, s: v.Date()}
	case tagTime:
		return Value{tag: t, s: v.Time()}
	case tagTimestamp:
		return Value{tag: t, s: v.Timestamp()}
	case tagTimestamptz:
		return Value{tag: t, i: v.Timestamptz()}
	case tagOther:
		o := v.Other()
		return Value{tag: t, oid: o.F0, s: o.F1}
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
		out.Columns = append(out.Columns, Column{Name: c.Name, TypeOID: c.TypeOid})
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

func hostQuery(ms uint32, binding, sql string, values []Value) (*Rows, error) {
	r := host.Query(binding, sql, hostValues(values), hostOptions(ms))
	if r.IsErr() {
		return nil, hostError(r.Err(), callQuery)
	}
	return fromRows(r.Ok()), nil
}

func hostExec(ms uint32, binding, sql string, values []Value) (uint64, error) {
	r := host.Exec(binding, sql, hostValues(values), hostOptions(ms))
	if r.IsErr() {
		return 0, hostError(r.Err(), callExec)
	}
	return r.Ok(), nil
}

func hostBatch(ms uint32, binding string, statements []statement) ([]Outcome, error) {
	wire := make([]host.Statement, 0, len(statements))
	for _, s := range statements {
		wire = append(wire, host.Statement{Sql: s.sql, Params: hostValues(s.params), Rows: s.rows})
	}
	r := host.Batch(binding, wire, hostOptions(ms))
	if r.IsErr() {
		return nil, hostError(r.Err(), callBatch)
	}
	out := make([]Outcome, 0, len(statements))
	for _, o := range r.Ok() {
		if o.Tag() == host.Outcome_Rows {
			out = append(out, Outcome{Rows: fromRows(o.Rows())})
		} else {
			out = append(out, Outcome{Changed: o.Changed()})
		}
	}
	return out, nil
}

func hostBegin(ms uint32, binding string) (*hostTransaction, error) {
	r := hosttx.Begin(binding, hostOptions(ms))
	if r.IsErr() {
		return nil, hostError(r.Err(), callTransaction)
	}
	return r.Ok(), nil
}

func hostTxQuery(tx *hostTransaction, ms uint32, sql string, values []Value) (*Rows, error) {
	r := tx.Query(sql, hostValues(values), hostOptions(ms))
	if r.IsErr() {
		return nil, hostError(r.Err(), callTransaction)
	}
	return fromRows(r.Ok()), nil
}

func hostTxExec(tx *hostTransaction, ms uint32, sql string, values []Value) (uint64, error) {
	r := tx.Exec(sql, hostValues(values), hostOptions(ms))
	if r.IsErr() {
		return 0, hostError(r.Err(), callTransaction)
	}
	return r.Ok(), nil
}

func hostCommit(tx *hostTransaction) error {
	if r := tx.Commit(); r.IsErr() {
		return hostError(r.Err(), callTransaction)
	}
	return nil
}

func hostRollback(tx *hostTransaction) error {
	if r := tx.Rollback(); r.IsErr() {
		return hostError(r.Err(), callTransaction)
	}
	return nil
}
