package pg

import (
	"encoding/hex"
	"errors"
	"math"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_postgres"
	connect "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_types"
	wit "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

// lines are a shared vector file's, less its comments.
func lines(t *testing.T, name string) []string {
	t.Helper()
	b, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/pg/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			out = append(out, l)
		}
	}
	return out
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func integer(s string) int64 { return must(strconv.ParseInt(s, 10, 64)) }
func float(s string) float64 { return must(strconv.ParseFloat(s, 64)) }

// wire is a value as the vectors write it: its case, a space, its payload.
func wire(s string) Value {
	name, rest, _ := strings.Cut(s, " ")
	switch name {
	case "null":
		return Value{}
	case "boolean":
		return Value{tag: tagBoolean, b: rest == "true"}
	case "int16":
		return Int16(int16(integer(rest)))
	case "int32":
		return Int32(int32(integer(rest)))
	case "int64":
		return Int64(integer(rest))
	case "float32":
		return Float32(float32(float(rest)))
	case "float64":
		return Float64(float(rest))
	case "text":
		return Value{tag: tagText, s: rest}
	case "bytea":
		return Value{tag: tagBytea, raw: must(hex.DecodeString(rest))}
	case "numeric":
		return Numeric(rest)
	case "uuid":
		return UUID(rest)
	case "json":
		return JSON(rest)
	case "date":
		return Date(rest)
	case "time":
		return Time(rest)
	case "timestamp":
		return Timestamp(rest)
	case "timestamptz":
		return Timestamptz(integer(rest))
	case "other":
		oid, text, _ := strings.Cut(rest, " ")
		return Value{tag: tagOther, oid: uint32(integer(oid)), s: text}
	}
	panic(s)
}

func TestParams(t *testing.T) {
	for _, l := range lines(t, "param-vectors.txt") {
		native, want, _ := strings.Cut(l, "|")
		name, rest, _ := strings.Cut(native, " ")
		var p any
		switch name {
		case "bool":
			p = rest == "true"
		case "int":
			p = int(integer(rest))
		case "big":
			p = integer(rest)
		case "float":
			p = float(rest)
		case "text":
			p = rest
		case "bytes":
			p = must(hex.DecodeString(rest))
		case "none":
		default:
			p = wire(native)
		}
		got := must(toValue(p))
		if !reflect.DeepEqual(got, wire(want)) {
			t.Errorf("%s: %+v", l, got)
		}
		// To the host's value and back, nothing changes.
		if back := fromHost(hostValue(got)); !reflect.DeepEqual(back, got) {
			t.Errorf("%s: %+v from the host", l, back)
		}
	}
	if v := must(toValue(time.UnixMicro(1763125500123456))); v.tag != tagTimestamptz || v.i != 1763125500123456 {
		t.Errorf("a time: %+v", v)
	}
	for _, bad := range []any{struct{}{}, uint64(math.MaxUint64)} {
		if _, err := toValue(bad); err == nil {
			t.Errorf("%v is a parameter", bad)
		}
	}
}

func TestValues(t *testing.T) {
	for _, l := range lines(t, "value-vectors.txt") {
		p := strings.SplitN(l, "|", 3)
		got := fromHost(hostValue(wire(p[0]))).read()
		var want any
		switch p[1] {
		case "bool":
			want = p[2] == "true"
		case "int":
			want = integer(p[2])
		case "float":
			want = float(p[2])
			if math.IsNaN(want.(float64)) && math.IsNaN(got.(float64)) {
				continue
			}
		case "text":
			want = p[2]
		case "bytes":
			want = must(hex.DecodeString(p[2]))
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %#v", l, got)
		}
	}
}

func TestRows(t *testing.T) {
	for _, l := range lines(t, "rows-vectors.txt") {
		p := strings.Split(l, "|")
		var raw host.Rows
		for _, c := range strings.Split(p[0], ",") {
			name, oid, _ := strings.Cut(c, ":")
			raw.Columns = append(raw.Columns, host.Column{Name: name, TypeOid: uint32(integer(oid))})
		}
		for _, r := range strings.Split(p[1], "/") {
			var row []host.Value
			for _, v := range strings.Split(r, ";") {
				row = append(row, hostValue(wire(v)))
			}
			raw.Values = append(raw.Values, row)
		}
		got, ok := fromRows(raw).Get(int(integer(p[2])), p[3])
		if ok != (p[4] != "-") || ok && !reflect.DeepEqual(got, wire(p[4]).read()) {
			t.Errorf("%s: %#v %t", l, got, ok)
		}
	}
}

func TestErrors(t *testing.T) {
	calls := map[string]call{"query": callQuery, "exec": callExec, "batch": callBatch, "transaction": callTransaction}
	for _, l := range lines(t, "error-vectors.txt") {
		p := strings.Split(l, "|")
		var raw host.Error
		switch p[1] {
		case "sql":
			s := host.SqlError{Sqlstate: p[3], Message: p[2], Detail: wit.None[string](), Statement: wit.None[uint32]()}
			if p[4] != "-" {
				s.Statement = wit.Some[uint32](uint32(integer(p[4])))
			}
			if p[5] != "-" {
				s.Detail = wit.Some[string](p[5])
			}
			raw = host.MakeErrorSql(s)
		case "not-allowed":
			raw = host.MakeErrorConnect(connect.MakeConnectErrorNotAllowed(p[2]))
		case "unavailable":
			raw = host.MakeErrorConnect(connect.MakeConnectErrorUnavailable(p[2]))
		case "timeout":
			raw = host.MakeErrorConnect(connect.MakeConnectErrorTimeout())
		case "unknown-outcome":
			raw = host.MakeErrorConnect(connect.MakeConnectErrorUnknownOutcome(p[2]))
		case "too-large":
			raw = host.MakeErrorConnect(connect.MakeConnectErrorTooLarge())
		default:
			t.Fatal(l)
		}
		var e *Error
		if !errors.As(hostError(raw, calls[p[0]]), &e) {
			t.Fatal(l)
		}
		state := e.SQLState
		if state == "" {
			state = "-"
		}
		if string(e.Kind) != p[6] || e.UnknownOutcome != (p[7] == "yes") || e.SafeToRetry() != (p[8] == "yes") ||
			e.Error() != p[9] || state != p[3] {
			t.Errorf("%s: %+v: %s", l, e, e)
		}
	}
}

func TestOptions(t *testing.T) {
	for timeout, want := range map[time.Duration]uint32{0: 0, 1: 1, 250 * time.Millisecond: 250, -1: 0} {
		if got := (Options{Timeout: timeout}).ms(); got != want {
			t.Errorf("%v: %d", timeout, got)
		}
	}
}
