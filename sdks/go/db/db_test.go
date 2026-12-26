package db

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

const source = "../../../crates/wasmkeep-sdk/src/"

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// lines is a file of vectors without its comments.
func lines(t *testing.T, file string) []string {
	text, err := os.ReadFile(source + file)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for line := range strings.SplitSeq(string(text), "\n") {
		if line != "" && line[0] != '#' {
			out = append(out, line)
		}
	}
	return out
}

func real(bits string) float64 { return math.Float64frombits(must(strconv.ParseUint(bits, 16, 64))) }

func value(s string) any {
	tag, v, _ := strings.Cut(s, ":")
	switch tag {
	case "int":
		return must(strconv.ParseInt(v, 10, 64))
	case "real":
		return real(v)
	case "text":
		return string(must(hex.DecodeString(v)))
	case "blob":
		return must(hex.DecodeString(v))
	}
	return nil
}

func spelled(v any) string {
	switch v := v.(type) {
	case int64:
		return fmt.Sprintf("int:%d", v)
	case float64:
		if math.IsNaN(v) {
			return "real:7ff8000000000000"
		}
		return fmt.Sprintf("real:%016x", math.Float64bits(v))
	case string:
		return fmt.Sprintf("text:%x", v)
	case []byte:
		return fmt.Sprintf("blob:%x", v)
	}
	return "null"
}

func list(s, separator string) []string {
	if s == "" || s == "-" {
		return nil
	}
	return strings.Split(s, separator)
}

func result(out []Outcome, err error) string {
	var e *Error
	if errors.As(err, &e) {
		kind, at := "-", "-"
		if e.SQLKind != "" {
			kind = e.SQLKind
		}
		if e.Statement >= 0 {
			at = strconv.Itoa(e.Statement)
		}
		return fmt.Sprintf("error %s %s %s %s", e.Kind, kind, at, e)
	}
	var all []string
	for _, o := range out {
		if o.Rows == nil {
			all = append(all, fmt.Sprintf("changes %d", o.Changed))
			continue
		}
		var columns []string
		for _, c := range o.Rows.Columns {
			columns = append(columns, hex.EncodeToString([]byte(c)))
		}
		parts := []string{"rows", strings.Join(columns, ",")}
		if columns == nil {
			parts[1] = "-"
		}
		for _, row := range o.Rows.Values {
			var values []string
			for _, v := range row {
				values = append(values, spelled(v))
			}
			parts = append(parts, strings.Join(values, ","))
		}
		all = append(all, strings.Join(parts, " "))
	}
	return strings.Join(all, " ;; ")
}

func TestTheWireIsTheOneOfEverySDK(t *testing.T) {
	vectors := lines(t, "db/wire-vectors.txt")
	if len(vectors) < 170 {
		t.Fatal(len(vectors))
	}
	for _, line := range vectors {
		f := strings.Split(line, "|")
		var got, want string
		if f[0] == "request" {
			var statements []Statement
			for _, s := range list(f[1], " ;; ") {
				p := strings.SplitN(s, " ", 3)
				var params []any
				for _, v := range list(p[1], ",") {
					params = append(params, value(v))
				}
				statements = append(statements, Statement{p[2], params, p[0] == "query"})
			}
			got, want = string(must(encodeRequest(statements))), f[2]
		} else {
			var asked []Statement
			for _, a := range list(f[2], ",") {
				asked = append(asked, Statement{SQL: "x", Rows: a == "query"})
			}
			body := []byte(f[3])
			if h, ok := strings.CutPrefix(f[3], "hex:"); ok {
				body = must(hex.DecodeString(h))
			}
			got, want = result(decodeReply(uint16(must(strconv.Atoi(f[1]))), body, asked)), f[4]
		}
		if got != want {
			t.Errorf("%s\n  got %s", line, got)
		}
	}
}

func TestDigitsReadBackAsTheSameDouble(t *testing.T) {
	for _, line := range lines(t, "real-vectors.txt") {
		f := strings.Split(line, "|")
		if v := real(f[0]); string(appendReal(nil, v)) != f[1] || string(appendReal(nil, -v)) != "-"+f[1] {
			t.Errorf("%s: %s", line, appendReal(nil, v))
		}
	}
}

func TestAParameterOfAnotherTypeIsNotSent(t *testing.T) {
	c := New("db/main", func(string, string, string, [][2]string, []byte) (uint16, []byte, error) {
		t.Error("called")
		return 0, nil, nil
	})
	for _, bad := range []any{struct{}{}, uint64(1 << 63), []string{"a"}} {
		_, err := c.Exec("x", 1, bad)
		if err == nil || err.Error() != "db: statement 0: parameter 2: unsupported type" {
			t.Error(bad, err)
		}
	}
}

func TestCallsGoToTheDatabasesAddress(t *testing.T) {
	answers := []string{
		`{"results":[{"columns":["n","n"],"rows":[[{"integer":"1"},"a"]]}]}`,
		`{"results":[{"changes":2}]}`,
		`{"results":[{"changes":2},{"columns":["n"],"rows":[]}]}`,
		`{"results":[{"columns":["n"],"rows":[]}]}`,
	}
	var calls []string
	c := New("db/main", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		calls = append(calls, fmt.Sprint(address, " ", method, " ", path, " ", headers))
		if len(calls) == 1 && string(body) != `{"statements":[{"sql":"SELECT ?1","params":[{"integer":"1"}],"rows":true}]}` {
			t.Errorf("%s", body)
		}
		return 200, []byte(answers[len(calls)-1]), nil
	})
	rows := must(c.Query("SELECT ?1", 1))
	if rows.Len() != 1 || rows.Int(0, 0) != 1 || rows.String(0, 1) != "a" || rows.Column("n") != 0 {
		t.Error(rows)
	}
	if n := must(c.Exec("DELETE FROM t")); n != 2 {
		t.Error(n)
	}
	none := &Rows{Columns: []string{"n"}, Values: [][]any{}}
	if got := must(c.Batch(ExecStmt("a"), QueryStmt("b"))); !reflect.DeepEqual(got, []Outcome{{Changed: 2}, {Rows: none}}) {
		t.Error(got)
	}
	if got := must(c.Read(QueryStmt("c"))); !reflect.DeepEqual(got, []Outcome{{Rows: none}}) {
		t.Error(got)
	}
	call := func(path string) string {
		return "db/main POST /wasmkeep-db/v1/" + path + " [[content-type application/json]]"
	}
	if want := []string{call("read"), call("write"), call("write"), call("read")}; !reflect.DeepEqual(calls, want) {
		t.Error(calls)
	}
}
