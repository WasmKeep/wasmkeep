//go:build !wasip1 || tinygo

package wasmkeep

// Host tests of what runs without the host: value conversion, rows,
// requests, responses and URL splitting, with the TinyGo bindings' types. The host calls themselves are
// covered by the black-box tests in crates/wasmkeep-server/tests
// (languages, chat, jobs_langs, workflows_langs, fetch_langs).

import (
	"bytes"
	"errors"
	"testing"

	httptypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasi_http_types"
	types "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_actor_types"
	witTypes "github.com/wasmkeep/wasmkeep/sdks/go/internal/wit/types"
)

func TestParams(t *testing.T) {
	p, err := toValues([]any{nil, true, false, 7, int8(-3), uint32(9), uint64(1 << 62), 1.5, float32(2), "hi", []byte{1, 2}})
	if err != nil {
		t.Fatal(err)
	}
	got := p
	if got[0].Tag() != types.Value_Null {
		t.Error("nil is NULL")
	}
	ints := map[int]int64{1: 1, 2: 0, 3: 7, 4: -3, 5: 9, 6: 1 << 62}
	for i, want := range ints {
		if got[i].Tag() != types.Value_Integer || got[i].Integer() != want {
			t.Errorf("param %d: got %v, want %d", i, got[i], want)
		}
	}
	if got[7].Tag() != types.Value_Real || got[7].Real() != 1.5 {
		t.Error("float64")
	}
	if got[8].Tag() != types.Value_Real || got[8].Real() != 2 {
		t.Error("float32")
	}
	if got[9].Tag() != types.Value_Text || got[9].Text() != "hi" {
		t.Error("string")
	}
	if got[10].Tag() != types.Value_Blob || !bytes.Equal(got[10].Blob(), []byte{1, 2}) {
		t.Error("blob")
	}
}

func TestParamsRefused(t *testing.T) {
	for _, p := range []any{uint64(1 << 63), struct{}{}, []int{1}} {
		_, err := toValues([]any{"ok", p})
		var e *SQLError
		if !errors.As(err, &e) || e.Kind != "bind" || e.Message != "parameter 2: unsupported type" {
			t.Errorf("%T: got %v", p, err)
		}
	}
}

func TestRows(t *testing.T) {
	r := fromRows(types.Rows{})
	if r.Len() != 0 || r.Get(0, 0) != nil || r.Int(0, 0) != 0 {
		t.Error("empty rows")
	}
	r = &Rows{
		Columns: []string{"n", "f", "s", "b", "z"},
		Values:  [][]any{{int64(42), 2.5, "17", []byte("raw"), nil}},
	}
	if r.Column("s") != 2 || r.Column("missing") != -1 {
		t.Error("Column")
	}
	if r.Int(0, 0) != 42 || r.Int(0, 1) != 2 || r.Int(0, 2) != 0 || r.Int(0, 3) != 0 {
		t.Error("Int")
	}
	if r.Float(0, 0) != 42 || r.Float(0, 1) != 2.5 || r.Float(0, 2) != 0 {
		t.Error("Float")
	}
	if r.String(0, 0) != "42" || r.String(0, 1) != "2.5" || r.String(0, 3) != "raw" || r.String(0, 4) != "" {
		t.Error("String")
	}
	if string(r.Bytes(0, 2)) != "17" || string(r.Bytes(0, 3)) != "raw" || r.Bytes(0, 0) != nil {
		t.Error("Bytes")
	}
	if !r.IsNull(0, 4) || r.IsNull(0, 0) || !r.IsNull(1, 0) || !r.IsNull(0, 9) {
		t.Error("IsNull")
	}
}

func TestValuesBack(t *testing.T) {
	cases := []struct {
		v    types.Value
		want any
	}{
		{types.MakeValueNull(), nil},
		{types.MakeValueInteger(-5), int64(-5)},
		{types.MakeValueReal(0.25), 0.25},
		{types.MakeValueText("t"), "t"},
	}
	for _, c := range cases {
		if got := fromValue(c.v); got != c.want {
			t.Errorf("got %#v, want %#v", got, c.want)
		}
	}
}

func TestRequest(t *testing.T) {
	r := NewRequest("POST", "/a?b=1", [][2]string{{"content-type", "text/plain"}, {"x-two", "1"}, {"x-two", "2"}}, []byte("body"))
	if r.Header("Content-Type") != "text/plain" || r.Header("x-two") != "1" || r.Header("nope") != "" {
		t.Error("Header")
	}
	if _, ok := r.LookupHeader("NOPE"); ok {
		t.Error("LookupHeader")
	}
	if r.Text() != "body" {
		t.Error("Text")
	}
	if b, err := r.ReadBody(); err != nil || string(b) != "body" {
		t.Error("ReadBody")
	}
}

// brokenBody is a request body that broke off after a part of it.
type brokenBody struct{}

func (brokenBody) read(int) ([]byte, error) { return []byte("partial"), errIncomplete }
func (brokenBody) release()                 {}

func TestBrokenBodyIsNeverPartial(t *testing.T) {
	r := &Request{Method: "POST", Path: "/", src: brokenBody{}}
	if b, err := r.ReadBody(); b != nil || !errors.Is(err, errIncomplete) {
		t.Fatalf("ReadBody = %q, %v; want nil and the error", b, err)
	}
	for name, read := range map[string]func(){"Body": func() { r.Body() }, "Text": func() { _ = r.Text() }} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s returned on a broken body; want a panic", name)
				}
			}()
			read()
		}()
	}
}

func TestBodyCompletion(t *testing.T) {
	type inner = witTypes.Result[witTypes.Option[*httptypes.Fields], httptypes.ErrorCode]
	type outer = witTypes.Result[inner, witTypes.Unit]
	if _, err := bodyCompletion(witTypes.Some(witTypes.Ok[inner, witTypes.Unit](witTypes.Ok[witTypes.Option[*httptypes.Fields], httptypes.ErrorCode](witTypes.None[*httptypes.Fields]())))); err != nil {
		t.Errorf("no trailers, no error: %v", err)
	}
	trailers := &httptypes.Fields{}
	got, err := bodyCompletion(witTypes.Some(witTypes.Ok[inner, witTypes.Unit](witTypes.Ok[witTypes.Option[*httptypes.Fields], httptypes.ErrorCode](witTypes.Some(trailers)))))
	if err != nil || got != trailers {
		t.Errorf("trailers received: %v, %v", got, err)
	}
	for name, c := range map[string]bodyTrailers{
		"failed":        witTypes.Some(witTypes.Ok[inner, witTypes.Unit](witTypes.Err[witTypes.Option[*httptypes.Fields]](httptypes.MakeErrorCodeHttpProtocolError()))),
		"already taken": witTypes.Some(witTypes.Err[inner](witTypes.Unit{})),
		"never came":    witTypes.None[outer](),
	} {
		if got, err := bodyCompletion(c); got != nil || !errors.Is(err, errIncomplete) {
			t.Errorf("%s: %v, %v; want the incomplete-body error", name, got, err)
		}
	}
}

func TestResponses(t *testing.T) {
	r := Text(201, "made\n").WithHeader("etag", "3")
	if r.Status != 201 || string(r.Body) != "made\n" || len(r.Headers) != 1 || r.Headers[0] != [2]string{"etag", "3"} {
		t.Errorf("Text: %+v", r)
	}
	j := JSON(200, `{"a":1}`)
	if j.Headers[0] != [2]string{"content-type", "application/json"} {
		t.Errorf("JSON: %+v", j)
	}
	b := Bytes(200, "application/octet-stream", []byte{0})
	if b.Headers[0][1] != "application/octet-stream" || len(b.Body) != 1 {
		t.Errorf("Bytes: %+v", b)
	}
}

func TestParseURL(t *testing.T) {
	ok := []struct{ url, authority, path string }{
		{"http://example.com", "example.com", "/"},
		{"https://example.com:8443/a/b?c=d", "example.com:8443", "/a/b?c=d"},
		{"http://h?q=1", "h", "/?q=1"},
	}
	for _, c := range ok {
		got, err := parseURL(c.url)
		if err != nil || got.authority != c.authority || got.path != c.path || got.https != (c.url[4] == 's') {
			t.Errorf("%s: got %+v, %v", c.url, got, err)
		}
	}
	bad := map[string]string{
		"example.com":         "example.com: no scheme",
		"ftp://example.com/":  "ftp://example.com/: unsupported scheme ftp",
		"http:///nothing":     "http:///nothing: no host",
		"https://?only=query": "https://?only=query: no host",
	}
	for url, want := range bad {
		if _, err := parseURL(url); err == nil || err.Error() != want {
			t.Errorf("%s: got %v, want %q", url, err, want)
		}
	}
}

func TestEqualFold(t *testing.T) {
	if !equalFold("Content-Type", "content-type") || equalFold("a", "ab") || equalFold("a-b", "a_b") {
		t.Error("equalFold")
	}
}
