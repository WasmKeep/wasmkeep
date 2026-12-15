package aggregate

import (
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/call"
	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// The shared vectors, the specification of every SDK
// (conformance/patterns/README.md).
func vectors(t *testing.T, name string) []string {
	t.Helper()
	b, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/aggregate/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			out = append(out, l)
		}
	}
	if len(out) == 0 {
		t.Fatal("no vectors in " + name)
	}
	return out
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func kindName(err error) string {
	if err == nil {
		return "ok"
	}
	var e *Error
	if !errors.As(err, &e) {
		return "?" + err.Error()
	}
	return map[Kind]string{Invalid: "invalid", Forbidden: "forbidden", Conflict: "conflict", Full: "full", Call: "call"}[e.Kind]
}

// The answer (or failure) an outcome of client-vectors.txt describes.
func answerOf(t *testing.T, address, o string) (call.Answer, error) {
	t.Helper()
	if s, ok := strings.CutPrefix(o, "status:"); ok {
		a := call.Answer{Body: []byte("x")}
		// `+<value>`: an `x-wasmkeep-outcome` header, its name in lower then
		// mixed case, alternately.
		values := strings.Split(s, "+")
		s = values[0]
		for i, v := range values[1:] {
			name := "x-wasmkeep-outcome"
			if i%2 == 1 {
				name = "X-WasmKeep-Outcome"
			}
			a.Headers = append(a.Headers, [2]string{name, v})
		}
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatal(err)
		}
		a.Status = uint16(n)
		if n == 200 || n == 204 {
			a.Body = nil
		}
		return a, nil
	}
	c := strings.Split(strings.TrimPrefix(o, "call:"), ":")
	detail := ""
	if len(c) > 1 {
		detail = c[1]
	}
	return call.Answer{}, call.Failure(address, c[0], detail)
}

func TestClientVectorsErrorsAndTheOneRetry(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "client-vectors.txt") {
		f := strings.Split(line, "|")
		if f[0] != "error" {
			continue
		}
		seen++
		// The outcome alone, for every call.
		a, err := answerOf(t, "leaf/t.0", f[1])
		_, e, next := outcome("leaf/t.0", a, err)
		if kindName(e) != f[2] || next != (f[3] == "next") {
			t.Errorf("%s: kind %s next %v", line, kindName(e), next)
		}
		// An add through two leaves: the second answers 200, or 503 (its
		// failure is the add's, and there is no third attempt).
		for _, second := range []string{"status:200", "status:503"} {
			var calls []string
			c := New("t", func(address, method, path string, headers [][2]string, body []byte) (call.Answer, error) {
				calls = append(calls, address+" "+path)
				if len(calls) == 1 {
					return answerOf(t, address, f[1])
				}
				return answerOf(t, address, second)
			}).Route(Leaves(2))
			// "a" picks leaf 1 of 2 (shape-vectors.txt); the next is leaf 0.
			err := c.AddDurable("a", []Amount{{"total", 1}})
			want := f[2]
			if f[3] == "next" {
				if len(calls) != 2 || calls[1] != "leaf/t.0 /wasmkeep-aggregate/v1/add-durable" {
					t.Fatalf("%s: calls %v", line, calls)
				}
				want = map[string]string{"status:200": "ok", "status:503": "full"}[second]
			} else if len(calls) != 1 {
				t.Fatalf("%s: retried: %v", line, calls)
			}
			if calls[0] != "leaf/t.1 /wasmkeep-aggregate/v1/add-durable" {
				t.Fatalf("%s: first %v", line, calls)
			}
			if kindName(err) != want {
				t.Errorf("%s then %s: %v", line, second, err)
			}
		}
	}
	if seen < 10 {
		t.Fatal("too few error vectors")
	}
}

// A map of the leaves of tree t from "lo:leaf;..." (lo in hex).
func leafMap(t *testing.T, s string) directory.Map {
	t.Helper()
	m := directory.Map{Version: 1}
	for _, e := range strings.Split(s, ";") {
		lo, leaf, _ := strings.Cut(e, ":")
		v, err := strconv.ParseUint(lo, 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		if n := len(m.Entries); n > 0 {
			m.Entries[n-1].Hi = v
		}
		m.Entries = append(m.Entries, directory.Entry{Lo: v, Target: "leaf/t." + leaf, Version: 1})
	}
	m.Entries[len(m.Entries)-1].Unbounded = true
	return m
}

func TestClientVectorsTheNextLeaf(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "client-vectors.txt") {
		f := strings.Split(line, "|")
		if f[0] != "next" {
			continue
		}
		seen++
		p, err := strconv.ParseUint(f[2], 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		var routes []*Client
		if n, ok := strings.CutPrefix(f[1], "leaves:"); ok {
			k, _ := strconv.Atoi(n)
			routes = append(routes, New("t", nil).Route(Leaves(k)))
		} else {
			m := leafMap(t, strings.TrimPrefix(f[1], "map:"))
			routes = append(routes, New("t", nil).Route(Snapshot(m)))
			// The route Directory reads the same map from the directory.
			routes = append(routes, New("t", func(address, method, path string, headers [][2]string, body []byte) (call.Answer, error) {
				if address != "directory/agg:t" || path != "/wasmkeep-directory/v1/lookup" {
					t.Fatalf("%s %s", address, path)
				}
				q, _ := wire.NewReader(body).U64()
				e, _ := m.Lookup(q)
				b := directory.EncodeMap(directory.Map{Version: 1, Entries: []directory.Entry{e}})
				return call.Answer{Status: 200, Body: append(b[:8:8], b[16:]...)}, nil
			}).Route(Directory()))
		}
		for _, c := range routes {
			first, nextPoint, err := c.leafAt(p)
			if err != nil || first != "leaf/t."+f[3] {
				t.Fatalf("%s: first %s %v", line, first, err)
			}
			got := c.nextLeaf(p, first, nextPoint)
			want := ""
			if f[4] != "-" {
				want = "leaf/t." + f[4]
			}
			if got != want {
				t.Errorf("%s: next %q, want %q", line, got, want)
			}
		}
	}
	if seen == 0 {
		t.Fatal("no next vectors")
	}
}

func TestShapeVectorsTheLeafARoutePicks(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "shape-vectors.txt") {
		f := strings.Split(line, "|")
		if f[0] != "route" {
			continue // the tree's shape is the nodes'
		}
		seen++
		n, _ := strconv.Atoi(f[2])
		want, _ := strconv.Atoi(f[3])
		got, err := LeafFor(directory.Point(string(unhex(t, f[1]))), n)
		if err != nil || got != want {
			t.Errorf("%s: %d %v", line, got, err)
		}
	}
	if seen == 0 {
		t.Fatal("no route vectors")
	}
}

// What this SDK's decoder of a reply reads, as wire-vectors.txt writes it.
func decoded(message string, body []byte) string {
	if n, ok := strings.CutPrefix(message, "read-reply:"); ok {
		k, _ := strconv.Atoi(n)
		ts, err := DecodeReadReply(body, k)
		if err != nil {
			return "invalid"
		}
		var out []string
		for _, t := range ts {
			if t == nil {
				out = append(out, "-")
			} else {
				out = append(out, strconv.FormatUint(t.Count, 10)+","+strconv.FormatInt(t.Sum, 10))
			}
		}
		return strings.Join(out, ";")
	}
	if n, ok := strings.CutPrefix(message, "list-reply:"); ok {
		k, _ := strconv.Atoi(n)
		p, err := DecodeListReply(body, k)
		if err != nil {
			return "invalid"
		}
		out := []string{map[bool]string{true: "1", false: "0"}[p.More]}
		for i, s := range p.Series {
			out = append(out, s+","+strconv.FormatUint(p.Totals[i].Count, 10)+","+strconv.FormatInt(p.Totals[i].Sum, 10))
		}
		return strings.Join(out, ";")
	}
	s, err := DecodeStats(body)
	if err != nil {
		return "invalid"
	}
	var out []string
	for _, v := range []uint64{s.Children, s.BatchesApplied, s.RepeatsSkipped, s.Gaps, s.BatchesMissed, s.Saturations, s.Unconfirmed, s.Series, s.Wanted, s.Reached} {
		out = append(out, strconv.FormatUint(v, 10))
	}
	return strings.Join(out, ",")
}

// The bytes this client writes for a request, from what the vector says
// it decodes to.
func encoded(t *testing.T, message, value string) []byte {
	t.Helper()
	w := new(wire.Writer)
	switch message {
	case "add":
		var amounts []Amount
		for _, a := range strings.Split(value, ";") {
			s, n, _ := strings.Cut(a, "=")
			v, _ := strconv.ParseInt(n, 10, 64)
			amounts = append(amounts, Amount{s, v})
		}
		return EncodeAdd(amounts)
	case "setup":
		n, _ := strconv.ParseUint(value, 10, 64)
		return w.U64(n).Finish()
	case "read":
		names := strings.Split(value, ";")
		w.U64(uint64(len(names)))
		for _, s := range names {
			w.Bytes([]byte(s))
		}
		return w.Finish()
	case "list":
		f := strings.Split(value, ",")
		n, _ := strconv.ParseUint(f[2], 10, 64)
		return w.Bytes([]byte(f[0])).Bytes([]byte(f[1])).U64(n).Finish()
	case "stats":
		return w.Finish()
	}
	return nil
}

func TestWireVectors(t *testing.T) {
	firsts := map[string]bool{}
	var replies, requests int
	for _, line := range vectors(t, "wire-vectors.txt") {
		f := strings.Split(line, "|")
		message, body, want := f[0], unhex(t, f[1]), f[2]
		switch {
		case strings.HasPrefix(message, "read-reply:"), strings.HasPrefix(message, "list-reply:"), message == "stats-reply":
			// Every line: trailing bytes ignored, short bodies refused.
			replies++
			if got := decoded(message, body); got != want {
				t.Errorf("%s: decoded %q, want %q", line, got, want)
			}
		case message == "add" || message == "setup" || message == "read" || message == "list" || message == "stats":
			// A request's first line is the bytes this client writes.
			if !firsts[message] {
				firsts[message] = true
				requests++
				if got := encoded(t, message, want); hex.EncodeToString(got) != f[1] {
					t.Errorf("%s: wrote %x", line, got)
				}
			}
		}
	}
	if replies < 10 || requests != 5 {
		t.Fatalf("replies %d requests %d", replies, requests)
	}
}

// batch-vectors.txt holds sealed batches (the nodes'); an add frames its
// series and signed amounts the same way, so each sealed series and sum,
// as an add, reads back as the same bytes and bits.
func TestBatchVectorsSignedFraming(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "batch-vectors.txt") {
		f := strings.Split(line, "|")
		if strings.HasPrefix(f[0], "cut:") {
			continue
		}
		r := wire.NewReader(unhex(t, f[1]))
		n, _ := r.U64()
		var amounts []Amount
		var sums []uint64
		for i := uint64(0); i < n; i++ {
			s, ok1 := r.Bytes()
			_, ok2 := r.U64()
			sum, ok3 := r.U64()
			if !ok1 || !ok2 || !ok3 {
				t.Fatal(line)
			}
			amounts = append(amounts, Amount{string(s), int64(sum)})
			sums = append(sums, sum)
		}
		seen++
		back := wire.NewReader(EncodeAdd(amounts))
		if k, _ := back.U64(); k != n {
			t.Fatal(line)
		}
		for i, a := range amounts {
			s, _ := back.Bytes()
			v, _ := back.U64()
			if string(s) != a.Series || v != sums[i] {
				t.Errorf("%s: %q %x", line, s, v)
			}
		}
	}
	if seen == 0 {
		t.Fatal("no batch vectors")
	}
}

func TestRequestsAndValidation(t *testing.T) {
	var got []string
	c := New("views", func(address, method, path string, headers [][2]string, body []byte) (call.Answer, error) {
		got = append(got, address+" "+method+" "+path+" "+hex.EncodeToString(body))
		switch {
		case strings.HasSuffix(path, "/read"):
			return call.Answer{Status: 200, Body: new(wire.Writer).U64(1).U64(3).U64(uint64(1<<64 - 2)).U64(0).Finish()}, nil
		case strings.HasSuffix(path, "/list"):
			return call.Answer{Status: 200, Body: new(wire.Writer).U64(0).U64(1).Bytes([]byte("page:a")).U64(2).U64(2).Finish()}, nil
		case strings.HasSuffix(path, "/setup"):
			return call.Answer{Status: 409}, nil
		}
		return call.Answer{Status: 204}, nil
	}).With(Config{LeafClass: "l", SumClass: "s", DirectoryClass: "d"}).Route(Leaves(8))
	if err := c.Add("user:42", []Amount{{"total", 1}}); err != nil {
		t.Fatal(err)
	}
	if leaf, _ := LeafFor(directory.Point("user:42"), 8); got[0] != "l/views."+strconv.Itoa(leaf)+" POST /wasmkeep-aggregate/v1/add "+hex.EncodeToString(EncodeAdd([]Amount{{"total", 1}})) {
		t.Fatal(got)
	}
	ts, err := c.Read([]string{"total", "page:x"})
	if err != nil || ts[0].Count != 3 || ts[0].Sum != -2 || ts[1] != nil {
		t.Fatal(ts, err)
	}
	p, err := c.List("page:", "", 10)
	if err != nil || p.More || p.Series[0] != "page:a" || p.Totals[0].Count != 2 {
		t.Fatal(p, err)
	}
	if err := c.Setup(4); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	n := len(got)
	for _, err := range []error{
		c.Add("k", nil),
		c.Add("k", []Amount{{"", 1}}),
		c.Add("k", []Amount{{"a\n", 1}}),
		c.Add("k", []Amount{{"\xff", 1}}),
		c.Setup(0),
		c.Setup(MaxLeaves + 1),
		New("Bad", nil).Add("k", []Amount{{"a", 1}}),
		New("t", nil).Route(Snapshot(directory.Map{Version: 1, Entries: []directory.Entry{{Unbounded: true, Target: "leaf/other.0"}}})).Add("k", []Amount{{"a", 1}}),
	} {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("not invalid: %v", err)
		}
	}
	if _, err := c.List("p", "", 0); !errors.Is(err, ErrInvalid) {
		t.Error(err)
	}
	if len(got) != n {
		t.Fatal("an invalid request was sent")
	}
}
