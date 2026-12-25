package kv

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
	"github.com/wasmkeep/wasmkeep/sdks/go/shard"
)

// The shared vectors, the specification of every SDK
// (conformance/patterns/README.md).
func shardVectors(t *testing.T, name string) []string {
	t.Helper()
	b, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/shard/" + name + "-vectors.txt")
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

// fakeIo is a clock that moves only when the client sleeps, and a map of
// two shards at version 2 (or what map says).
type fakeIo struct {
	now     uint64
	slept   []uint64
	lookups int
	m       directory.Map
}

func twoShards() directory.Map {
	return directory.Map{Version: 2, Entries: []directory.Entry{
		{Lo: 0, Hi: 1 << 63, Target: "kv/users.0", Version: 2},
		{Lo: 1 << 63, Unbounded: true, Target: "kv/users.1", Version: 2},
	}}
}

func (f *fakeIo) io() shard.Io {
	return shard.Io{
		NowMs:   func() uint64 { return f.now },
		SleepMs: func(ms uint64) { f.slept = append(f.slept, ms); f.now += ms },
		Random:  func() uint64 { return 7 },
		Lookup: func(p uint64) (directory.Entry, uint64, error) {
			f.lookups++
			e, _ := f.m.Lookup(p)
			return e, f.m.Version, nil
		},
		Entries: func() (directory.Map, error) { f.lookups++; return f.m, nil },
	}
}

func vectorBody(t *testing.T, body string) []byte {
	if h, ok := strings.CutPrefix(body, "hex:"); ok {
		b, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	return []byte(body)
}

func outcomeOf(err error, served bool) string {
	var e *Error
	switch {
	case err == nil && served:
		return "served"
	case err == nil:
		return "absent"
	case errors.As(err, &e) && e.Kind == Conflict:
		return "conflict"
	case errors.As(err, &e) && e.Kind == Refused:
		return "refused"
	}
	return "?" + err.Error()
}

func TestClientVectorsKeyRequests(t *testing.T) {
	seen := 0
	for _, line := range shardVectors(t, "client") {
		f := strings.Split(line, "|")
		if f[0] != "kv" {
			continue
		}
		seen++
		status, _ := strconv.Atoi(f[2])
		for _, route := range []shard.Route{shard.Directory(), shard.Shape(2), shard.Snapshot(twoShards())} {
			fio := &fakeIo{m: twoShards()}
			var calls []string
			c := NewMapped("kv", "users", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
				calls = append(calls, address)
				if headers[len(headers)-1] != [2]string{"x-wasmkeep-shard-hint", "1"} || method != strings.ToUpper(f[1]) {
					t.Fatalf("%s: %v %s", line, headers, method)
				}
				if len(calls) == 1 {
					return uint16(status), vectorBody(t, f[3]), nil
				}
				// After a refusal: the request's own answer.
				switch f[1] {
				case "get":
					return 200, new(wire.Writer).U64(5).U64(0).Bytes([]byte("v")).Finish(), nil
				default:
					return 200, new(wire.Writer).U64(1).Finish(), nil
				}
			}).Route(route).WithIo(fio.io())
			var err error
			served := false
			switch f[1] {
			case "get":
				var e *Entry
				e, err = c.Get("user:42")
				served = e != nil
			case "put":
				_, err = c.Put("user:42", []byte("v"))
				served = true
			case "delete":
				_, err = c.Delete("user:42")
				served = true
			}
			switch want := f[4]; want {
			case "follow", "wait":
				if len(calls) != 2 || err != nil {
					t.Fatalf("%s: calls %v err %v", line, calls, err)
				}
				if want == "wait" && len(fio.slept) != 1 {
					t.Errorf("%s: slept %v", line, fio.slept)
				}
				// A hint names another shard of the map: followed with no read.
				if want == "follow" && strings.Contains(f[3], "6b762f75736572732e33") && calls[1] != "kv/users.3" {
					t.Errorf("%s: hint not followed: %v", line, calls)
				}
			default:
				if len(calls) != 1 {
					t.Fatalf("%s: retried %v", line, calls)
				}
				if got := outcomeOf(err, served); got != want {
					t.Errorf("%s: %s", line, got)
				}
			}
		}
	}
	if seen < 10 {
		t.Fatal("too few kv vectors")
	}
}

func TestRefusalLoop(t *testing.T) {
	moved := func(v uint64, hint string) []byte {
		w := new(wire.Writer).Bytes([]byte("moved")).U64(v)
		if hint != "" {
			w.Bytes([]byte(hint))
		}
		return w.Finish()
	}
	closed := new(wire.Writer).Bytes([]byte("closed")).U64(50).Finish()

	// The hint is followed once per request; a second one is not.
	fio := &fakeIo{m: twoShards()}
	var calls []string
	c := NewMapped("kv", "users", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		calls = append(calls, address)
		if len(calls) < 3 {
			return 409, moved(9, "kv/users.7"), nil
		}
		return 200, new(wire.Writer).U64(3).Finish(), nil
	}).Route(shard.Shape(2)).WithIo(fio.io())
	if v, err := c.Put("a", nil); err != nil || v != 3 {
		t.Fatal(v, err)
	}
	if calls[1] != "kv/users.7" || calls[2] == "kv/users.7" || fio.lookups != 1 {
		t.Fatalf("%v lookups %d", calls, fio.lookups)
	}
	// The shard that served it, the last one called; no version without
	// the answer's headers.
	if a := c.LastAnswered(); a == nil || a.Shard != calls[2] || a.Version != nil {
		t.Fatalf("%+v after %v", a, calls)
	}

	// Closed for the whole retry time: [Closed], each wait capped.
	fio = &fakeIo{m: twoShards()}
	n := 0
	c = NewMapped("kv", "users", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		n++
		return 503, closed, nil
	}).RetryFor(1000).WithIo(fio.io())
	if _, err := c.Get("a"); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if c.LastAnswered() != nil {
		t.Fatal("refused for the whole retry time, yet answered")
	}
	if fio.now != 1000 || n < 3 {
		t.Fatalf("now %d calls %d slept %v", fio.now, n, fio.slept)
	}
	for _, ms := range fio.slept {
		if ms > 800 {
			t.Fatal(fio.slept)
		}
	}

	// A moved no newer than the map read just now waits before reading
	// again (no busy loop between two shards).
	fio = &fakeIo{m: twoShards()}
	n = 0
	c = NewMapped("kv", "users", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		n++
		if n == 1 {
			return 409, moved(2, ""), nil
		}
		return 404, []byte("no such key"), nil
	}).WithIo(fio.io())
	if e, err := c.Get("a"); e != nil || err != nil || len(fio.slept) != 1 {
		t.Fatal(e, err, fio.slept)
	}

	// A failed call is never sent again, whatever the method.
	for _, method := range []string{"get", "put", "delete"} {
		fio = &fakeIo{m: twoShards()}
		n = 0
		c = NewMapped("kv", "users", func(address, m, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
			n++
			return 0, nil, call.Failure(address, "timeout", "")
		}).WithIo(fio.io())
		var err error
		switch method {
		case "get":
			_, err = c.Get("a")
		case "put":
			_, err = c.Put("a", []byte("v"))
		default:
			_, err = c.Delete("a")
		}
		if !errors.Is(err, ErrCall) || n != 1 {
			t.Fatalf("%s: %v after %d calls", method, err, n)
		}
	}

	// A map naming an actor that is not a shard of this map: invalid, sent nowhere.
	fio = &fakeIo{m: directory.Map{Version: 1, Entries: []directory.Entry{{Unbounded: true, Target: "other/users.0", Version: 1}}}}
	c = NewMapped("kv", "users", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		t.Fatal("sent")
		return 0, nil, nil
	}).WithIo(fio.io())
	if _, err := c.Get("a"); !errors.Is(err, ErrCall) {
		t.Fatal(err)
	}
}

func TestWireVectorsMappedStore(t *testing.T) {
	seen := 0
	for _, line := range shardVectors(t, "wire") {
		f := strings.Split(line, "|")
		body, err := hex.DecodeString(f[1])
		if err != nil {
			t.Fatal(err)
		}
		got := ""
		switch f[0] {
		case "entry":
			e, ok := DecodeMappedEntry(body)
			if !ok {
				got = "invalid"
			} else {
				exp := "-"
				if e.ExpiresAt != 0 {
					exp = strconv.FormatUint(e.ExpiresAt, 10)
				}
				got = strconv.FormatUint(e.Version, 10) + "," + exp + "," + string(e.Value)
			}
		case "listing":
			spans, keys, ok := DecodeListing(body)
			if !ok {
				got = "invalid"
			} else {
				var s []string
				for _, sp := range spans {
					s = append(s, sp.String())
				}
				got = strings.Join(s, ",") + ";" + strings.Join(keys, ",")
			}
		case "version":
			v, err := mappedVersion(body)
			if err != nil {
				got = "invalid"
			} else {
				got = strconv.FormatUint(v, 10)
			}
		default:
			continue
		}
		seen++
		if got != f[2] {
			t.Errorf("%s: %q", line, got)
		}
	}
	if seen < 10 {
		t.Fatal("too few vectors")
	}
}

// actorsOf calls one actor at a time, and counts the most of one batch.
type actorsOf struct {
	call func(call.Request) (call.Answer, error)
	most int
}

func (a *actorsOf) Call(r call.Request) (call.Answer, error) { return a.call(r) }
func (a *actorsOf) CallMany(requests []call.Request) []call.Result {
	a.most = max(a.most, len(requests))
	results := make([]call.Result, len(requests))
	for i, r := range requests {
		results[i].Answer, results[i].Err = a.call(r)
	}
	return results
}

// A listing asks at most 16 shards at once, and says which one failed; an
// answer about a key has the version of the range it came from.
func TestMappedListAtOnceAndTheVersion(t *testing.T) {
	const shards = 40
	m := directory.Map{Version: 1}
	for i := range shards {
		m.Entries = append(m.Entries, directory.Entry{Lo: uint64(i) << 58, Hi: uint64(i+1) << 58, Unbounded: i == shards-1, Target: "kv/users." + strconv.Itoa(i)})
	}
	fail := false
	actors := &actorsOf{call: func(r call.Request) (call.Answer, error) {
		n, _ := strconv.Atoi(r.Address[len("kv/users."):])
		if fail && n == 17 {
			return call.Answer{Status: 503, Headers: [][2]string{{"x-wasmkeep-outcome", "unknown"}}, Body: []byte("late")}, nil
		}
		w := new(wire.Writer).U64(1).U64(uint64(n) << 58)
		if n == shards-1 {
			w.U64(0).U64(0)
		} else {
			w.U64(1).U64(uint64(n+1) << 58)
		}
		keys := new(wire.Writer).U64(1).Bytes([]byte("k" + strconv.Itoa(n))).Finish()
		return call.Answer{Status: 200, Body: w.Bytes(keys).Finish()}, nil
	}}
	c := NewMap("kv", "users", actors).WithIo((&fakeIo{m: m}).io())
	keys, err := c.List("k", 100)
	if err != nil || len(keys) != shards || actors.most != 16 {
		t.Fatal(keys, err, actors.most)
	}
	fail = true
	if _, err = c.List("k", 100); err == nil || err.Error() != "listing a shard: call to kv/users.17 answered 503 of unknown outcome: late" {
		t.Fatal(err)
	}
	for header, want := range map[string]string{"7": "7", "x": "none", "": "none", "18446744073709551616": "none"} {
		actors.call = func(call.Request) (call.Answer, error) {
			return call.Answer{Status: 200, Headers: [][2]string{{"WasmKeep-Shard-Version", header}}, Body: u64(3)}, nil
		}
		if _, err := c.Put("a", nil); err != nil {
			t.Fatal(err)
		}
		got := "none"
		if v := c.LastAnswered().Version; v != nil {
			got = strconv.FormatUint(*v, 10)
		}
		if got != want {
			t.Fatalf("%q: %s", header, got)
		}
	}
}

func TestMappedListCoversOnce(t *testing.T) {
	fio := &fakeIo{m: twoShards()}
	calls := 0
	c := NewMapped("kv", "users", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		calls++
		keys := new(wire.Writer).U64(1).Bytes([]byte("k" + address[len(address)-1:])).Finish()
		w := new(wire.Writer).U64(1)
		if address == "kv/users.0" {
			w.U64(0).U64(1).U64(1 << 63)
		} else if calls <= 2 {
			// Still moving: shard 1 serves a part of its range.
			w.U64(1<<63 + 1).U64(0).U64(0)
		} else {
			w.U64(1 << 63).U64(0).U64(0)
		}
		return 200, w.Bytes(keys).Finish(), nil
	}).WithIo(fio.io())
	keys, err := c.List("k", 10)
	if err != nil || strings.Join(keys, ",") != "k0,k1" || calls != 4 || len(fio.slept) != 1 {
		t.Fatal(keys, err, calls, fio.slept)
	}
}
