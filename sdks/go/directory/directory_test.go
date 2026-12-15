package directory

import (
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
)

// The shared vectors, the specification of every SDK
// (conformance/patterns/README.md).
const vectorDir = "../../../crates/wasmkeep-sdk/src/"

func vectorLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(vectorDir + path)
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

func TestPointVectors(t *testing.T) {
	lines := vectorLines(t, "directory/point-vectors.txt")
	if len(lines) == 0 {
		t.Fatal("no vectors")
	}
	for _, l := range lines {
		f := strings.Split(l, " ")
		key, err := hex.DecodeString(f[0])
		if err != nil {
			t.Fatal(err)
		}
		want, err := strconv.ParseUint(f[1], 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		if got := Point(string(key)); got != want {
			t.Errorf("Point(%q) = %016x, want %016x", key, got, want)
		}
	}
}

func threeEntries() Map {
	return Map{Version: 3, Entries: []Entry{
		{Lo: 0, Hi: 1 << 62, Target: "kv/m.0", Version: 2},
		{Lo: 1 << 62, Hi: 1 << 63, Target: "kv/m.2", Version: 3},
		{Lo: 1 << 63, Unbounded: true, Target: "kv/m.1", Version: 2, Meta: []byte{1}},
	}}
}

func TestMapLookupAndRoundTrip(t *testing.T) {
	m := threeEntries()
	for _, c := range []struct {
		p    uint64
		want string
	}{{0, "kv/m.0"}, {1<<62 - 1, "kv/m.0"}, {1 << 62, "kv/m.2"}, {1 << 63, "kv/m.1"}, {^uint64(0), "kv/m.1"}} {
		if e, ok := m.Lookup(c.p); !ok || e.Target != c.want {
			t.Errorf("Lookup(%x) = %v %v", c.p, e, ok)
		}
	}
	back, err := DecodeMap(EncodeMap(m))
	if err != nil || len(back.Entries) != 3 || back.Entries[2].Target != "kv/m.1" || !back.Entries[2].Unbounded || back.Version != 3 {
		t.Fatalf("%v %v", back, err)
	}
	// A hole, a trailing byte, a cut-off body: not a map.
	hole := threeEntries()
	hole.Entries[1].Lo++
	for _, body := range [][]byte{EncodeMap(hole), append(EncodeMap(m), 0), EncodeMap(m)[:20]} {
		var e *Error
		if _, err := DecodeMap(body); !errors.As(err, &e) || e.Status != 400 {
			t.Errorf("decoded %x: %v", body, err)
		}
	}
}

func TestClientLookupAndRefusal(t *testing.T) {
	m := threeEntries()
	var paths []string
	c := New("directory/shard:m", func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		paths = append(paths, address+" "+method+" "+path)
		switch path {
		case prefix + "entries":
			return 200, EncodeMap(m), nil
		case prefix + "lookup":
			if hex.EncodeToString(body) != "8000000000000000" {
				t.Fatalf("lookup body %x", body)
			}
			b := EncodeMap(Map{Version: 3, Entries: m.Entries[2:]})
			return 200, append(b[:8:8], b[16:]...), nil
		}
		return 409, []byte{0, 0, 0, 0, 0, 0, 0, 9}, nil
	})
	got, err := c.Entries()
	if err != nil || len(got.Entries) != 3 {
		t.Fatal(got, err)
	}
	e, v, err := c.Lookup(1 << 63)
	if err != nil || v != 3 || e.Target != "kv/m.1" {
		t.Fatal(e, v, err)
	}
	_, err = c.do("delete", nil)
	var de *Error
	if !errors.As(err, &de) || de.Status != 409 || de.Version != 9 {
		t.Fatal(err)
	}
	if paths[0] != "directory/shard:m POST /wasmkeep-directory/v1/entries" {
		t.Fatal(paths)
	}
}
