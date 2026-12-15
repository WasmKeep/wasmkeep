package shard

import (
	"encoding/hex"
	"strconv"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// stepOf is a repair step as wire-vectors.txt decodes it ("aside 0 lo-hi
// end N", "open ...", "end-target 0 N", "move 0 lo-hi", "adopt 0 N how").
func stepOf(t *testing.T, s string) Step {
	f := strings.Fields(s)
	n := func(i int) uint64 {
		v, err := strconv.ParseUint(strings.TrimPrefix(f[i], "v"), 10, 64)
		if err != nil {
			t.Fatal(s)
		}
		return v
	}
	switch f[0] {
	case "aside":
		return Step{Kind: SetAside, Span: span(t, f[2]), Op: n(4)}
	case "open":
		return Step{Kind: Open, Span: span(t, f[2]), Op: n(4), Version: n(5)}
	case "end-target":
		return Step{Kind: EndTarget, Op: n(2)}
	case "move":
		return Step{Kind: Move, Span: span(t, f[2])}
	}
	if f[3] == "committed" {
		return Step{Kind: Adopt, Op: n(2), How: "commit", Version: n(4)}
	}
	return Step{Kind: Adopt, Op: n(2), How: f[3]}
}

// A repair's calls: the bytes a shard and the keeper read (wire-vectors.txt).
// Each valid line starts with what this client writes; bytes after it are a
// later version's.
func TestWireVectorsRepairCalls(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "wire") {
		f := strings.Split(line, "|")
		if (f[0] != "repair" && f[0] != "keeper-raise") || f[2] == "invalid" {
			continue
		}
		seen++
		var body []byte
		if f[0] == "repair" {
			var ok bool
			s := stepOf(t, f[2])
			if body, ok = EncodeStep(s); !ok {
				t.Fatal(line)
			}
			if s.Kind == Adopt && s.How != "commit" {
				// Its version is the map's, which the line does not decode.
				body = body[:len(body)-8]
			}
		} else {
			op, shard, _ := strings.Cut(f[2], ",")
			a, _ := strconv.ParseUint(op, 10, 64)
			b, _ := strconv.ParseUint(shard, 10, 64)
			body = new(wire.Writer).U64(a).U64(b).Finish()
		}
		if !strings.HasPrefix(f[1], hex.EncodeToString(body)) {
			t.Errorf("%s: wrote %x", line, body)
		}
	}
	if _, ok := EncodeStep(Step{Kind: Adopt, How: "keep"}); ok {
		t.Error("an unknown adoption was encoded")
	}
	if seen < 8 {
		t.Fatalf("%d repair lines", seen)
	}
}
