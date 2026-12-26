package redis

import (
	"math"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	host "github.com/wasmkeep/wasmkeep/sdks/go/internal/gen/imports/wasmkeep_connect_redis"
)

// A reply's nodes into its tree, as the Rust SDK's own test has them.
func TestTree(t *testing.T) {
	bulk := func(s string) host.Node { return host.MakeNodeBulk([]byte(s)) }
	array, pairs := host.MakeNodeArray, host.MakeNodeMap
	for _, c := range []struct {
		nodes []host.Node
		want  any
	}{
		{nil, nil},
		{[]host.Node{host.MakeNodeStatus("OK")}, Status("OK")},
		{
			[]host.Node{array(2), array(2), bulk("1-0"), array(2), bulk("f"), bulk("v"), array(2), bulk("2-0"), array(0)},
			[]any{[]any{[]byte("1-0"), []any{[]byte("f"), []byte("v")}}, []any{[]byte("2-0"), []any{}}},
		},
		{[]host.Node{pairs(1), host.MakeNodeStatus("k"), host.MakeNodeInteger(3)}, Map{{Status("k"), int64(3)}}},
		{[]host.Node{array(2), host.MakeNodeError("ERR x"), pairs(0)}, []any{ReplyError("ERR x"), Map{}}},
		// Cut short: as far as it goes.
		{[]host.Node{array(3), host.MakeNodeNil()}, []any{nil}},
		{[]host.Node{array(1), array(2), host.MakeNodeInteger(1)}, []any{[]any{int64(1)}}},
		{[]host.Node{array(3)}, []any{}},
	} {
		if got := fromReply(host.Reply{Nodes: c.nodes}); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%v: %#v, not %#v", c.nodes, got, c.want)
		}
	}
}

func TestArguments(t *testing.T) {
	got, err := wireCommand(Cmd("SET", []byte{0, 255}, 42, -1.5, uint8(7)))
	want := [][]byte{[]byte("SET"), {0, 255}, []byte("42"), []byte("-1.5"), []byte("7")}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("%q %v", got, err)
	}
	if _, err := wireCommand(Cmd("SET", true)); err == nil {
		t.Error("a bool is an argument")
	}
}

func TestAScriptMayHaveWritten(t *testing.T) {
	for name, unknown := range map[string]bool{"eval": true, "FCALL_RO": true, "GET": false, "": false} {
		if e := serverError(name, "ERR x"); e.UnknownOutcome != unknown || e.SafeToRetry() || e.Error() != "server: ERR x" {
			t.Errorf("%s: %+v", name, e)
		}
	}
}

// A float argument reads back as the same double, where its short digits are
// easy to get wrong.
func TestFloatArgumentsReadBack(t *testing.T) {
	text, err := os.ReadFile("../../../crates/wasmkeep-sdk/src/real-vectors.txt")
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for line := range strings.Lines(string(text)) {
		if line[0] == '#' {
			continue
		}
		seen++
		bits, err := strconv.ParseUint(strings.Split(line, "|")[0], 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		v := math.Float64frombits(bits)
		sent, err := wireArg(v)
		if err != nil {
			t.Fatal(err)
		}
		if back, err := strconv.ParseFloat(string(sent), 64); err != nil || back != v {
			t.Errorf("%s: sent %s", line, sent)
		}
	}
	if seen != 46 {
		t.Fatal(seen)
	}
}
