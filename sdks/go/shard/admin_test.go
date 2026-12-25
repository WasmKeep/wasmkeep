package shard

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// A map of two shards, a keeper with a change in progress, and every call
// the admin makes, recorded.
func fakeAdmin(t *testing.T) (*Admin, *[]string) {
	t.Helper()
	var calls []string
	keeper := new(wire.Writer).U64(1).
		U64(7).Bytes([]byte("kv/m.0")).Bytes([]byte("kv/m.1")).Bytes([]byte("granted")).U64(100).U64(0).
		U64(6).U64(0).Finish()
	view := func(rows uint64) []byte {
		return new(wire.Writer).U64(0).U64(2).U64(7).U64(6).U64(1).
			U64(0).U64(0).U64(0).Bytes([]byte("serving")).U64(0).U64(2).U64(rows + 1).U64(rows*10 + 1).
			U64(0).Finish()
	}
	status := new(wire.Writer).U64(0).U64(0).Finish()
	c := func(address, method, path string, headers [][2]string, body []byte) (uint16, []byte, error) {
		op := path[len(Prefix):]
		calls = append(calls, address+" "+op)
		switch {
		case address == "kv/m" && op == "status":
			return 200, keeper, nil
		case address == "kv/m" && op == "policy":
			return 404, []byte("not a shard path\n"), nil
		case address == "kv/m.0" && op == "inspect":
			return 200, view(3), nil
		case address == "kv/m.1" && op == "inspect":
			return 404, []byte("not a shard path\n"), nil
		case op == "status":
			return 200, status, nil
		case address == "kv/m.0" && op == "cancel":
			return 200, []byte("cancelling"), nil
		}
		t.Fatalf("unexpected call %s %s", address, op)
		return 0, nil, nil
	}
	hi := uint64(1) << 63
	m := directory.Map{Version: 2, Entries: []directory.Entry{
		{Lo: 0, Hi: hi, Target: "kv/m.0", Version: 2},
		{Lo: hi, Unbounded: true, Target: "kv/m.1", Version: 2},
	}}
	a := NewAdmin("kv", "m", c)
	io := a.io
	io.Entries = func() (directory.Map, error) {
		calls = append(calls, "directory entries")
		return m, nil
	}
	return a.WithIo(io), &calls
}

// Asked again after an error, a cancel is for that change and no other.
func TestCancelIsForTheChangeThatItNames(t *testing.T) {
	a, calls := fakeAdmin(t)
	if done, err := a.Cancel(6); done || err != nil || !slices.Equal(*calls, []string{"kv/m status"}) {
		t.Fatalf("another change: %v %v %q", done, err, *calls)
	}
	*calls = nil
	if done, err := a.Cancel(7); !done || err != nil || !slices.Equal(*calls, []string{"kv/m status", "kv/m.0 cancel"}) {
		t.Fatalf("that change: %v %v %q", done, err, *calls)
	}
}

func TestSummaryAsksNoShardAndStatusIsSummarySourceAndSizes(t *testing.T) {
	a, calls := fakeAdmin(t)
	s, err := a.Summary()
	if err != nil {
		t.Fatal(err)
	}
	if s.Keeper.Current == nil || s.Keeper.Current.Op != 7 || len(s.Map.Entries) != 2 {
		t.Fatalf("%+v", s)
	}
	if s.Auto.State != "off" {
		t.Fatalf("a keeper without a policy route reads as off: %+v", s.Auto)
	}
	if want := []string{"kv/m status", "directory entries", "kv/m policy"}; len(*calls) != 3 || (*calls)[0] != want[0] || (*calls)[1] != want[1] || (*calls)[2] != want[2] {
		t.Fatalf("summary called %v", *calls)
	}
	*calls = nil
	src, err := a.Source()
	if err != nil {
		t.Fatal(err)
	}
	if src.Source == nil || len(src.Map.Entries) != 2 || len(*calls) != 3 || (*calls)[1] != "kv/m.0 status" {
		t.Fatalf("source %+v called %v", src, *calls)
	}
	*calls = nil
	sizes, err := a.Sizes()
	if err != nil {
		t.Fatal(err)
	}
	if len(sizes) != 2 || *sizes[0].Rows != 3 || *sizes[0].Bytes != 30 || sizes[1].Rows != nil {
		t.Fatalf("%+v", sizes)
	}
	*calls = nil
	st, err := a.Status()
	if err != nil {
		t.Fatal(err)
	}
	if st.Source == nil || len(st.Shards) != 2 || *st.Shards[0].Rows != 3 {
		t.Fatalf("%+v", st)
	}
	want := []string{"kv/m status", "kv/m.0 status", "directory entries", "kv/m.0 inspect", "kv/m.1 inspect"}
	if len(*calls) != len(want) {
		t.Fatalf("status called %v", *calls)
	}
	for i := range want {
		if (*calls)[i] != want[i] {
			t.Fatalf("status called %v", *calls)
		}
	}
}

func TestAPolicyThatCouldFlapIsRefusedAndTheStatusDecodes(t *testing.T) {
	if why := DefaultPolicy().Check(); why != "" {
		t.Fatal(why)
	}
	p := DefaultPolicy()
	p.MergeBelow = 40 << 20
	if p.Shape() == "" {
		t.Fatal("a policy that could flap was accepted")
	}
	small := DefaultPolicy()
	small.IntervalMs, small.SplitAbove, small.MergeBelow, small.GapMs = 40, 600, 300, 40
	if small.Shape() != "" || small.Check() == "" {
		t.Fatal("the floors are Check's, not Shape's")
	}
	d := DefaultPolicy()
	w := new(wire.Writer).U64(2).Bytes([]byte("one key")).Bytes([]byte("kv/m.0 0")).U64(7).U64(1)
	for _, f := range d.fields() {
		w.U64(f)
	}
	s, err := DecodeAutoStatus(w.U64(5).Bytes([]byte("idle")).Finish())
	if err != nil || s.State != "stopped" || s.Reason != "one key" || s.StoppedAt != 7 || *s.Policy != d || s.LastAt != 5 || s.Found != "idle" {
		t.Fatalf("%+v %v", s, err)
	}
	if b := EncodeAuto(nil); len(b) != 8 {
		t.Fatalf("off is one u64: %v", b)
	}
}

// ADR 0058, section 4: a keeper that has no map yet may ask back whether the map
// has lived, and one that is set up asks for nothing more.
func TestSetupBringsTheFirstShardsWordWhereItIsAskedFor(t *testing.T) {
	word := func(n uint64) []byte { return new(wire.Writer).U64(n).Finish() }
	plain := string(new(wire.Writer).U64(1).Bytes([]byte("directory")).Finish())
	for _, c := range []struct {
		asks   bool
		status uint16
		says   []byte
		want   string
		fails  bool
	}{
		{asks: false},
		{asks: true, status: 200, says: word(0), want: string(word(0))},
		{asks: true, status: 200, says: word(1), want: string(word(1))},
		// One of code from before the question: not known, so it has.
		{asks: true, status: 404, want: string(word(1))},
		{asks: true, status: 503, fails: true},
	} {
		var sent []string
		a := NewAdmin("kv", "m", func(address, _, path string, _ [][2]string, body []byte) (uint16, []byte, error) {
			switch address + " " + path[len(Prefix):] {
			case "kv/m.0 lived":
				return c.status, c.says, nil
			case "kv/m setup":
				sent = append(sent, string(body))
				if c.asks && string(body) == plain {
					return 409, []byte("ask the first shard whether the map has lived, then set up again\n"), nil
				}
				return 200, word(1), nil
			}
			t.Fatalf("unexpected call %s %s", address, path)
			return 0, nil, nil
		})
		n, err := a.Setup(1)
		if c.fails {
			if err == nil || len(sent) != 1 {
				t.Fatalf("%+v: %v after %d calls", c, err, len(sent))
			}
			continue
		}
		want := []string{plain}
		if c.asks {
			want = append(want, plain+c.want)
		}
		if err != nil || n != 1 || !slices.Equal(sent, want) {
			t.Fatalf("%+v: %d %v, sent %q", c, n, err, sent)
		}
	}
}

// ADR 0058: only the repair of the Rust or the TypeScript SDK confirms a keeper that
// was put back. This one says so, and does not call the map clean.
func TestAKeeperPutBackIsToldAndRepairRefuses(t *testing.T) {
	names := Names{Class: "kv", Map: "users", DirectoryClass: "directory"}
	m := directory.Map{Version: 1, Entries: []directory.Entry{{Unbounded: true, Target: "kv/users.0", Version: 1}}}
	view := ShardView{Held: true, Version: 1, Ranges: []RangeView{{Span: Span{}, State: "serving", Version: 1}}}
	highest, seen := uint64(0), 0
	for _, line := range vectors(t, "wire-019") {
		f := strings.Split(line, "|")
		if f[0] != "keeper-status-0.19" {
			continue
		}
		seen++
		k, err := DecodeKeeperStatus(unhex(t, f[1]))
		back := strings.HasPrefix(f[2], "unconfirmed=1")
		if err != nil || k.Unconfirmed != back {
			t.Fatalf("%s: %+v %v", line, k, err)
		}
		r := Report{Highest: &highest, Shards: []*ShardView{&view}, Keeper: &k, Map: &m}
		r.Lines = Analyze(names, &highest, r.Shards, &k, &m)
		if told := slices.ContainsFunc(r.Lines, func(l Line) bool { return l.String() == "unconfirmed" && l.Blocks() }); told != back {
			t.Fatalf("%s: %v", line, r.Lines)
		}
		_, err = RepairPlan(names, r)
		var e *Error
		if refused := errors.As(err, &e) && e.Kind == Refused && strings.Contains(e.Message, "the Rust or the TypeScript SDK"); refused != back {
			t.Fatalf("%s: %v", line, err)
		}
	}
	if seen < 2 {
		t.Fatal("no vectors")
	}
}
