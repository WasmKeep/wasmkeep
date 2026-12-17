package shard

import (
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
		case address == "kv/m.0" && op == "inspect":
			return 200, view(3), nil
		case address == "kv/m.1" && op == "inspect":
			return 404, []byte("not a shard path\n"), nil
		case op == "status":
			return 200, status, nil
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

func TestSummaryAsksNoShardAndStatusIsSummarySourceAndSizes(t *testing.T) {
	a, calls := fakeAdmin(t)
	s, err := a.Summary()
	if err != nil {
		t.Fatal(err)
	}
	if s.Keeper.Current == nil || s.Keeper.Current.Op != 7 || len(s.Map.Entries) != 2 {
		t.Fatalf("%+v", s)
	}
	if want := []string{"kv/m status", "directory entries"}; len(*calls) != 2 || (*calls)[0] != want[0] || (*calls)[1] != want[1] {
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
