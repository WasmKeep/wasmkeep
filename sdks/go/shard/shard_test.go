package shard

import (
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
	"github.com/wasmkeep/wasmkeep/sdks/go/internal/wire"
)

// The shared vectors, the specification of every SDK
// (conformance/patterns/README.md).
func vectors(t *testing.T, name string) []string {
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

func hx(t *testing.T, s string) uint64 {
	t.Helper()
	v, err := strconv.ParseUint(s, 16, 64)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

var users = NewNames("kv", "users")

func TestShapeVectors(t *testing.T) {
	routes, shapes := 0, 0
	for _, line := range vectors(t, "shape") {
		f := strings.Split(line, "|")
		n, _ := strconv.ParseUint(f[2-btoi(f[0] == "shape")], 10, 64)
		switch f[0] {
		case "route":
			routes++
			want, _ := strconv.ParseUint(f[3], 10, 64)
			got, err := ShapeShard(n, directory.Point(string(unhex(t, f[1]))))
			if err != nil || got != want {
				t.Errorf("%s: %d %v", line, got, err)
			}
		case "shape":
			// The map setup(n) builds: n - 1 widest cuts, each to the next
			// shard number.
			shapes++
			m := directory.Map{Version: 1, Entries: []directory.Entry{{Unbounded: true, Target: "0"}}}
			for s := uint64(1); s < n; s++ {
				lo, at, ok := WidestCut(m)
				if !ok {
					t.Fatal(line)
				}
				for i, e := range m.Entries {
					if e.Lo == lo {
						right := directory.Entry{Lo: at, Hi: e.Hi, Unbounded: e.Unbounded, Target: strconv.FormatUint(s, 10)}
						m.Entries[i].Hi, m.Entries[i].Unbounded = at, false
						m.Entries = append(m.Entries[:i+1], append([]directory.Entry{right}, m.Entries[i+1:]...)...)
						break
					}
				}
			}
			var got []string
			for _, e := range m.Entries {
				got = append(got, strconv.FormatUint(e.Lo|0, 16)+":"+e.Target)
			}
			var want []string
			for _, e := range strings.Split(f[3], ";") {
				lo, s, _ := strings.Cut(e, ":")
				want = append(want, strconv.FormatUint(hx(t, lo), 16)+":"+s)
			}
			if strings.Join(got, ";") != strings.Join(want, ";") {
				t.Errorf("shape %d: %v", n, got)
			}
		}
	}
	if routes == 0 || shapes == 0 {
		t.Fatal("no vectors")
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// check-vectors.txt is the nodes' decision; a caller reads its outcome as
// a refusal. Each answer other than serve, written as a shard writes it,
// reads back as the same refusal.
func TestCheckVectorsAsRefusals(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "check") {
		answer := strings.Split(line, "|")[3]
		tag, n, ok := strings.Cut(answer, " ")
		if !ok {
			continue // serve: the request's own answer
		}
		seen++
		v, _ := strconv.ParseUint(n, 10, 64)
		status := map[string]uint16{"moved": 409, "closed": 503}[tag]
		a, ok := ParseRefusal(status, new(wire.Writer).Bytes([]byte(tag)).U64(v).Finish())
		if !ok || a.Moved != (tag == "moved") || (a.Moved && a.Version != v) || (!a.Moved && a.DelayMs != v) || a.Hint != "" {
			t.Errorf("%s: %+v %v", line, a, ok)
		}
		// The same tag under the other status is not a refusal.
		if _, ok := ParseRefusal(map[uint16]uint16{409: 503, 503: 409}[status], new(wire.Writer).Bytes([]byte(tag)).U64(v).Finish()); ok {
			t.Errorf("%s: read under the other status", line)
		}
	}
	if seen == 0 {
		t.Fatal("no refusals")
	}
}

func opt(p *uint64) string {
	if p == nil {
		return "-"
	}
	return strconv.FormatUint(*p, 10)
}

func optHex(p *uint64) string {
	if p == nil {
		return "-"
	}
	return strconv.FormatUint(*p, 10)
}

func granted(g Granted) string {
	return strings.Join([]string{u(g.Op), g.Source, g.Target, g.State, u(g.Begun), opt(g.Ended)}, ",")
}

// What this SDK's decoder of message reads from body, as wire-vectors.txt
// writes it; "" for a message a caller does not read.
func decoded(t *testing.T, message string, body []byte) string {
	switch {
	case strings.HasPrefix(message, "refusal:"):
		s, _ := strconv.Atoi(strings.TrimPrefix(message, "refusal:"))
		a, ok := ParseRefusal(uint16(s), body)
		switch {
		case !ok:
			return "none"
		case !a.Moved:
			return "closed " + u(a.DelayMs)
		case a.Hint != "":
			return "moved " + u(a.Version) + " " + a.Hint
		}
		return "moved " + u(a.Version)
	case message == "start-reply":
		r := newReader(body)
		b := r.bytes()
		if r.bad {
			return "invalid"
		}
		return hex.EncodeToString(b)
	case message == "keeper-status":
		s, err := DecodeKeeperStatus(body)
		if err != nil {
			return "invalid"
		}
		cur := "-"
		if s.Current != nil {
			cur = granted(*s.Current)
		}
		var cs []string
		for _, g := range s.Changes {
			cs = append(cs, granted(g))
		}
		return "current=" + cur + ";last=" + u(s.LastEnded) + ";changes=" + strings.Join(cs, ";")
	case message == "shard-status":
		s, err := DecodeShardStatus(body)
		if err != nil {
			return "invalid"
		}
		ch := "-"
		if c := s.Change; c != nil {
			side := map[bool]string{true: "source", false: "target"}[c.Source]
			ch = strings.Join([]string{side, opt(c.Op), hex.EncodeToString(c.Request), c.Step, u(c.Round), c.Span.String(), c.Peer, u(c.Delta), u(uint64(btoi(c.Stalled))), u(c.ClosedMs), u(c.Reopenings), u(c.Pages)}, ",")
		}
		var os []string
		for _, o := range s.Outcomes {
			os = append(os, hex.EncodeToString(o.Request)+","+opt(o.Op)+","+o.Result)
		}
		return "change=" + ch + ";outcomes=" + strings.Join(os, ";")
	case message == "inspect":
		v, err := DecodeShardView(body)
		if err != nil {
			return "invalid"
		}
		var rs []string
		for _, r := range v.Ranges {
			rs = append(rs, r.Span.String()+":"+r.State+":"+u(uint64(btoi(r.Held)))+":"+u(r.Version)+":"+optHex(r.Rows)+":"+optHex(r.Bytes))
		}
		ch := "-"
		if c := v.Change; c != nil {
			side := map[bool]string{true: "source", false: "target"}[c.Source]
			ch = strings.Join([]string{side, opt(c.Op), c.Step, c.Kind, c.Span.String(), c.Peer, u(c.Round), u(c.Sealed)}, ",")
		}
		return "held=" + u(uint64(btoi(v.Held))) + ";version=" + u(v.Version) + ";seen=" + u(v.Seen) + ";ended=" + u(v.Ended) + ";ranges=" + strings.Join(rs, ",") + ";change=" + ch
	}
	return ""
}

// The bytes this client writes for a request, from what the vector says it
// decodes to; nil for a message a caller does not write.
func encoded(t *testing.T, message, value string) []byte {
	switch message {
	case "keeper-setup":
		n, class, _ := strings.Cut(value, ",")
		k, _ := strconv.ParseUint(n, 10, 64)
		return new(wire.Writer).U64(k).Bytes([]byte(class)).Finish()
	case "ask":
		f := strings.Fields(value)
		lo, hi, _ := strings.Cut(f[1], "-")
		a := Ask{Span: Span{Lo: hx(t, lo), Unbounded: hi == "max"}}
		if hi != "max" {
			a.Span.Hi = hx(t, hi)
		}
		if f[0] == "split" {
			a.At = hx(t, f[3])
		} else {
			a.Merge, a.KeepRight = true, f[2] == "right"
		}
		return EncodeAsk(a)
	case "cancel":
		op, req, _ := strings.Cut(value, ",")
		n, _ := strconv.ParseUint(op, 10, 64)
		return new(wire.Writer).U64(n).Bytes(unhex(t, req)).Finish()
	}
	return nil
}

func TestWireVectors(t *testing.T) {
	firsts := map[string]bool{}
	read, wrote := 0, 0
	for _, line := range vectors(t, "wire") {
		f := strings.Split(line, "|")
		message, body, want := f[0], unhex(t, f[1]), f[2]
		if got := decoded(t, message, body); got != "" {
			read++
			if got != want {
				t.Errorf("%s:\n decoded %q", line, got)
			}
			continue
		}
		if !firsts[message] {
			if b := encoded(t, message, want); b != nil {
				firsts[message] = true
				wrote++
				if hex.EncodeToString(b) != f[1] {
					t.Errorf("%s: wrote %x", line, b)
				}
			}
		}
	}
	if read < 25 || wrote != 3 {
		t.Fatalf("read %d wrote %d", read, wrote)
	}
}

func TestClientVectorsAdminAndHint(t *testing.T) {
	admins, hints := 0, 0
	for _, line := range vectors(t, "client") {
		f := strings.Split(line, "|")
		switch f[0] {
		case "admin":
			admins++
			s, _ := strconv.Atoi(f[1])
			var e *Error
			if err := AnswerError(uint16(s), []byte(f[2])); !errors.As(err, &e) || e.Kind.String() != f[3] {
				t.Errorf("%s: %v", line, err)
			}
		case "hint":
			hints++
			if got := FollowsHint(users, f[1], f[2]); got != (f[3] == "follow") {
				t.Errorf("%s: %v", line, got)
			}
		}
	}
	if admins == 0 || hints == 0 {
		t.Fatal("no vectors")
	}
}

// --------------------------------------------------- report-vectors.txt

func span(t *testing.T, s string) Span {
	lo, hi, _ := strings.Cut(s, "-")
	sp := Span{Lo: hx(t, lo), Unbounded: hi == "max"}
	if hi != "max" {
		sp.Hi = hx(t, hi)
	}
	return sp
}

var m = NewNames("kv", "m")

func shardViews(t *testing.T, s string) []*ShardView {
	var out []*ShardView
	for _, sh := range strings.Split(s, ";") {
		if sh == "!" {
			out = append(out, nil)
			continue
		}
		v := &ShardView{Held: true}
		// "@N ": the highest op the shard ended.
		if rest, ok := strings.CutPrefix(sh, "@"); ok {
			n, after, _ := strings.Cut(rest, " ")
			v.Ended, _ = strconv.ParseUint(n, 10, 64)
			sh = after
		}
		if rest, ok := strings.CutPrefix(sh, "~"); ok {
			v.Held, sh = false, rest
		}
		ranges, change, hasChange := strings.Cut(sh, "/")
		if ranges != "-" {
			for _, r := range strings.Split(ranges, ",") {
				sp, state, _ := strings.Cut(r, ":")
				// "*": it has rows; "?": not counted; else none.
				rows := new(uint64)
				if s, ok := strings.CutSuffix(state, "*"); ok {
					state, *rows = s, 1
				} else if s, ok := strings.CutSuffix(state, "?"); ok {
					state, rows = s, nil
				}
				g := RangeView{Span: span(t, sp), State: state, Rows: rows}
				if state == "held" {
					g.State, g.Held = "serving", true
				}
				v.Ranges = append(v.Ranges, g)
			}
		}
		if hasChange {
			f := strings.Split(change, ":")
			c := &ChangeView{Source: f[0] == "src", Step: f[2], Span: span(t, f[3]), Round: 1}
			if f[1] != "-" {
				n, _ := strconv.ParseUint(f[1], 10, 64)
				c.Op = &n
			}
			if f[4] != "-" {
				p, _ := strconv.ParseUint(f[4], 10, 64)
				c.Peer = m.Shard(p)
			}
			// A field "rN" past the peer gives the round (1 if none).
			for i := 5; i < len(f); i++ {
				if strings.HasPrefix(f[i], "r") {
					c.Round, _ = strconv.ParseUint(f[i][1:], 10, 64)
				} else if i == 5 {
					c.Sealed, _ = strconv.ParseUint(f[5], 10, 64)
				}
			}
			v.Change = c
		}
		out = append(out, v)
	}
	return out
}

// reportOf is what check read, as report-vectors.txt and
// repair-vectors.txt write it (highest|shards|map|keeper), analyzed.
func reportOf(t *testing.T, f []string) Report {
	var highest *uint64
	if f[0] != "-" {
		n, _ := strconv.ParseUint(f[0], 10, 64)
		highest = &n
	}
	var mp *directory.Map
	if f[2] != "!" {
		mp = &directory.Map{Version: 1}
		for _, e := range strings.Split(f[2], ",") {
			sp, s, _ := strings.Cut(e, ":")
			n, _ := strconv.ParseUint(s, 10, 64)
			x := span(t, sp)
			mp.Entries = append(mp.Entries, directory.Entry{Lo: x.Lo, Hi: x.Hi, Unbounded: x.Unbounded, Target: m.Shard(n), Version: 1})
		}
	}
	var keeper *KeeperStatus
	if f[3] != "!" {
		grant, last, _ := strings.Cut(f[3], "/")
		keeper = &KeeperStatus{}
		keeper.LastEnded, _ = strconv.ParseUint(last, 10, 64)
		if grant != "-" {
			// "op:source", or "op:source:target".
			op, s, _ := strings.Cut(grant, ":")
			s, t, named := strings.Cut(s, ":")
			g := Granted{}
			g.Op, _ = strconv.ParseUint(op, 10, 64)
			n, _ := strconv.ParseUint(s, 10, 64)
			g.Source = m.Shard(n)
			if named {
				tn, _ := strconv.ParseUint(t, 10, 64)
				g.Target = m.Shard(tn)
			}
			keeper.Current = &g
		}
	}
	shards := shardViews(t, f[1])
	return Report{Highest: highest, Lines: Analyze(m, highest, shards, keeper, mp), Shards: shards, Keeper: keeper, Map: mp}
}

func TestReportVectors(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "report") {
		f := strings.Split(line, "|")
		seen++
		r := reportOf(t, f)
		highest, lines := r.Highest, r.Lines
		var got []string
		for _, l := range lines {
			got = append(got, l.String())
		}
		clean := map[bool]string{true: "clean", false: "unclean"}[ReportClean(highest, lines)]
		if strings.Join(got, ";") != f[5] || clean != f[4] {
			t.Errorf("%s:\n got %s|%s", line, clean, strings.Join(got, ";"))
		}
	}
	if seen < 10 {
		t.Fatal("too few report vectors")
	}
}

// ----------------------------------------------------- the boundary move

func entries(t *testing.T, s string) directory.Map {
	mp := directory.Map{Version: 1}
	for _, e := range strings.Split(s, ",") {
		sp, target, _ := strings.Cut(e, ":")
		x := span(t, sp)
		mp.Entries = append(mp.Entries, directory.Entry{Lo: x.Lo, Hi: x.Hi, Unbounded: x.Unbounded, Target: "kv/m." + target, Version: 1})
	}
	return mp
}

func TestNextBoundaryStep(t *testing.T) {
	three := entries(t, "0-40:0,40-80:1,80-max:2")
	for _, c := range []struct {
		m       directory.Map
		last    *[2]string
		lo, at  uint64
		want    BoundaryStep
		wantErr Kind
	}{
		{three, nil, 0, 0x40, BoundaryStep{Done: true}, 0},
		{three, nil, 0, 0x20, BoundaryStep{Lo: 0, At: 0x20}, 0},
		{three, nil, 0, 0x60, BoundaryStep{Lo: 0x40, At: 0x60}, 0},
		{three, nil, 0, 0x80, BoundaryStep{Merge: true, Lo: 0x40}, 0},
		// After the first half of a left move: the new entry merges right.
		{entries(t, "0-20:0,20-40:3,40-80:1,80-max:2"), &[2]string{"kv/m.0", "kv/m.3"}, 0, 0x20, BoundaryStep{Merge: true, Lo: 0x20, KeepRight: true}, 0},
		{three, nil, 0, 0x81, BoundaryStep{}, Invalid},
		{three, nil, 0x80, 0x90, BoundaryStep{}, Invalid},
		{three, nil, 5, 0x90, BoundaryStep{}, Refused},
	} {
		got, err := NextBoundaryStep(c.m, c.last, c.lo, c.at)
		if c.wantErr != 0 {
			var e *Error
			if !errors.As(err, &e) || e.Kind != c.wantErr {
				t.Errorf("%x %x: %v", c.lo, c.at, err)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%x %x: %+v %v", c.lo, c.at, got, err)
		}
	}
}

func TestNamesAndWidestCut(t *testing.T) {
	for addr, want := range map[string]bool{"kv/users.0": true, "kv/users.12": true, "kv/users.012": false, "kv/users.": false, "kv/users.x": false, "kv/users.9223372036854775808": false, "kv/users.9223372036854775807": true, "kv/people.1": false} {
		if _, ok := users.ShardNumber(addr); ok != want {
			t.Errorf("%s: %v", addr, ok)
		}
	}
	for _, n := range []Names{NewNames("kv", "Users"), NewNames("k/v", "users"), {Class: "kv", Map: "users", DirectoryClass: ""}} {
		if !errors.Is(n.Validate(), ErrInvalid) {
			t.Errorf("%+v valid", n)
		}
	}
	// The last entry's width is 2^64 - lo, not 2^64.
	lo, at, ok := WidestCut(entries(t, "0-8000000000000000:0,8000000000000000-max:1"))
	if !ok || lo != 0 || at != 1<<62 {
		t.Fatal(lo, at, ok)
	}
	lo, at, ok = WidestCut(entries(t, "0-4000000000000000:0,4000000000000000-max:1"))
	if !ok || lo != 1<<62 || at != 1<<62+(1<<63-1<<61) {
		t.Fatalf("%x %x %v", lo, at, ok)
	}
	if _, _, ok := WidestCut(entries(t, "0-1:0,1-max:1")); !ok {
		t.Fatal("the last entry is wide")
	}
}

func TestRepairVectors(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "repair") {
		f := strings.Split(line, "|")
		seen++
		steps, err := RepairPlan(m, reportOf(t, f))
		got := "refused"
		if err == nil {
			var out []string
			for _, s := range steps {
				out = append(out, s.String())
				if body, ok := EncodeStep(s); ok != (s.Kind != Raise && s.Kind != Abandon) || (ok && len(body) < 16) {
					t.Errorf("%s: %s encodes %x", line, s, body)
				}
			}
			got = strings.Join(out, ";")
		} else if !errors.Is(err, ErrRefused) {
			t.Errorf("%s: %v", line, err)
		}
		if got != f[4] {
			t.Errorf("%s:\n got %s", line, got)
		}
	}
	if seen < 20 {
		t.Fatal("too few repair vectors")
	}
}

const (
	// Clean: a copy in progress, the keeper granting, its target holding
	// a copy (#835); its plan acts.
	cleanActing = "1|0-8000000000000000:serving,8000000000000000-max:serving/src:6:copying:8000000000000000-max:1;8000000000000000-max:incoming/tgt:6:incoming:8000000000000000-max:0:0|0-max:0|6:0/5"
	// Clean, nothing in progress: its plan raises the counters only.
	cleanRaise = "1|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1"
	// Clean, a shard not held: its plan is refused.
	cleanRefused = "1|0-8000000000000000:serving;~8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1"
)

// The repair's loop over a fake io: reports given in turn, steps recorded.
// A repair refuses before its first step what it cannot compare, clean or not.
func TestRepairBehindVectors(t *testing.T) {
	seen := 0
	for _, line := range vectors(t, "repair-behind") {
		f := strings.Split(line, "|")
		seen++
		report := reportOf(t, f)
		steps, err := RepairPlan(m, report)
		if err != nil {
			t.Fatalf("%s: %v", line, err)
		}
		got := "goes on"
		if n, s, to, found := leftBehind(m, report, steps); found {
			got = u(n) + " " + s.String() + " " + u(to)
		}
		if got != f[4] {
			t.Errorf("%s:\n got %s", line, got)
		}
		applied := 0
		_, err = repairRun(m, repairIo{
			report: func() (Report, error) { return report, nil },
			apply:  func(Step) error { applied++; return nil },
			wait:   func() bool { return false },
		})
		if refused := errors.Is(err, ErrRefused) && strings.Contains(err.Error(), "does not compare them: run the repair of the Rust"); refused != (f[4] != "goes on") || refused && applied > 0 {
			t.Errorf("%s: %v after %d steps", line, err, applied)
		}
	}
	if seen != 11 {
		t.Errorf("%d vectors", seen)
	}
}
func TestRepairLoopOnACleanReport(t *testing.T) {
	report := func(l string) Report { return reportOf(t, strings.Split(l, "|")) }
	type run struct {
		reports []Report
		applied []string
	}
	loop := func(ls []string, planErr error) (*run, Report, error) {
		r := &run{}
		for _, l := range ls {
			r.reports = append(r.reports, report(l))
		}
		io := repairIo{
			report: func() (Report, error) {
				if len(r.reports) == 0 {
					t.Fatal("a report too many")
				}
				next := r.reports[0]
				r.reports = r.reports[1:]
				return next, nil
			},
			apply: func(s Step) error { r.applied = append(r.applied, s.String()); return nil },
			wait:  func() bool { return false },
		}
		if planErr != nil {
			io.plan = func(Names, Report) ([]Step, error) { return nil, planErr }
		}
		last, err := repairRun(m, io)
		return r, last, err
	}
	for _, l := range []string{cleanActing, cleanRaise, cleanRefused} {
		if !report(l).Clean() {
			t.Fatalf("not clean: %s", l)
		}
	}
	// An acting plan is applied, then the next report, raise only, returned.
	r, last, err := loop([]string{cleanActing, cleanRaise}, nil)
	want := "raise op=6 shard=2;adopt 0 6 forget;aside 1 8000000000000000-max end 6"
	if err != nil || strings.Join(r.applied, ";") != want || len(r.reports) != 0 || len(last.Shards) != 2 || last.Shards[1].Change != nil {
		t.Fatalf("acting: %v %q %d", err, r.applied, len(r.reports))
	}
	// Raise only: applied once, and the report read again after it.
	r, _, err = loop([]string{cleanRaise, cleanRaise}, nil)
	if err != nil || strings.Join(r.applied, ";") != "raise op=1 shard=2" || len(r.reports) != 0 {
		t.Fatalf("raise only: %v %q", err, r.applied)
	}
	// What happened meanwhile is in it, and the repair goes on.
	r, _, err = loop([]string{cleanRaise, cleanActing, cleanRaise}, nil)
	if err != nil || strings.Join(r.applied, ";") != "raise op=1 shard=2;raise op=6 shard=2;adopt 0 6 forget;aside 1 8000000000000000-max end 6" || len(r.reports) != 0 {
		t.Fatalf("meanwhile: %v %q", err, r.applied)
	}
	// A refused plan: returned, nothing applied.
	r, last, err = loop([]string{cleanRefused}, nil)
	if err != nil || len(r.applied) != 0 || last.Shards[1].Held {
		t.Fatalf("refused: %v %q", err, r.applied)
	}
	// Any other plan error is raised (#850), not taken for a clean map.
	for _, e := range []error{errorOf(Invalid, "bad"), errorOf(Storage, "corrupt"), errors.New("a bug")} {
		r, _, err = loop([]string{cleanRaise}, e)
		if err != e || len(r.applied) != 0 {
			t.Fatalf("%v: got %v, applied %q", e, err, r.applied)
		}
	}
	// Unclean, a refused plan is raised as before.
	_, _, err = loop([]string{"-|0-8000000000000000:serving;8000000000000000-max:serving|0-8000000000000000:0,8000000000000000-max:1|-/1"}, nil)
	if !errors.Is(err, ErrRefused) {
		t.Fatalf("unclean: %v", err)
	}
}
