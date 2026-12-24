package shard

import (
	"slices"
	"strconv"
	"strings"

	"github.com/wasmkeep/wasmkeep/sdks/go/directory"
)

// LineKind is what a line of a check's report says.
type LineKind uint8

const (
	// NoNumber: no highest shard number was given; the inventory is unknown.
	NoNumber LineKind = iota + 1
	// NoMap: the directory did not answer.
	NoMap
	// NoKeeper: the keeper did not answer.
	NoKeeper
	// Silent: shard Shard did not answer.
	Silent
	// Beyond: the map names Target, not a shard of 0 to the highest.
	Beyond
	// Two: Span is served by more than one shard (Shards).
	Two
	// Unserved: Span is served by no shard, and moved by no change in progress.
	Unserved
	// Incoming: shard Shard holds Span incoming, and no change in
	// progress brings it (Sealed: the round its last page sealed, 0: not
	// sealed).
	Incoming
	// Unnamed: shard Shard serves Span, which the directory gives to Named
	// (empty if none).
	Unnamed
	// Grant: the keeper's grant Op has no change with its op on its
	// Source.
	Grant
	// Ungranted: shard Shard has a source's change Op the keeper does not
	// hold as its grant.
	Ungranted
	// Orphan: shard Shard has a target's change Op that no source names.
	Orphan
	// Behind: shard Shard is a source put back into its closed window
	// behind its change Op: its target was activated, or the map names it,
	// so a reopening would make two servers. Blocks until a repair takes it
	// on from its commit.
	Behind
	// Aside: shard Shard set Span aside in a repair: kept, never served.
	// Does not make the report unclean.
	Aside
	// Change: shard Shard's change Op at Step, resumed by its alarm once
	// the map is not held. Does not make the report unclean.
	Change
	// NotHeld: the hold does not name shard Shard. Does not make the
	// report unclean.
	NotHeld
	// Lost (#786): Span is a range shard Shard's change Op moved past its
	// commit, that no shard serves: the source has cleaned it or is
	// cleaning it, and its target, put back by a restore to before it
	// opened the range, holds no copy sealed in the source's round.
	Lost
	// Stale: Span is a range shard Shard's change Op moves past its seal,
	// that its target serves from a history before the change (no row of
	// it, not ended): the source holds the newer rows.
	Stale
	// Unconfirmed: the keeper of 0.19 or its directory was put back, and no
	// change begins until the repair of the Rust or the TypeScript SDK has
	// confirmed it: this one does not.
	Unconfirmed
)

// Line is one line of a check's report; the fields its kind names are set.
type Line struct {
	Kind   LineKind
	Shard  uint64
	Span   Span
	Shards []uint64
	// Target is a Beyond's target, a Grant's source.
	Target string
	// Named is the target the map names for an Unnamed range.
	Named  string
	Op     uint64
	Step   string
	Sealed uint64
	// Rows is the store's rows in the range, when it counts them.
	Rows *uint64
}

// Blocks reports whether the line makes the report unclean.
func (l Line) Blocks() bool { return l.Kind != Aside && l.Kind != Change && l.Kind != NotHeld }

func u(n uint64) string { return strconv.FormatUint(n, 10) }

// String is the line as report-vectors.txt writes it.
func (l Line) String() string {
	switch l.Kind {
	case NoNumber:
		return "no-number"
	case NoMap:
		return "no-map"
	case NoKeeper:
		return "no-keeper"
	case Unconfirmed:
		return "unconfirmed"
	case Silent:
		return "silent " + u(l.Shard)
	case Beyond:
		return "beyond " + l.Target
	case Two:
		s := make([]string, len(l.Shards))
		for i, n := range l.Shards {
			s[i] = u(n)
		}
		return "two " + l.Span.String() + " " + strings.Join(s, ",")
	case Unserved:
		return "none " + l.Span.String()
	case Incoming:
		return "incoming " + u(l.Shard) + " " + l.Span.String() + " sealed=" + u(l.Sealed)
	case Unnamed:
		named := l.Named
		if named == "" {
			named = "-"
		}
		return "unnamed " + u(l.Shard) + " " + l.Span.String() + " " + named
	case Grant:
		return "grant " + u(l.Op) + " " + l.Target
	case Ungranted:
		return "ungranted " + u(l.Shard) + " " + u(l.Op)
	case Orphan:
		return "orphan " + u(l.Shard) + " " + u(l.Op)
	case Behind:
		return "behind " + u(l.Shard) + " " + u(l.Op)
	case Aside:
		return "aside " + u(l.Shard) + " " + l.Span.String()
	case Change:
		return "change " + u(l.Shard) + " " + u(l.Op) + " " + l.Step
	case NotHeld:
		return "not-held " + u(l.Shard)
	case Lost:
		return "lost " + u(l.Shard) + " " + u(l.Op) + " " + l.Span.String()
	case Stale:
		return "stale " + u(l.Shard) + " " + u(l.Op) + " " + l.Span.String()
	}
	return "?"
}

type moving struct {
	shard uint64
	c     *ChangeView
}

// Analyze is check's analysis (ADR 0049, section 9), a pure function of
// what it read, the same in every SDK (report-vectors.txt). shards[n] is
// shard n's view, nil if it did not answer; highest is the number the
// listing gave (nil: no inventory).
func Analyze(names Names, highest *uint64, shards []*ShardView, keeper *KeeperStatus, m *directory.Map) []Line {
	var lines []Line
	if highest == nil {
		lines = append(lines, Line{Kind: NoNumber})
	}
	if m == nil {
		lines = append(lines, Line{Kind: NoMap})
	}
	if keeper == nil {
		lines = append(lines, Line{Kind: NoKeeper})
	} else if keeper.Unconfirmed {
		lines = append(lines, Line{Kind: Unconfirmed})
	}
	count := uint64(len(shards))
	if highest != nil {
		count = sat(*highest, 1)
	}
	seen := func(n uint64) *ShardView {
		if n < uint64(len(shards)) {
			return shards[n]
		}
		return nil
	}
	for n := uint64(0); n < count; n++ {
		if seen(n) == nil {
			lines = append(lines, Line{Kind: Silent, Shard: n})
		}
	}
	number := func(t string) bool {
		n, ok := names.ShardNumber(t)
		return ok && n < count
	}
	if m != nil {
		// Each target once, in the map's order.
		var beyond []string
		for _, e := range m.Entries {
			if !number(e.Target) && !slices.Contains(beyond, e.Target) {
				beyond = append(beyond, e.Target)
			}
		}
		for _, t := range beyond {
			lines = append(lines, Line{Kind: Beyond, Target: t})
		}
	}
	// Changes in progress: a source's row with its op and the range it
	// moves, and the target it names.
	var moves []moving
	for n := uint64(0); n < count; n++ {
		if v := seen(n); v != nil && v.Change != nil && v.Change.Source && v.Change.Step != "asked" {
			moves = append(moves, moving{n, v.Change})
		}
	}
	inChange := func(p uint64) bool {
		for _, mv := range moves {
			if mv.c.Span.Contains(p) {
				return true
			}
		}
		return false
	}
	// Past its commit, a change's range is the target's (#786): the source
	// is cleaning it or has cleaned it. Served by none, it is lost, unless
	// the target holds the copy sealed in the source's round, which the
	// source opens again.
	reopens := func(c *ChangeView) bool {
		t, ok := names.ShardNumber(c.Peer)
		if !ok {
			return false
		}
		v := seen(t)
		if v == nil || v.Change == nil {
			return false
		}
		tc := v.Change
		sameOp := (tc.Op == nil && c.Op == nil) || (tc.Op != nil && c.Op != nil && *tc.Op == *c.Op)
		return !tc.Source && sameOp && tc.Step == "incoming" && tc.Sealed != 0 && tc.Sealed == c.Round
	}
	// The newest change over the point: an older one is a row a restore
	// brought back with its shard.
	newer := func(found *moving, mv *moving) *moving {
		if found == nil || (mv.c.Op != nil && (found.c.Op == nil || *mv.c.Op > *found.c.Op)) {
			return mv
		}
		return found
	}
	// Past its seal, a change's target holds its row or has ended it. One
	// serving the range with neither was put back to before the change.
	staleAt := func(p, server uint64) *moving {
		var found *moving
		for i := range moves {
			c := moves[i].c
			if !c.Span.Contains(p) || !slices.Contains([]string{"sealed", "committed", "cleaning", "finishing"}, c.Step) {
				continue
			}
			if t, ok := names.ShardNumber(c.Peer); !ok || t != server {
				continue
			}
			v := seen(server)
			if v == nil || c.Op == nil || v.Ended >= *c.Op {
				continue
			}
			if v.Change != nil && !v.Change.Source && v.Change.Op != nil && *v.Change.Op == *c.Op {
				continue
			}
			found = newer(found, &moves[i])
		}
		return found
	}
	lostAt := func(p uint64) *moving {
		var found *moving
		for i := range moves {
			c := moves[i].c
			if c.Span.Contains(p) && (c.Step == "cleaning" || c.Step == "finishing") && !reopens(c) {
				found = newer(found, &moves[i])
			}
		}
		return found
	}
	// The elementary segments: every boundary any shard or the map holds.
	set := map[uint64]bool{0: true}
	for n := uint64(0); n < count; n++ {
		if v := seen(n); v != nil {
			for _, r := range v.Ranges {
				set[r.Lo] = true
				if !r.Unbounded {
					set[r.Hi] = true
				}
			}
		}
	}
	if m != nil {
		for _, e := range m.Entries {
			set[e.Lo] = true
			if !e.Unbounded {
				set[e.Hi] = true
			}
		}
	}
	// A source at its last step has no range left, and a merge leaves no
	// boundary in the map: the change alone says where its range began.
	for _, mv := range moves {
		set[mv.c.Span.Lo] = true
		if !mv.c.Span.Unbounded {
			set[mv.c.Span.Hi] = true
		}
	}
	cuts := make([]uint64, 0, len(set))
	for p := range set {
		cuts = append(cuts, p)
	}
	slices.Sort(cuts)
	// The keeper's grant of op to me, whose source asks again (put back
	// before it learnt the op): its change goes on.
	askedAgain := func(op *uint64, me string) bool {
		if keeper == nil || keeper.Current == nil || op == nil || keeper.Current.Op != *op || keeper.Current.Target != me {
			return false
		}
		sn, ok := names.ShardNumber(keeper.Current.Source)
		if !ok {
			return false
		}
		v := seen(sn)
		return v != nil && v.Change != nil && v.Change.Source && v.Change.Step == "asked" && v.Change.Op == nil
	}
	rangeAt := func(n, p uint64) *RangeView {
		if v := seen(n); v != nil {
			for i := range v.Ranges {
				if v.Ranges[i].Contains(p) {
					return &v.Ranges[i]
				}
			}
		}
		return nil
	}
	var two, none, lost, stale, unnamed []Line
	for i, lo := range cuts {
		seg := Span{Lo: lo, Unbounded: true}
		if i+1 < len(cuts) {
			seg = Span{Lo: lo, Hi: cuts[i+1]}
		}
		var serving []uint64
		for n := uint64(0); n < count; n++ {
			if r := rangeAt(n, lo); r != nil && r.State == "serving" {
				serving = append(serving, n)
			}
		}
		named := ""
		if m != nil {
			if e, ok := m.Lookup(lo); ok {
				named = e.Target
			}
		}
		if len(serving) > 1 {
			two = extend(two, Line{Kind: Two, Span: seg, Shards: serving})
		} else if len(serving) == 0 {
			if mv := lostAt(lo); mv != nil {
				var op uint64
				if mv.c.Op != nil {
					op = *mv.c.Op
				}
				lost = extend(lost, Line{Kind: Lost, Shard: mv.shard, Op: op, Span: seg})
			} else if !inChange(lo) {
				none = extend(none, Line{Kind: Unserved, Span: seg})
			}
		} else if mv := staleAt(lo, serving[0]); mv != nil {
			stale = extend(stale, Line{Kind: Stale, Shard: mv.shard, Op: *mv.c.Op, Span: seg})
		}
		if m != nil {
			for _, n := range serving {
				if names.Shard(n) != named {
					unnamed = extend(unnamed, Line{Kind: Unnamed, Shard: n, Span: seg, Named: named, Rows: rangeAt(n, lo).Rows})
				}
			}
		}
	}
	lines = append(lines, two...)
	lines = append(lines, none...)
	lines = append(lines, lost...)
	lines = append(lines, stale...)
	lines = append(lines, unnamed...)
	brings := func(op *uint64, me string) bool {
		for _, mv := range moves {
			if op != nil && mv.c.Op != nil && *mv.c.Op == *op && mv.c.Peer == me {
				return true
			}
		}
		return false
	}
	for n := uint64(0); n < count; n++ {
		v := seen(n)
		if v == nil {
			continue
		}
		for _, r := range v.Ranges {
			switch r.State {
			case "incoming":
				c := v.Change
				var targetOp *uint64
				if c != nil && !c.Source && c.Span == r.Span {
					targetOp = c.Op
				}
				// Brought by a source's change of that op, or by the
				// keeper's grant of it to this shard while its source asks
				// again.
				if !brings(targetOp, names.Shard(n)) && !askedAgain(targetOp, names.Shard(n)) {
					sealed := uint64(0)
					if targetOp != nil {
						sealed = c.Sealed
					}
					lines = append(lines, Line{Kind: Incoming, Shard: n, Span: r.Span, Sealed: sealed, Rows: r.Rows})
				}
			case "aside":
				lines = append(lines, Line{Kind: Aside, Shard: n, Span: r.Span, Rows: r.Rows})
			}
		}
	}
	for n := uint64(0); n < count; n++ {
		v := seen(n)
		if v == nil || v.Change == nil || v.Change.Source {
			continue
		}
		// A target's op is matched by value; an unknown one (nil) matches a
		// source's unknown one, as the other SDKs compare them.
		me, c, found := names.Shard(n), v.Change, false
		for _, mv := range moves {
			if mv.c.Peer == me && ((mv.c.Op == nil && c.Op == nil) || (mv.c.Op != nil && c.Op != nil && *mv.c.Op == *c.Op)) {
				found = true
			}
		}
		op := uint64(0)
		if c.Op != nil {
			op = *c.Op
		}
		if !found && !askedAgain(&op, me) {
			lines = append(lines, Line{Kind: Orphan, Shard: n, Op: op})
		}
	}
	// A change's target activated (an open change of that op, or the range
	// served there), or named by the map for all of the range.
	activatedOrNamed := func(c *ChangeView, op uint64) bool {
		activated := false
		if t, ok := names.ShardNumber(c.Peer); ok {
			if tv := seen(t); tv != nil {
				activated = tv.Change != nil && !tv.Change.Source && tv.Change.Op != nil && *tv.Change.Op == op && tv.Change.Step == "open"
				for _, r := range tv.Ranges {
					if r.State == "serving" && overlaps(r.Span, c.Span) {
						activated = true
					}
				}
			}
		}
		named := m != nil
		if m != nil {
			for _, e := range m.Entries {
				if overlaps(entrySpan(e), c.Span) && e.Target != c.Peer {
					named = false
				}
			}
		}
		return activated || named
	}
	var grant *Granted
	lastEnded := uint64(0)
	if keeper != nil {
		grant, lastEnded = keeper.Current, keeper.LastEnded
	}
	for _, mv := range moves {
		if mv.c.Op == nil {
			continue
		}
		op := *mv.c.Op
		// Ending: the keeper has released the grant, the source finishes.
		ending := (mv.c.Step == "finishing" || mv.c.Step == "cancelling") && op <= lastEnded
		granted := grant != nil && grant.Op == op && grant.Source == names.Shard(mv.shard)
		if mv.c.Step == "closed" && mv.c.Sealed != mv.c.Round && activatedOrNamed(mv.c, op) {
			lines = append(lines, Line{Kind: Behind, Shard: mv.shard, Op: op})
		} else if keeper != nil && !granted && !ending {
			lines = append(lines, Line{Kind: Ungranted, Shard: mv.shard, Op: op})
		} else {
			lines = append(lines, Line{Kind: Change, Shard: mv.shard, Op: op, Step: mv.c.Step})
		}
	}
	if grant != nil {
		sn, isShard := names.ShardNumber(grant.Source)
		var source *ShardView
		if isShard {
			source = seen(sn)
		}
		held := source != nil && source.Change != nil && source.Change.Source && (source.Change.Op == nil || *source.Change.Op == grant.Op)
		// A silent source is reported as silent, not as an orphan.
		silent := isShard && sn < count && seen(sn) == nil
		if !held && !silent {
			lines = append(lines, Line{Kind: Grant, Op: grant.Op, Target: grant.Source})
		}
	}
	for n := uint64(0); n < count; n++ {
		if v := seen(n); v != nil && !v.Held {
			lines = append(lines, Line{Kind: NotHeld, Shard: n})
		}
	}
	return lines
}

// extend adds a segment's line, merged into the last one when they are
// the same finding on adjacent segments.
func extend(lines []Line, l Line) []Line {
	if k := len(lines); k > 0 {
		last := &lines[k-1]
		if last.Kind == l.Kind && !last.Span.Unbounded && last.Span.Hi == l.Span.Lo {
			same := true
			switch l.Kind {
			case Two:
				same = slices.Equal(last.Shards, l.Shards)
			case Unnamed:
				same = last.Shard == l.Shard && last.Named == l.Named
			case Lost, Stale:
				same = last.Shard == l.Shard && last.Op == l.Op
			}
			if same {
				// A range's count is the range's, not the segment's.
				last.Span.Hi, last.Span.Unbounded = l.Span.Hi, l.Span.Unbounded
				return lines
			}
		}
	}
	return append(lines, l)
}

// overlaps reports whether two spans share a point.
func overlaps(a, b Span) bool {
	return (a.Unbounded || b.Lo < a.Hi) && (b.Unbounded || a.Lo < b.Hi)
}

func entrySpan(e directory.Entry) Span { return Span{Lo: e.Lo, Hi: e.Hi, Unbounded: e.Unbounded} }
